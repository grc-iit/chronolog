#ifndef CLIENT_QUERY_SERVICE_H
#define CLIENT_QUERY_SERVICE_H

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <utility>
#include <vector>

#include <thallium.hpp>

#include <chronolog_types.h>
#include <ServiceId.h>
#include <PlaybackQueryId.h>
#include <chronolog_client.h>
#include "ClientRpcContext.h"

namespace tl = thallium;

namespace chronolog
{

class PlaybackQueryRpcClient;
struct PlaybackQueryResponse;

struct TailQueryArgs
{
    TailPosition after{};
    uint32_t maxEvents = 0;
    TailInfo* info = nullptr;
};
struct ReplayEntry
{
    ClientRpcContext::NativeLease native;
    RpcPolicyContext::Snapshot policy;
    ReplayEntry(ClientRpcContext::NativeLease lease, RpcPolicyContext::Snapshot snapshot)
        : native(std::move(lease))
        , policy(std::move(snapshot))
    {}
};
struct PlaybackQuery
{
    enum Phase
    {
        Pending,
        Publishing,
        Complete,
        Consuming,
        Abandoned
    };
    std::atomic<Phase> phase{Pending};
    // Entry leases and the context's logical query permit survive every owner,
    // including quarantined outbound work and an active receive callback.
    std::shared_ptr<void> retention;
    std::atomic<bool> submissionReady{false};
    int submissionStatus = CL_ERR_UNKNOWN;
    bool submissionKnown = false;
    std::vector<Event> events; // Private vector staging, never a caller reference.
    Client::EventCallback callback;
    bool const callbackMode;
    std::atomic<bool> consumed{false};
    bool discard = true; // Published by consumed; only the receive worker clears staging.
    static constexpr unsigned CallbackClosed = 1, CallbackActive = 2;
    std::atomic<unsigned> callbackState{0};
    bool beginCallback() noexcept
    {
        if(std::chrono::steady_clock::now() >= deadline)
            return false;
        unsigned expected = 0;
        if(!callbackState.compare_exchange_strong(expected, CallbackActive, std::memory_order_acq_rel))
            return false;
        if(std::chrono::steady_clock::now() < deadline)
            return true;
        callbackState.fetch_and(~CallbackActive, std::memory_order_acq_rel);
        return false;
    }
    void endCallback() noexcept { callbackState.fetch_and(~CallbackActive, std::memory_order_acq_rel); }
    void closeCallbacks() noexcept;
    bool complete = true;
    uint64_t complete_through = 0;
    std::vector<HoldingBack> holding_back;
    PlaybackQueryId queryId;
    std::chrono::steady_clock::time_point deadline;
    StoryId storyId;
    ChronicleName chronicleName;
    StoryName storyName;
    chrono_time startTime, endTime;
    // Set for TailStory. A tail reply's status is replyStatus; complete and
    // complete_through are ignored. next and frontier come from the reply.
    bool tail = false;
    TailPosition after{};
    uint32_t maxEvents = 0;
    TailPosition next{};
    uint64_t frontier = 0;
    int32_t replyStatus = 0;
    PlaybackQuery(PlaybackQueryId query,
                  std::chrono::steady_clock::time_point timeout,
                  StoryId story,
                  ChronicleName chronicle,
                  StoryName name,
                  chrono_time start,
                  chrono_time end,
                  Client::EventCallback ownedCallback = {})
        : callback(std::move(ownedCallback))
        , callbackMode(bool(callback))
        , queryId(query)
        , deadline(timeout)
        , storyId(story)
        , chronicleName(std::move(chronicle))
        , storyName(std::move(name))
        , startTime(start)
        , endTime(end)
    {}
};

class ClientQueryService: public tl::provider<ClientQueryService>
{
public:
    // Service should be created on the heap not the stack thus the constructor is private...
    static ClientQueryService* CreateClientQueryService(thallium::engine&,
                                                        ServiceId const&,
                                                        std::shared_ptr<ClientRpcProcedures>,
                                                        std::weak_ptr<ClientRpcContext> context = {});

    ~ClientQueryService();

    std::shared_ptr<ClientRpcProcedures> procedures() const { return procedures_; }
    std::weak_ptr<ClientRpcContext> context() const noexcept { return context_; }

    tl::engine& get_service_engine() { return queryServiceEngine; }

    ServiceId const& get_service_id() const { return queryServiceId; }

    int addStoryReader(ChronicleName const&, StoryName const&, StoryId const&, ServiceId const&);
    void removeStoryReader(ChronicleName const&, StoryName const&);

    void receive_query_response(tl::request const&, tl::bulk&);
    // B12: prune inert map roots before testing NativeLease/query idleness.
    // False means the lock/map is not drained; unknown work stays charged.
    bool pruneConsumedQueries() noexcept;

    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     std::vector<Event>&,
                     rpc::RpcDeadline const&,
                     std::shared_ptr<ReplayEntry>);
    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     std::vector<Event>&,
                     ReplayInfo&,
                     rpc::RpcDeadline const&,
                     std::shared_ptr<ReplayEntry>);
    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     Client::EventCallback,
                     rpc::RpcDeadline const&,
                     std::shared_ptr<ReplayEntry>);
    int tail_story(ChronicleName const&,
                   StoryName const&,
                   TailPosition const&,
                   uint32_t maxEvents,
                   EventPredicate const&,
                   std::vector<Event>&,
                   TailInfo&,
                   rpc::RpcDeadline const&,
                   std::shared_ptr<ReplayEntry>);

private:
    friend struct ClientQueryServiceTestAccess;
    ClientQueryService(thallium::engine& tl_engine,
                       ServiceId const&,
                       std::shared_ptr<ClientRpcProcedures>,
                       std::weak_ptr<ClientRpcContext>);

    ClientQueryService() = delete;
    ClientQueryService(ClientQueryService const&) = delete;

    std::shared_ptr<PlaybackQueryRpcClient> addPlaybackQueryClient(ServiceId const&);
    void stop_query(uint32_t);
    int replay(ChronicleName const&,
               StoryName const&,
               uint64_t,
               uint64_t,
               EventPredicate const&,
               std::vector<Event>*,
               Client::EventCallback,
               ReplayInfo*,
               TailQueryArgs*,
               rpc::RpcDeadline const&,
               std::shared_ptr<ReplayEntry>);
    int dispatch_query(std::shared_ptr<PlaybackQuery> const&,
                       std::shared_ptr<PlaybackQueryRpcClient> const&,
                       std::shared_ptr<ClientRpcContext> const&,
                       EventPredicate const&,
                       rpc::RpcDeadline const&,
                       uint64_t);
    void registerProcedures(std::function<void(ClientQueryService&, bool)> const& observer);
    // Set by tests before the replay they observe: around the worker's
    // publication of a submission (false before, true after), and before the
    // caller waits out an expired submission.
    std::function<void(bool)> aroundSubmissionPublish_;
    std::function<void()> beforeExpiredWait_;
    std::shared_ptr<ClientRpcProcedures> procedures_;
    std::weak_ptr<ClientRpcContext> context_;
    thallium::engine queryServiceEngine;
    ServiceId queryServiceId;
    ReaderSessionId const theSession;
    std::timed_mutex queryServiceMutex;
    // Keep scalar acknowledgement IDs increasing while this library stays loaded.
    inline static std::atomic<uint64_t> queryIndex{0};
    std::map<uint32_t, std::shared_ptr<PlaybackQuery>> activeQueryMap; // map of active queries by queryId
    std::map<std::pair<ChronicleName, StoryName>, std::pair<StoryId, std::shared_ptr<PlaybackQueryRpcClient>>>
            acquiredStoryMap;
    // map of QueryRpcClients by service_endpoint of the remote chrono_grapher PlaybackService
    std::map<service_endpoint, std::shared_ptr<PlaybackQueryRpcClient>> playbackRpcClientMap;
};


} // namespace chronolog

#endif
