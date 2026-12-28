#ifndef PLAYBACK_SERVICE_H
#define PLAYBACK_SERVICE_H

#include <functional>
#include <string>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <optional>
#include <atomic>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <chronolog_types.h>
#include <ServiceId.h>

#include <ArchiveReadingRequestQueue.h>
#include <HotRangeSplit.h>
#include <KeeperHotFetchClient.h>
#include <PlayerDataStore.h>
#include <ReplayCoverage.h>
#include <TailPosition.h>

namespace tl = thallium;

namespace chronolog
{

class QueryResponseAgent;
class PlaybackQueryWork;
struct PlaybackQueryResponse;
struct TailQueryState;

class PlaybackService: public tl::provider<PlaybackService>
{
public:
    // Service should be created on the heap not the stack thus the constructor is private...
    static PlaybackService* CreatePlaybackService(std::shared_ptr<PlaybackRpcOwner> const& owner,
                                                  uint16_t service_provider_id,
                                                  PlayerDataStore& activeDataStore,
                                                  ArchiveReadingRequestQueue& archiveReadingQueue)
    {
        return CreatePlaybackService(owner, service_provider_id, activeDataStore, archiveReadingQueue, {});
    }

    ~PlaybackService();

    void playback_service_available(tl::request const& request);

    void story_playback_request(tl::request const& request,
                                ServiceId const& requesting_service_id,
                                PlaybackQueryId const& query_id,
                                StoryId const& story_id,
                                ChronicleName const& chronicle_name,
                                StoryName const& story_name,
                                chrono_time const& start_time,
                                chrono_time const& end_time,
                                EventPredicate const& predicate);

    // A tail returns matching events after `after` and below the story
    // frontier in event order, with next and frontier in the reply (TailCut.h).
    // max_events counts matches and is clamped to [1, 262144].
    // A serving player refuses an invalid predicate before reserving a query.
    // Admission, acknowledgement and replies follow story_playback_request.
    void story_tail_request(tl::request const& request,
                            ServiceId const& requesting_service_id,
                            PlaybackQueryId const& query_id,
                            StoryId const& story_id,
                            ChronicleName const& chronicle_name,
                            StoryName const& story_name,
                            TailPosition const& after,
                            uint32_t const& max_events,
                            EventPredicate const& predicate);

private:
    friend struct PlaybackServiceTestAccess;
    friend class PlaybackQueryWork;
    QueryResponseAgent* prepareQuery(ServiceId const&,
                                     PlaybackQueryId const&,
                                     StoryId const&,
                                     ChronicleName const&,
                                     StoryName const&,
                                     chrono_time const&,
                                     chrono_time const&,
                                     rpc::RpcDeadline const&,
                                     std::shared_ptr<PlaybackQueryResponse>&,
                                     EventPredicate const&);
    QueryResponseAgent* prepareTail(ServiceId const&,
                                    PlaybackQueryId const&,
                                    StoryId const&,
                                    ChronicleName const&,
                                    StoryName const&,
                                    TailPosition const&,
                                    uint32_t,
                                    rpc::RpcDeadline const&,
                                    std::shared_ptr<PlaybackQueryResponse>&,
                                    EventPredicate const&);
    void queueArchiveRead(QueryResponseAgent&,
                          PlaybackQueryId const&,
                          ChronicleName const&,
                          StoryName const&,
                          chrono_time start,
                          chrono_time end,
                          std::shared_ptr<PlaybackQueryResponse> const&,
                          EventPredicate const&,
                          TailQueryState const* tail = nullptr);
    // story_tail_request's arguments, carried by the query's work
    struct TailRequest
    {
        TailPosition after;
        uint32_t max_events = 0;
    };
    void submitQuery(tl::request const&,
                     ServiceId const&,
                     PlaybackQueryId const&,
                     StoryId const&,
                     ChronicleName const&,
                     StoryName const&,
                     chrono_time,
                     chrono_time,
                     EventPredicate const&,
                     std::optional<TailRequest>);
    // The response agent of a client receiver, created on first use.
    QueryResponseAgent* responseAgentFor(std::shared_ptr<PlaybackRpcOwner> const&, ServiceId const&);
    // The hot fetch replies of a roster, fetched in waves of two.
    struct HotFanout
    {
        std::vector<HotRangeResponse> hot;
        // hot[replyOf[k]] is the reply of the roster's keeper k
        std::vector<size_t> replyOf;
        bool allAnswered = true;
        bool anyTruncated = false;
    };
    static constexpr size_t kNotFetched = SIZE_MAX;
    HotFanout fetchHotRanges(std::shared_ptr<PlaybackRpcOwner> const&,
                             std::shared_ptr<rpc::RpcRuntime> const&,
                             PlayerDataStore::StoryKeeperRoster const& storyRoster,
                             StoryId const&,
                             uint64_t start,
                             uint64_t end,
                             uint64_t max_events,
                             TailPosition const& start_after,
                             rpc::RpcDeadline const&,
                             bool include_open,
                             EventPredicate const&);
    // Each roster keeper with its reply, for storyCoverage; points into fanout.
    static std::vector<KeeperReply> rosterReplies(std::vector<ServiceId> const& keepers, HotFanout const& fanout);
    using RegistrationObserver = std::function<void(PlaybackService&, bool)>;
    static PlaybackService* CreatePlaybackService(std::shared_ptr<PlaybackRpcOwner> const& owner,
                                                  uint16_t service_provider_id,
                                                  PlayerDataStore& activeDataStore,
                                                  ArchiveReadingRequestQueue& archiveReadingQueue,
                                                  RegistrationObserver observer)
    {
        if(owner->provider)
            throw tl::exception("Playback service provider already exists");
        auto service = std::shared_ptr<PlaybackService>(new PlaybackService(owner,
                                                                            service_provider_id,
                                                                            activeDataStore,
                                                                            archiveReadingQueue,
                                                                            std::move(observer)));
        // Registration publishes callbacks containing this provider's address.
        // Keep the actual object even if registration or later setup throws.
        owner->provider = service;
        service->registerProcedures();
        return service.get();
    }
    PlaybackService(std::shared_ptr<PlaybackRpcOwner> const& owner,
                    uint16_t service_provider_id,
                    PlayerDataStore& activeDataStore,
                    ArchiveReadingRequestQueue& reading_queue,
                    RegistrationObserver observer);

    void registerProcedures();

    PlaybackService() = delete;
    PlaybackService(PlaybackService const&) = delete;
    PlaybackService& operator=(PlaybackService const&) = delete;

    // A keeper's whole ServiceId: protocol, ip, port and provider id. Keeper
    // providers can share an address, and each answers for itself only.
    using KeeperServiceKey = ServiceId::Identity;

    // Lazily created client of a keeper's story_range_fetch, cached by the
    // keeper's whole ServiceId. Returns nullptr if the keeper cannot be
    // looked up.
    KeeperHotFetchClient* getHotFetchClient(ServiceId const& keeper_service_id);

    std::weak_ptr<PlaybackRpcOwner> owner_;
    tl::engine& playbackEngine;
    chronolog::PlayerDataStore& theActiveDataStore;
    ArchiveReadingRequestQueue& theArchiveReadingRequestQueue;
    std::mutex playbackServiceMutex;
    std::map<service_endpoint, QueryResponseAgent*> responseSenders;
    // guards the hot-fetch client cache only; never held across RPCs
    std::mutex hotFetchMutex;
    std::map<KeeperServiceKey, KeeperHotFetchClient*> hotFetchClients;
    // Private fault observer; empty in production. It replaces no registration.
    RegistrationObserver registrationObserver_;
};

#ifndef NDEBUG
// Debug tests set one of these to force a path that a live RPC cannot reach
// reliably. Release builds omit them, so production behaviour is unchanged.
extern std::atomic<bool> playbackQueryFailNextPrepare;
extern std::atomic<bool> playbackQueryFailNextAckRespond;
// Throws after a successful stash and before the archive request is queued.
extern std::atomic<bool> playbackQueryFailNextArchiveSetup;
#endif

} // namespace chronolog

#endif
