#ifndef CHRONOLOG_QUERY_RESPONSE_AGENT_H
#define CHRONOLOG_QUERY_RESPONSE_AGENT_H
#include <PlaybackRpcOwner.h>
#include <PlaybackQueryResponse.h>
#include <private/RpcBulkSend.h>
#include <StoryChunk.h>
#include <list>
#include <map>
#include <atomic>
#include <mutex>
#include <optional>
namespace chronolog
{
// What a tail's cut needs once its archive read is in (TailCut.h), kept with
// the pending response; the keepers' events wait in the response.
struct TailQueryState
{
    TailPosition after;
    uint32_t max_events = 0;
    EventOrderPoint story_bound;
};
class QueryResponseAgent
{
public:
    static QueryResponseAgent* CreateQueryResponseAgent(thallium::engine& engine, ServiceId const& route)
    {
        return CreateQueryResponseAgent(PlaybackRpcOwner::Find(engine.get_margo_instance()), route);
    }
    static QueryResponseAgent* CreateQueryResponseAgent(std::shared_ptr<PlaybackRpcOwner> const& owner,
                                                        ServiceId const& route)
    {
        return owner && !owner->closing() ? new QueryResponseAgent(owner, route) : nullptr;
    }
    virtual ~QueryResponseAgent() = default;
    bool is_receiver_available() const { return false; }
    // Unreserved raw records cannot create retained payload state. Production
    // uses the owned overload under the whole-query admission below.
    int stashQueryResponseRecord(ClientQueryId const&, PlaybackQueryResponse*, bool) { return CL_ERR_RPC_CAPACITY; }
    int addArchivedEventsToQueryResponse(PlaybackQueryId const&,
                                         std::weak_ptr<PlaybackQueryResponse> const& responseIdentity,
                                         std::list<StoryChunk*> const&,
                                         int read_status = CL_SUCCESS,
                                         uint64_t stop_point = 0);
    void drainQueryResponses() {}
    void startResponseThreads(int) {}
    void stopResponseThreads() {}
    int transferQueryResponseToClient(PlaybackQueryResponse const&);
    rpc::RpcResult<uint64_t> transferOwnedQueryResponse(std::shared_ptr<PlaybackQueryResponse const>,
                                                        rpc::RpcReservation,
                                                        rpc::BulkPermits::Permit,
                                                        rpc::RpcDeadline const& replay);
    std::shared_ptr<PlaybackQueryResponse> takeReady(PlaybackQueryId const& query);
    // Waits until the response stashed under `query` is ready and takes it.
    // Expiry and readiness are checked under the response mutex. At the
    // deadline it erases the record, ready or not, and returns null: the
    // caller no longer sends it, and a late archive completion finds no
    // record to change. A completion for a key that has been reused is
    // rejected by the stored response identity.
    std::shared_ptr<PlaybackQueryResponse> waitReadyOrDiscard(PlaybackQueryId const& query,
                                                              rpc::RpcDeadline const& deadline);

private:
    friend class PlaybackService;
    // tests/unit/chrono-player: stashes a response as PlaybackService does.
    friend struct QueryResponseAgentTestAccess;
    int stashOwnedQueryResponse(PlaybackQueryId const&,
                                std::shared_ptr<PlaybackQueryResponse> const&,
                                bool,
                                chrono_time start);
    int stashOwnedTailResponse(PlaybackQueryId const&,
                               std::shared_ptr<PlaybackQueryResponse> const&,
                               TailQueryState const&);
    void discard(PlaybackQueryId const& query);
    QueryResponseAgent(std::shared_ptr<PlaybackRpcOwner> owner, ServiceId route)
        : owner_(owner)
        , route_(std::move(route))
    {}
    struct Record
    {
        bool ready;
        std::shared_ptr<PlaybackQueryResponse> response;
        // Replay start time kept with the pending response (not on the wire)
        // so an archive failure can cap complete_through at start.
        chrono_time start = 0;
        // set for a tail: its archive part ends in the cut, not a merge
        std::optional<TailQueryState> tail;
    };
    std::weak_ptr<PlaybackRpcOwner> owner_;
    ServiceId route_;
    std::mutex mutex_;
    std::map<PlaybackQueryId, Record> queries_;
#ifndef NDEBUG
    std::atomic<bool> waitContended_{false};
#endif
};
} // namespace chronolog
#endif
