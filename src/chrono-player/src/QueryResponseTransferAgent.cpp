#include <algorithm>
#include <chrono_monitor.h>
#include <QueryResponseTransferAgent.h>
#include <ReplayEventMerge.h>
#include <TailCut.h>
#include <private/RpcBulkSerialization.h>

#include <thread>
namespace chronolog
{
namespace
{
void logExposedSource(ClientQueryId queryId,
                      std::size_t payloadBytes,
                      rpc::ExposedSourceHold::KeepResult const& result) noexcept
{
    try
    {
        bool const pastThreshold = result.kept && result.pastThreshold();
        auto message = detail::format("[QueryResponseTransferAgent] query {} bulk send ended without a response; "
                                      "{} ({} bytes; held {}/{} entries, {}/{} bytes){}",
                                      queryId,
                                      result.kept ? "retaining exposed source"
                                                  : "retained-source hold declined exposed source",
                                      payloadBytes,
                                      result.entries,
                                      result.thresholds.entries,
                                      result.bytes,
                                      result.thresholds.bytes,
                                      result.kept ? " until shutdown" : "; quarantining slot and permit");
        if(pastThreshold)
        {
            message += "; past warning threshold; restart the player to reclaim this memory";
            chrono_monitor::error(message);
        }
        else
            chrono_monitor::warn(message);
    }
    catch(...)
    {}
}
} // namespace

int QueryResponseAgent::stashOwnedQueryResponse(PlaybackQueryId const& query,
                                                std::shared_ptr<PlaybackQueryResponse> const& response,
                                                bool ready,
                                                chrono_time start)
{
    std::lock_guard<std::mutex> lock(mutex_);
    return queries_.emplace(query, Record{ready, response, start, std::nullopt}).second ? CL_SUCCESS
                                                                                        : CL_ERR_RPC_CAPACITY;
}
int QueryResponseAgent::stashOwnedTailResponse(PlaybackQueryId const& query,
                                               std::shared_ptr<PlaybackQueryResponse> const& response,
                                               TailQueryState const& tail)
{
    std::lock_guard<std::mutex> lock(mutex_);
    return queries_.emplace(query, Record{false, response, 0, tail}).second ? CL_SUCCESS : CL_ERR_RPC_CAPACITY;
}
std::shared_ptr<PlaybackQueryResponse> QueryResponseAgent::takeReady(PlaybackQueryId const& query)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto found = queries_.find(query);
    if(found == queries_.end() || !found->second.ready)
        return {};
    auto response = std::move(found->second.response);
    queries_.erase(found);
    return response;
}
std::shared_ptr<PlaybackQueryResponse> QueryResponseAgent::waitReadyOrDiscard(PlaybackQueryId const& query,
                                                                              rpc::RpcDeadline const& deadline)
{
    for(;;)
    {
        // Expiry and readiness are observed under the same lock. A result
        // that became ready after expiry is discarded rather than handed to
        // a send whose deadline has already passed.
        {
#ifndef NDEBUG
            std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
            if(!lock)
            {
                waitContended_.store(true, std::memory_order_release);
                lock.lock();
            }
#else
            std::lock_guard<std::mutex> lock(mutex_);
#endif
            if(deadline.expired())
            {
                queries_.erase(query);
                return {};
            }
            auto found = queries_.find(query);
            if(found != queries_.end() && found->second.ready)
            {
                auto response = std::move(found->second.response);
                queries_.erase(found);
                return response;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}
void QueryResponseAgent::discard(PlaybackQueryId const& query)
{
    std::lock_guard<std::mutex> lock(mutex_);
    // Only the work that stashed this ID erases it, and the stash rejects duplicates until then.
    queries_.erase(query);
}
int QueryResponseAgent::addArchivedEventsToQueryResponse(PlaybackQueryId const& query,
                                                         std::weak_ptr<PlaybackQueryResponse> const& responseIdentity,
                                                         std::list<StoryChunk*> const& chunks,
                                                         int status,
                                                         uint64_t stop_point)
{
    std::vector<Event> archived;
    for(auto* chunk: chunks) chunk->extractEventSeries(archived);
    std::lock_guard<std::mutex> lock(mutex_);
    auto found = queries_.find(query);
    // The read belongs to the stored response only if the two pointers share a
    // control block, which holds when neither orders before the other. A
    // response stored later under the same key has its own control block.
    if(found == queries_.end() || responseIdentity.owner_before(found->second.response) ||
       found->second.response.owner_before(responseIdentity))
        return CL_ERR_UNKNOWN;
    auto& response = *found->second.response;
    if(found->second.tail)
    {
        // A tail: the response holds the keepers' events; the cut keeps those
        // and the archived events below the delivery bound (TailCut.h). A
        // failed read holds the tail at its position, and the archive is
        // named holding it back.
        auto const& tail = *found->second.tail;
        applyTailCut(response,
                     cutTail(tail.after,
                             tail.max_events,
                             tail.story_bound,
                             false,
                             TailArchivePart{true, status, stop_point},
                             std::move(response.events),
                             std::move(archived)));
        found->second.ready = true;
        return CL_SUCCESS;
    }
    if(status != CL_SUCCESS)
    {
        response.complete = false;
        response.complete_through = std::min(response.complete_through, found->second.start);
        response.holding_back.push_back(HoldingBack{std::string(), HoldingBackReason::ARCHIVE_UNREADABLE});
    }
    if(!archived.empty())
        response.events = mergeReplayEvents(std::move(archived), std::move(response.events));
    found->second.ready = true;
    return CL_SUCCESS;
}
rpc::RpcResult<uint64_t>
QueryResponseAgent::transferOwnedQueryResponse(std::shared_ptr<PlaybackQueryResponse const> response,
                                               rpc::RpcReservation reservation,
                                               rpc::BulkPermits::Permit permit,
                                               rpc::RpcDeadline const& replay)
{
    auto owner = owner_.lock();
    auto runtime = owner ? owner->runtime.lock() : nullptr;
    if(!owner || !runtime)
        return {CL_ERR_RPC_CAPACITY, false, {}};
    auto phaseStarted = rpc::RpcDeadline::Clock::now();
    auto total = rpc::RpcDeadline::fromStart(phaseStarted, std::chrono::milliseconds(owner->policy.transfer_ms));
    if(replay.expiresAt() < total.expiresAt())
        total = replay;
    auto attempt = rpc::RpcDeadline::fromStart(phaseStarted, std::chrono::milliseconds(owner->policy.attempt_ms));
    reservation.narrowDeadline(total);
    reservation.narrowDeadline(attempt);
    // The invoke waiter stays on the narrowed reservation deadline. The
    // posted forward allows the replay time left plus the player's pull and
    // answer budgets. Once closing is observed, the shorter close limit
    // allows only those pull and answer budgets.
    auto const forwardBound = owner->replyDeadlineAfterTransferAndAttempt(std::max(phaseStarted, replay.expiresAt()));
    try
    {
        auto const queryId = response ? response->query_id : ClientQueryId{0};
        auto prepare = [response = std::move(response)] { return rpc::serializeBulk(*response); };
        auto route = route_;
        auto work = std::make_shared<rpc::BulkSendWork<uint64_t>>(
                owner,
                *owner->engine,
                owner->receiveResponse,
                [owner, provider = route.getProviderId()](rpc::RpcDeadline const& deadline)
                { return owner->provisionResponse(provider, deadline); },
                route,
                std::string{},
                std::move(permit),
                ServiceId{},
                std::shared_ptr<rpc::BulkReplyState<uint64_t>>{},
                std::move(prepare));
        work->boundForwardUntil(owner->postedReplyDeadline(forwardBound, queryId));
        work->parkOn(
                [owner, queryId](std::shared_ptr<void> exposed, std::size_t payloadBytes) noexcept -> bool
                {
                    auto const kept = owner->unsettledSources.keep(std::move(exposed), payloadBytes);
                    logExposedSource(queryId, payloadBytes, kept);
                    return kept.kept;
                });
        return runtime->invoke<uint64_t>(std::move(reservation), std::move(work));
    }
    catch(...)
    {
        return {CL_ERR_UNKNOWN, false, {}};
    }
}
int QueryResponseAgent::transferQueryResponseToClient(PlaybackQueryResponse const& response)
{
    auto started = rpc::RpcDeadline::Clock::now();
    auto owner = owner_.lock();
    auto runtime = owner ? owner->runtime.lock() : nullptr;
    if(!owner || !runtime)
        return CL_ERR_RPC_CAPACITY;
    auto total = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(owner->policy.transfer_ms));
    auto reservation = runtime->reserve(total);
    if(!reservation)
        return reservation.status();
    auto permit = owner->responseSources.acquire();
    if(!permit)
        return CL_ERR_RPC_CAPACITY;
    // Legacy borrowed input needs one admitted snapshot; the production
    // coordinator passes its already-owned response without another copy.
    auto snapshot = std::make_shared<PlaybackQueryResponse const>(response);
    return transferOwnedQueryResponse(std::move(snapshot), std::move(reservation), std::move(*permit), total).status;
}
} // namespace chronolog
