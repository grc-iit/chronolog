#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <thread>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <ArchiveReadingRequestQueue.h>
#include <PlaybackService.h>
#include <PlayerDataStore.h>
#include <QueryResponseTransferAgent.h>
#include <ReplayCoverage.h>
#include <TailCut.h>
#include <private/PlaybackSubmitAck.h>

namespace tl = thallium;
namespace chl = chronolog;

chronolog::PlaybackService::PlaybackService(std::shared_ptr<PlaybackRpcOwner> const& owner,
                                            uint16_t service_provider_id,
                                            chronolog::PlayerDataStore& activeDataStore,
                                            chronolog::ArchiveReadingRequestQueue& archive_reading_queue,
                                            RegistrationObserver observer)
    : tl::provider<PlaybackService>(*owner->engine, service_provider_id)
    , owner_(owner)
    , playbackEngine(*owner->engine)
    , theActiveDataStore(activeDataStore)
    , theArchiveReadingRequestQueue(archive_reading_queue)
    , registrationObserver_(std::move(observer))
{}

void chronolog::PlaybackService::registerProcedures()
{
    if(registrationObserver_)
        registrationObserver_(*this, false);
    define("playback_service_available", &PlaybackService::playback_service_available);
    if(registrationObserver_)
        registrationObserver_(*this, true);
    define("story_playback_request", &PlaybackService::story_playback_request);
    define("story_tail_request", &PlaybackService::story_tail_request);


    std::stringstream ss;
    ss << get_engine().self();
    LOG_INFO("[PlaybackService] Constructed at {}. ProviderID={}", ss.str(), get_provider_id());
}

////////////////////

chronolog::PlaybackService::~PlaybackService()
{
    LOG_DEBUG("[PlaybackService] Destructor called. Cleaning up...");

    {
        std::lock_guard<std::mutex> lock(hotFetchMutex);
        for(auto& client: hotFetchClients) { delete client.second; }
        hotFetchClients.clear();
    }

    std::lock_guard<std::mutex> lock(playbackServiceMutex);
    for(auto& agent: responseSenders)
    {
        agent.second->stopResponseThreads();
        delete agent.second;
    }
    responseSenders.clear();
}

//////////////////

chronolog::KeeperHotFetchClient* chronolog::PlaybackService::getHotFetchClient(chl::ServiceId const& keeper_service_id)
{
    // a client is bound to the provider id of the ServiceId it was made for
    KeeperServiceKey const key = keeper_service_id.identity();
    {
        std::lock_guard<std::mutex> lock(hotFetchMutex);
        auto client_iter = hotFetchClients.find(key);
        if(client_iter != hotFetchClients.end())
        {
            return client_iter->second;
        }
    }
    // engine lookup happens outside the cache mutex
    KeeperHotFetchClient* client = KeeperHotFetchClient::CreateKeeperHotFetchClient(
            owner_.lock(),
            keeper_service_id,
            std::chrono::milliseconds(owner_.lock()->policy.attempt_ms));
    if(client == nullptr)
    {
        return nullptr;
    }
    std::lock_guard<std::mutex> lock(hotFetchMutex);
    auto emplaced = hotFetchClients.emplace(key, client);
    if(!emplaced.second)
    {
        // another thread won the race; keep the cached one
        delete client;
    }
    return emplaced.first->second;
}

//////////////////


#ifndef NDEBUG
std::atomic<bool> chronolog::playbackQueryFailNextPrepare{false};
std::atomic<bool> chronolog::playbackQueryFailNextAckRespond{false};
std::atomic<bool> chronolog::playbackQueryFailNextArchiveSetup{false};
#endif

namespace chronolog
{
void PlaybackService::queueArchiveRead(QueryResponseAgent& agent,
                                       PlaybackQueryId const& query,
                                       ChronicleName const& chronicle,
                                       StoryName const& name,
                                       chrono_time start,
                                       chrono_time end,
                                       std::shared_ptr<PlaybackQueryResponse> const& response,
                                       EventPredicate const& predicate,
                                       TailQueryState const* tail)
{
    try
    {
#ifndef NDEBUG
        if(playbackQueryFailNextArchiveSetup.exchange(false, std::memory_order_acq_rel))
            throw std::runtime_error("playback archive setup failed");
#endif
        std::optional<ArchiveReadBound> bound;
        if(tail)
            bound.emplace(ArchiveReadBound::after(tail->after, tail->max_events));
        auto request = std::make_unique<ArchiveReadingRequest>(&agent,
                                                               query,
                                                               chronicle,
                                                               name,
                                                               start,
                                                               end,
                                                               response,
                                                               std::move(bound),
                                                               predicate);
        theArchiveReadingRequestQueue.pushReadingRequest(request.get());
        request.release();
    }
    catch(...)
    {
        // Remove the stash so a later query can reuse its key.
        agent.discard(query);
        throw;
    }
}

class PlaybackQueryWork final: public rpc::OwnedRpcWork<int>
{
public:
    PlaybackQueryWork(std::shared_ptr<PlaybackRpcOwner> owner,
                      PlaybackService* service,
                      rpc::RpcReservation child,
                      rpc::BulkPermits::Permit queryPermit,
                      rpc::BulkPermits::Permit sourcePermit,
                      tl::request const& request,
                      ServiceId receiver,
                      PlaybackQueryId const& query,
                      StoryId story,
                      std::string chronicle,
                      std::string name,
                      uint64_t start,
                      uint64_t end,
                      rpc::RpcDeadline ackDeadline,
                      EventPredicate const& predicate,
                      std::optional<PlaybackService::TailRequest> tail)
        : queryPermit_(std::move(queryPermit))
        , sourcePermit_(std::move(sourcePermit))
        , owner_(std::move(owner))
        , service_(service)
        , child_(std::move(child))
        , receiver_(std::move(receiver))
        , query_(query)
        , story_(story)
        , chronicle_(std::move(chronicle))
        , name_(std::move(name))
        , start_(start)
        , end_(end)
        , ackDeadline_(ackDeadline)
        , predicate_(predicate)
        , tail_(std::move(tail))
        , request_(request)
    {}
    rpc::RpcResult<int> run(rpc::OperationContext& operation) override
    {
        if(ackDeadline_.expired() || !operation.tryBeginDispatch())
            return {CL_ERR_DEADLINE_EXCEEDED, false, 0};
        try
        {
            // margo_irespond posts with timeout 0, so Margo arms no timer.
            // The attempt deadline is enforced after the post, and the call
            // returns only after Mercury has finished with the handle.
            auto ackBound = owner_->postedReplyDeadline(ackDeadline_, query_.id);
#ifndef NDEBUG
            if(playbackQueryFailNextAckRespond.exchange(false, std::memory_order_acq_rel))
            {
                constexpr auto budget = std::chrono::milliseconds(1);
                ackBound.limit = rpc::RpcDeadline::fromStart(rpc::RpcDeadline::Clock::now() - budget, budget);
            }
#endif
            if(rpc::respondPostedWithin(*request_, query_.id, ackBound) != HG_SUCCESS)
                throw std::runtime_error("playback ACK respond failed");
            request_.reset(); // Only after a known native answer, on worker.
#ifndef NDEBUG
            if(playbackQueryFailNextPrepare.exchange(false, std::memory_order_acq_rel))
            {
                response_.reset();
                return {CL_ERR_RPC_CAPACITY, true, 0};
            }
#endif
            auto* agent = tail_ ? service_->prepareTail(receiver_,
                                                        query_,
                                                        story_,
                                                        chronicle_,
                                                        name_,
                                                        tail_->after,
                                                        tail_->max_events,
                                                        operation.deadline(),
                                                        response_,
                                                        predicate_)
                                : service_->prepareQuery(receiver_,
                                                         query_,
                                                         story_,
                                                         chronicle_,
                                                         name_,
                                                         start_,
                                                         end_,
                                                         operation.deadline(),
                                                         response_,
                                                         predicate_);
            if(!agent)
            {
                // prepareQuery stores the response before a failed stash.
                // The bulk send never started, so drop it and return a local
                // reply. The runtime then releases this slot, both permits
                // and the unused child reservation. The client already has
                // the ACK and waits for a bulk reply until the replay
                // deadline, as it does today when no bulk arrives.
                response_.reset();
                return {CL_ERR_RPC_CAPACITY, true, 0};
            }
            response_ = agent->waitReadyOrDiscard(query_, operation.deadline());
            if(!response_)
                return {CL_ERR_OUTCOME_UNCONFIRMED, true, 0};
            auto result = agent->transferOwnedQueryResponse(response_,
                                                            std::move(child_),
                                                            std::move(*sourcePermit_),
                                                            operation.deadline());
            sourcePermit_.reset();
            if(result.status == CL_SUCCESS)
                return {CL_SUCCESS, true, 1};
            if(result.reply)
            {
                // The child finished. Its answer is the byte count, including
                // 0 when the reader took nothing. A reply releases this slot
                // and the query permit. The count is only that reply: 0 stays
                // 0, and any larger count is 1. A thrown or timed-out forward
                // has parked the exposed source on the owner until shutdown
                // (logged at the park site); a short count already dropped its
                // registration.
                return {result.status, true, *result.reply == 0 ? 0 : 1};
            }
            if(result.may_have_dispatched)
            {
                // The child owns the immutable encoded response and source
                // permit. The coordinator needs no new slot to report expiry.
                response_.reset();
                return {CL_ERR_OUTCOME_UNCONFIRMED, true, 0};
            }
            // The child did not dispatch. Return a local reply so the runtime
            // releases the slot, both permits and the child reservation, and
            // drop the prepared events. The scalar ACK is already sent.
            response_.reset();
            return {result.status, true, 0};
        }
        catch(...)
        {
            // respondPostedWithin returns only after Mercury has finished
            // with the handle, including when the attempt deadline cancelled
            // it. A failed post or a cancelled respond leaves the slot and
            // both permits to this local reply. Drop the request and any
            // prepared response.
            request_.reset();
            response_.reset();
            return {CL_ERR_OUTCOME_UNCONFIRMED, true, 0};
        }
    }

private:
    rpc::BulkPermits::Permit queryPermit_;
    std::optional<rpc::BulkPermits::Permit> sourcePermit_;
    std::shared_ptr<PlaybackRpcOwner> owner_;
    PlaybackService* service_;
    rpc::RpcReservation child_;
    ServiceId receiver_;
    PlaybackQueryId query_;
    StoryId story_;
    std::string chronicle_, name_;
    uint64_t start_, end_;
    rpc::RpcDeadline ackDeadline_;
    const EventPredicate predicate_;
    // set for story_tail_request; start_ and end_ are then unused
    std::optional<PlaybackService::TailRequest> tail_;
    std::shared_ptr<PlaybackQueryResponse> response_;
    std::optional<tl::request> request_;
};
} // namespace chronolog
void chronolog::PlaybackService::playback_service_available(tl::request const& request)
{
    auto owner = owner_.lock();
    auto entry = owner ? owner->enter() : std::optional<PlaybackRpcOwner::Entry>{};
    if(!entry)
        return;
    auto runtime = owner->runtime.lock();
    if(!runtime)
        return;
    auto permit = owner->queryPermits.acquire();
    if(!permit)
        return;
    auto reserved = runtime->reserve(rpc::RpcDeadline::after(std::chrono::milliseconds(owner->policy.attempt_ms)));
    if(!reserved)
        return;
    class Ready final: public rpc::OwnedRpcWork<int>
    {
        rpc::BulkPermits::Permit permit_;
        std::shared_ptr<PlaybackRpcOwner> owner_;
        tl::request request_;

    public:
        Ready(rpc::BulkPermits::Permit permit, std::shared_ptr<PlaybackRpcOwner> owner, tl::request const& request)
            : permit_(std::move(permit))
            , owner_(std::move(owner))
            , request_(request)
        {}
        rpc::RpcResult<int> run(rpc::OperationContext& operation) override
        {
            if(!operation.tryBeginDispatch())
                return {CL_ERR_DEADLINE_EXCEEDED, false, 0};
            try
            {
                request_.respond(1);
                return {CL_SUCCESS, true, 1};
            }
            catch(...)
            {
                return {CL_ERR_OUTCOME_UNCONFIRMED, true, {}};
            }
        }
    };
    try
    {
        runtime->submit<int>(std::move(reserved), std::make_shared<Ready>(std::move(*permit), owner, request))
                .releaseToRuntime();
    }
    catch(...)
    {}
}
namespace
{
// Answers a query the player will not run, so that its client does not wait out
// the replay deadline. The client may be gone, so the answer is given up at
// attempt, the deadline for admitting and answering the request. Margo may
// still wait for Mercury to settle a cancelled send after that.
void refuseQuery(tl::request const& request, uint32_t answer, chronolog::rpc::RpcDeadline const& attempt) noexcept
{
    auto left = std::chrono::duration<double, std::milli>(attempt.remaining());
    // No time left: the attempt is over, so send nothing. The client then
    // waits out its replay deadline, as for a lost answer.
    if(left.count() <= 0)
        return;
    try
    {
        chronolog::rpc::respondWithin(request, answer, left);
    }
    catch(...)
    {}
}
} // namespace

void chronolog::PlaybackService::story_playback_request(tl::request const& request,
                                                        ServiceId const& receiver,
                                                        PlaybackQueryId const& query,
                                                        StoryId const& story,
                                                        ChronicleName const& chronicle,
                                                        StoryName const& name,
                                                        chrono_time const& start,
                                                        chrono_time const& end,
                                                        EventPredicate const& predicate)
{
    // a replay that starts at 0 starts at the earliest event time; see
    // replayStartTime
    submitQuery(request, receiver, query, story, chronicle, name, replayStartTime(start), end, predicate, std::nullopt);
}
void chronolog::PlaybackService::story_tail_request(tl::request const& request,
                                                    ServiceId const& receiver,
                                                    PlaybackQueryId const& query,
                                                    StoryId const& story,
                                                    ChronicleName const& chronicle,
                                                    StoryName const& name,
                                                    TailPosition const& after,
                                                    uint32_t const& max_events,
                                                    EventPredicate const& predicate)
{
    submitQuery(request,
                receiver,
                query,
                story,
                chronicle,
                name,
                replayStartTime(after.time),
                UINT64_MAX,
                predicate,
                TailRequest{after, tailMaxEvents(max_events)});
}
void chronolog::PlaybackService::submitQuery(tl::request const& request,
                                             ServiceId const& receiver,
                                             PlaybackQueryId const& query,
                                             StoryId const& story,
                                             ChronicleName const& chronicle,
                                             StoryName const& name,
                                             chrono_time start,
                                             chrono_time end,
                                             EventPredicate const& predicate,
                                             std::optional<TailRequest> tail)
{
    auto started = rpc::RpcDeadline::Clock::now();
    auto owner = owner_.lock();
    auto attempt = rpc::RpcDeadline::fromStart(
            started,
            std::chrono::milliseconds(owner ? owner->policy.attempt_ms : RpcTimeoutPolicy{}.attempt_ms));
    auto entry = owner ? owner->enter() : std::optional<PlaybackRpcOwner::Entry>{};
    if(!entry)
    {
        refuseQuery(request, kPlaybackNotServing, attempt);
        return;
    }
    if(predicate.validate() != CL_SUCCESS)
    {
        refuseQuery(request, kPlaybackInvalidArgument, attempt);
        return;
    }
    auto deadline = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(owner->policy.replay_ms));
    auto admission = owner->reserveQuery(deadline, attempt);
    auto runtime = owner->runtime.lock();
    if(!admission || !runtime)
    {
        // Closing, or else the admission lock, a query permit, a
        // response-source permit or a runtime slot was not free in time.
        admission.reset();
        refuseQuery(request, !runtime || owner->closing() ? kPlaybackNotServing : kPlaybackAtCapacity, attempt);
        return;
    }
    try
    {
        auto work = std::make_shared<PlaybackQueryWork>(owner,
                                                        this,
                                                        std::move(admission->response),
                                                        std::move(admission->queryPermit),
                                                        std::move(admission->sourcePermit),
                                                        request,
                                                        receiver,
                                                        query,
                                                        story,
                                                        chronicle,
                                                        name,
                                                        start,
                                                        end,
                                                        attempt,
                                                        predicate,
                                                        std::move(tail));
        auto pending = runtime->submit<int>(std::move(admission->coordinator), std::move(work));
        if(pending.queued())
        {
            pending.releaseToRuntime();
            return;
        }
    }
    catch(...)
    {}
    // No job was queued, so nothing else will answer. Give back what admission
    // still holds before the send; work already handed to the runtime is
    // cleaned up by its worker.
    admission.reset();
    refuseQuery(request, kPlaybackAtCapacity, attempt);
}
chronolog::QueryResponseAgent*
chronolog::PlaybackService::prepareQuery(ServiceId const& receiver,
                                         PlaybackQueryId const& query,
                                         StoryId const& story,
                                         ChronicleName const& chronicle,
                                         StoryName const& name,
                                         chrono_time const& start,
                                         chrono_time const& end,
                                         rpc::RpcDeadline const& deadline,
                                         std::shared_ptr<PlaybackQueryResponse>& response,
                                         EventPredicate const& predicate)
{
    auto owner = owner_.lock();
    auto runtime = owner ? owner->runtime.lock() : nullptr;
    if(!owner || !runtime)
        return nullptr;
    QueryResponseAgent* agent = responseAgentFor(owner, receiver);
    if(!agent)
        return nullptr;
    auto storyRoster = theActiveDataStore.getStoryRoster(story);
    auto const& keepers = storyRoster.keepers;
    // No start identity: a replay still fetches the whole [start, end).
    HotFanout fanout = fetchHotRanges(owner,
                                      runtime,
                                      storyRoster,
                                      story,
                                      start,
                                      end,
                                      262144,
                                      TailPosition{},
                                      deadline,
                                      true,
                                      predicate);
    auto& hot = fanout.hot;
    bool const allAnswered = fanout.allAnswered, anyTruncated = fanout.anyTruncated;
    // The coverage reads the replies' last events, which splitHotRange moves
    // out of them, so it comes first.
    StoryCoverage coverage = storyCoverage(rosterReplies(keepers, fanout), start, end);
    auto split = splitHotRange(hot, start, end);
    LOG_DEBUG("[PlaybackService] query_id {} story_id {} range {}-{} keepers {} hot_boundary {} hot_events {} "
              "complete_through {} holding_back {}",
              query.id,
              story,
              start,
              end,
              keepers.size(),
              split.boundary,
              split.hotEvents.size(),
              coverage.complete_through,
              coverage.holding_back.size());
    auto plan = planReplay(split, start, end, allAnswered, anyTruncated);
    response = std::make_shared<PlaybackQueryResponse>(query);
    response->complete = plan.complete;
    response->complete_through = coverage.complete_through;
    response->holding_back = std::move(coverage.holding_back);
    for(auto const& event: split.hotEvents)
        response->events.emplace_back(event.eventTime,
                                      event.clientId,
                                      event.eventIndex,
                                      event.logRecord,
                                      event.fieldsBlock);
    LOG_DEBUG("[PlaybackService] query {} for story_id {} got {} hot events from {} keeper(s)",
              query.id,
              story,
              response->events.size(),
              keepers.size());
    if(agent->stashOwnedQueryResponse(query, response, !plan.archiveNeeded, start) != CL_SUCCESS)
        return nullptr;
    if(plan.archiveNeeded)
        queueArchiveRead(*agent, query, chronicle, name, start, plan.archiveEnd, response, predicate);
    return agent;
}

chronolog::QueryResponseAgent*
chronolog::PlaybackService::responseAgentFor(std::shared_ptr<PlaybackRpcOwner> const& owner, ServiceId const& receiver)
{
    std::lock_guard<std::mutex> lock(playbackServiceMutex);
    auto found = responseSenders.find(receiver.get_service_endpoint());
    if(found != responseSenders.end())
        return found->second;
    auto created = std::unique_ptr<QueryResponseAgent>(QueryResponseAgent::CreateQueryResponseAgent(owner, receiver));
    if(!created)
        return nullptr;
    auto* agent = created.get();
    responseSenders.emplace(receiver.get_service_endpoint(), created.release());
    return agent;
}
chronolog::PlaybackService::HotFanout
chronolog::PlaybackService::fetchHotRanges(std::shared_ptr<PlaybackRpcOwner> const& owner,
                                           std::shared_ptr<rpc::RpcRuntime> const& runtime,
                                           PlayerDataStore::StoryKeeperRoster const& storyRoster,
                                           StoryId const& story,
                                           uint64_t start,
                                           uint64_t end,
                                           uint64_t max_events,
                                           TailPosition const& start_after,
                                           rpc::RpcDeadline const& deadline,
                                           bool include_open,
                                           EventPredicate const& predicate)
{
    auto const& keepers = storyRoster.keepers;
    auto hotDeadline = KeeperHotFetchClient::fanoutDeadline(deadline,
                                                            rpc::RpcDeadline::Clock::now(),
                                                            std::chrono::milliseconds(owner->policy.attempt_ms));
    // Each fetch needs a hot permit and a slot, and there are two permits, so
    // the keepers are fetched in waves of at most two. A wave waits, up to
    // the hot deadline, until it holds all its permits and slots, then issues
    // its fetches together. A keeper not fetched before the deadline makes the
    // reply partial, as one that does not answer does.
    HotFanout fanout;
    // fanout.hot[replyOf[k]] is the reply of keepers[k]; kNotFetched for a
    // keeper the loop never reached or had no client for
    fanout.replyOf.assign(keepers.size(), kNotFetched);
    for(size_t next = 0; next < keepers.size();)
    {
        size_t const want = std::min<size_t>(2, keepers.size() - next);
        std::vector<rpc::RpcReservation> reserved;
        std::vector<rpc::BulkPermits::Permit> hotPermits;
        // Allocated here, not under the admission lock.
        reserved.reserve(want);
        hotPermits.reserve(want);
        while(reserved.size() < want && !hotDeadline.expired())
        {
            {
                std::unique_lock<std::timed_mutex> lock(owner->admissionMutex, std::defer_lock);
                if(!lock.try_lock_until(hotDeadline.expiresAt()))
                    break;
                while(reserved.size() < want)
                {
                    auto permit = owner->hotPermits.acquire();
                    if(!permit)
                        break;
                    auto slot = runtime->reserve(hotDeadline);
                    if(!slot)
                        break;
                    hotPermits.push_back(std::move(*permit));
                    reserved.push_back(std::move(slot));
                }
            }
            if(reserved.size() < want)
            {
                // Give back a partial wave, so two queries cannot each hold
                // one permit and wait for the other's.
                reserved.clear();
                hotPermits.clear();
                std::this_thread::sleep_for(std::min(hotDeadline.remaining(),
                                                     rpc::RpcDeadline::Clock::duration(std::chrono::milliseconds(1))));
            }
        }
        if(reserved.size() < want)
        {
            fanout.allAnswered = false;
            break;
        }
        std::vector<KeeperHotFetchClient*> clients;
        std::vector<size_t> fetched; // the roster index of each client
        for(size_t i = 0; i < want; ++i)
        {
            auto index = storyRoster.fetchOrder[next + i];
            auto* client = getHotFetchClient(keepers[index]);
            if(client)
            {
                clients.push_back(client);
                fetched.push_back(index);
            }
            else
                fanout.allAnswered = false;
        }
        auto barrier = std::make_shared<rpc::FanoutIssueBarrier>(static_cast<unsigned>(clients.size()));
        std::vector<std::pair<KeeperHotFetchClient*, rpc::RpcPending<HotRangeResponse>>> pending;
        for(size_t i = 0; i < clients.size(); ++i)
            pending.emplace_back(
                    clients[i],
                    clients[i]->fetchRangeAsync(std::move(reserved[i]),
                                                story,
                                                start,
                                                end,
                                                max_events,
                                                barrier,
                                                std::optional<rpc::BulkPermits::Permit>(std::move(hotPermits[i])),
                                                start_after,
                                                include_open,
                                                predicate));
        for(size_t i = 0; i < pending.size(); ++i)
        {
            fanout.replyOf[fetched[i]] = fanout.hot.size();
            fanout.hot.push_back(pending[i].first->waitForRange(pending[i].second));
            fanout.allAnswered &= fanout.hot.back().answered;
            fanout.anyTruncated |= fanout.hot.back().truncated;
        }
        next += want;
    }
    return fanout;
}
std::vector<chronolog::KeeperReply> chronolog::PlaybackService::rosterReplies(std::vector<ServiceId> const& keepers,
                                                                              HotFanout const& fanout)
{
    std::vector<KeeperReply> roster;
    roster.reserve(keepers.size());
    for(size_t k = 0; k < keepers.size(); ++k)
    {
        roster.push_back(KeeperReply{chronolog::to_string(keepers[k]),
                                     (fanout.replyOf[k] == kNotFetched) ? nullptr : &fanout.hot[fanout.replyOf[k]]});
    }
    return roster;
}
chronolog::QueryResponseAgent* chronolog::PlaybackService::prepareTail(ServiceId const& receiver,
                                                                       PlaybackQueryId const& query,
                                                                       StoryId const& story,
                                                                       ChronicleName const& chronicle,
                                                                       StoryName const& name,
                                                                       TailPosition const& after,
                                                                       uint32_t max_events,
                                                                       rpc::RpcDeadline const& deadline,
                                                                       std::shared_ptr<PlaybackQueryResponse>& response,
                                                                       EventPredicate const& predicate)
{
    auto owner = owner_.lock();
    auto runtime = owner ? owner->runtime.lock() : nullptr;
    if(!owner || !runtime)
        return nullptr;
    QueryResponseAgent* agent = responseAgentFor(owner, receiver);
    if(!agent)
        return nullptr;
    uint32_t const max = tailMaxEvents(max_events);
    // Every event after `after` lies at or after its time, and no event has
    // time 0. The keepers serve the events strictly after `after` (a time with
    // no identity sends none).
    uint64_t const start = replayStartTime(after.time);
    auto storyRoster = theActiveDataStore.getStoryRoster(story);
    auto const& keepers = storyRoster.keepers;
    HotFanout fanout = fetchHotRanges(owner,
                                      runtime,
                                      storyRoster,
                                      story,
                                      start,
                                      UINT64_MAX,
                                      max,
                                      after,
                                      deadline,
                                      false,
                                      predicate);
    // The coverage reads the replies' last events, which splitHotRange moves
    // out of them, so it comes first.
    StoryCoverage coverage = storyCoverage(rosterReplies(keepers, fanout), start, UINT64_MAX);
    bool modeOff = false;
    for(auto const& reply: fanout.hot) modeOff |= (reply.answered && reply.frontier_state == FrontierState::MODE_OFF);
    auto split = splitHotRange(fanout.hot, start, UINT64_MAX);
    // a keeper reporting known_W 0 sends the archive read to the story bound's
    // end, but only when every keeper answered
    auto plan = planTailArchiveRead(after,
                                    coverage.bound,
                                    split.boundary,
                                    fanout.allAnswered && split.answeredWithoutWatermark);

    response = std::make_shared<PlaybackQueryResponse>(query);
    // A tail reports a stall, a keeper that did not answer or an unreadable
    // archive through next and holding_back, not as a partial reply.
    response->complete = true;
    response->holding_back = std::move(coverage.holding_back);
    std::vector<Event> hot;
    hot.reserve(split.hotEvents.size());
    for(auto const& event: split.hotEvents)
        hot.emplace_back(event.eventTime, event.clientId, event.eventIndex, event.logRecord, event.fieldsBlock);
    LOG_DEBUG("[PlaybackService] tail query_id {} story_id {} after {} max_events {} keepers {} story_bound {} "
              "hot_boundary {} hot_events {} mode_off {} archive [{}, {}) needed {}",
              query.id,
              story,
              chronolog::to_string(eventOrderPoint(after)),
              max,
              keepers.size(),
              chronolog::to_string(coverage.bound),
              split.boundary,
              hot.size(),
              modeOff,
              plan.start,
              plan.end,
              plan.needed);
    if(modeOff || !plan.needed)
    {
        // Nothing to wait for: the cut is made now. Mode off gives status
        // CL_ERR_FRONTIER_UNAVAILABLE, no events, next = after and frontier 0,
        // with the keeper listed in holding_back as mode_off.
        applyTailCut(*response, cutTail(after, max, coverage.bound, modeOff, TailArchivePart{}, std::move(hot), {}));
        return agent->stashOwnedQueryResponse(query, response, true, start) == CL_SUCCESS ? agent : nullptr;
    }
    // The archive part is read asynchronously; the reading agent hands its
    // events and stop point to the agent, which makes the cut (TailCut.h).
    response->events = std::move(hot);
    TailQueryState const tail{after, max, coverage.bound};
    if(agent->stashOwnedTailResponse(query, response, tail) != CL_SUCCESS)
        return nullptr;
    queueArchiveRead(*agent, query, chronicle, name, plan.start, plan.end, response, predicate, &tail);
    return agent;
}
