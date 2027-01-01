#include <VisorClientPortal.h>
#include <chrono_monitor.h>
#include <KeeperRegistry.h>
#include <ClientPortalService.h>
#include <private/RpcReply.h>
#include <ConnectResponseMsg.h>
#include <InMemoryCatalogStore.h>
#include <TaskClaimLogText.h>
#include <TaskClaimRules.h>
#include <chronolog_client.h>
#include <thallium/serialization/stl/pair.hpp>
#include <algorithm>
#include <thread>
#include <optional>
#include <string_view>
#include <type_traits>
namespace chronolog
{
namespace
{
using namespace std::chrono_literals;
struct PortalWork final: rpc::OwnedRpcWork<std::shared_ptr<VisorControlReply>>
{
    std::shared_ptr<VisorClientPortal::Core> core;
    VisorControlAction action;
    ClientId client;
    std::string chronicle, story;
    uint32_t account, protocol;
    std::optional<thallium::request> request;
    uint64_t arrival;
    PortalWork(std::shared_ptr<VisorClientPortal::Core> c,
               VisorControlAction a,
               ClientId id,
               std::string const& cn,
               std::string const& sn,
               uint32_t account,
               uint32_t protocol,
               thallium::request const* req)
        : core(std::move(c))
        , action(a)
        , client(id)
        , chronicle(cn)
        , story(sn)
        , account(account)
        , protocol(protocol)
        , arrival(core->arrive(a, id, cn, sn))
    {
        if(req)
        {
            request.emplace(*req);
            ++core->incomingRequests;
        } // margo_ref_incr; only after admission.
    }
    ~PortalWork() override
    {
        core->depart(action, client, chronicle, story);
        if(request)
        {
            request.reset();
            --core->incomingRequests;
        }
    }
    rpc::RpcResult<std::shared_ptr<VisorControlReply>> run(rpc::OperationContext& context) override
    {
        if(!context.tryBeginDispatch())
            return {CL_ERR_DEADLINE_EXCEEDED, false, std::nullopt};
        auto reply = core->Execute(action, client, chronicle, story, account, protocol, context.deadline(), arrival);
        if(request)
        {
            // request carries a native handle ref; Core retains engine/provider.
            // Native response, serialization and handle destruction are charged
            // to this same worker slot, including a response that settles late.
            switch(action)
            {
                case VisorControlAction::Connect:
                    rpc::respond(*request,
                                 reply->status == CL_SUCCESS ? ConnectResponseMsg(CL_SUCCESS, client, core->leaseSecs)
                                                             : ConnectResponseMsg(reply->status, ClientId{0}));
                    break;
                case VisorControlAction::Acquire:
                case VisorControlAction::AcquireExisting:
                    rpc::respond(*request, reply->acquisition);
                    break;
                case VisorControlAction::ShowChronicles:
                case VisorControlAction::ShowStories:
                    rpc::respond(*request, std::make_pair(reply->status, reply->names));
                    break;
                default:
                    rpc::respond(*request, reply->status);
                    break;
            }
        }
        return {reply->status, true, std::move(reply)};
    }
};
std::shared_ptr<VisorControlReply> failure(int status)
{
    auto r = std::make_shared<VisorControlReply>();
    r->status = status;
    r->acquisition = AcquireStoryResponseMsg(status, 0, {});
    return r;
}

// Count through the reply so public quiescence includes work outside the slot runtime.
struct TaskClaimActivity
{
    explicit TaskClaimActivity(std::atomic<std::size_t>& count)
        : count(count)
    {
        ++count;
    }
    ~TaskClaimActivity() { --count; }
    TaskClaimActivity(TaskClaimActivity const&) = delete;
    TaskClaimActivity& operator=(TaskClaimActivity const&) = delete;
    std::atomic<std::size_t>& count;
};

struct TaskClaimLog
{
    char const* call;
    ClientId client;
    std::string_view chronicle, task;
    uint64_t number = 0;
    std::string_view holder = {};
    bool infoOnSuccess = false;
};

template <typename Reply, typename Run>
void answerTaskClaim(VisorClientPortal::Core& core,
                     thallium::request const& request,
                     TaskClaimLog const& log,
                     Run run,
                     std::string const* requestId = nullptr)
{
    Reply reply;
    std::optional<TaskClaimActivity> activity;
    if(!core.shuttingDown.load())
        activity.emplace(core.taskClaimRequests);
    // Publish the count before checking admission again. Quiesce either sees
    // this count or closes admission before the recheck.
    if(!activity || core.shuttingDown.load())
    {
        reply.status = CL_ERR_SHUTDOWN_INCOMPLETE;
    }
    else
    {
        try
        {
            reply.now = core.taskClock();
            reply = run(reply.now);
        }
        catch(...)
        {
            reply.status = CL_ERR_UNKNOWN;
        }
    }
    if constexpr(std::is_same_v<Reply, TaskClaimReply>)
    {
        if(requestId && reply.request_id != *requestId)
            reply.request_id = *requestId;
    }
    bool const answered = respondToTaskClaim(request, reply);

    try
    {
        if(!answered)
        {
            LOG_DEBUG("[VisorClientPortal] No answer sent for {}: ClientID={} chronicle=\"{}\" task=\"{}\" status={}",
                      log.call,
                      log.client,
                      taskClaimLogText(log.chronicle),
                      taskClaimLogText(log.task),
                      reply.status);
        }
        if(reply.status != CL_SUCCESS)
        {
            LOG_DEBUG("[VisorClientPortal] {} refused: ClientID={} chronicle=\"{}\" task=\"{}\" number={} "
                      "holder=\"{}\" status={}",
                      log.call,
                      log.client,
                      taskClaimLogText(log.chronicle),
                      taskClaimLogText(log.task),
                      log.number,
                      taskClaimLogText(log.holder),
                      reply.status);
        }
        else if constexpr(std::is_same_v<Reply, TaskClaimReply>)
        {
            if(log.infoOnSuccess && reply.claim)
            {
                auto const& claim = *reply.claim;
                LOG_INFO("[VisorClientPortal] {} accepted: ClientID={} chronicle=\"{}\" task=\"{}\" number={} "
                         "holder=\"{}\"",
                         log.call,
                         log.client,
                         taskClaimLogText(claim.chronicle),
                         taskClaimLogText(claim.task),
                         claim.number,
                         taskClaimLogText(claim.holder));
            }
        }
    }
    catch(...)
    {} // A logging error cannot escape the handler.
}
} // namespace
VisorClientPortal::Core::Core()
    : Core(std::make_shared<InMemoryCatalogStore>())
{
    catalogLoaded.store(true, std::memory_order_release);
}
VisorClientPortal::Core::Core(std::shared_ptr<VisorCatalogStore> store)
    : catalog(std::move(store))
    , taskClock(
              []
              {
                  return std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                          .count();
              })
    , directory(*catalog)
{
    clients.setChronicleMetaDirectory(&directory);
    directory.set_client_registry_manager(&clients);
}
VisorClientPortal::Core::~Core() { StopLeaseTimer(); }
int VisorClientPortal::Core::LoadCatalog(CatalogSnapshot& loaded)
{
    int status = catalog->load(loaded);
    if(status != CL_SUCCESS)
    {
        LOG_ERROR("[VisorClientPortal] Cannot load the catalog: {}", status);
        return status;
    }
    status = directory.load(loaded);
    if(status != CL_SUCCESS)
        return status;
    // Time spent down is not charged: every loaded client and acquisition
    // gets a full lease from now. Each keeps the length it was stored with
    // when that is longer, so a lease shortened in the config does not expire
    // a record or a hold whose client renews at the old interval.
    std::map<StoryId, CatalogStory const*> names;
    for(auto const& row: loaded.stories) names.emplace(row.id, &row);
    for(auto const& row: loaded.clients) leases.addClient(row.client, std::max(row.lease_secs, leaseSecs));
    for(auto const& row: loaded.acquisitions)
    {
        auto story = names.find(row.story);
        // The store refuses a catalog with such a row, so this is not reached.
        if(story == names.end())
            LOG_ERROR("[VisorClientPortal] The loaded acquisition of StoryID={} by ClientID={} names no loaded story; "
                      "it gets no lease",
                      row.story,
                      row.client);
        else
            leases.grant(row.story,
                         row.client,
                         story->second->chronicle,
                         story->second->story,
                         std::max(row.lease_secs, leaseSecs));
    }
    catalogLoaded.store(true, std::memory_order_release);
    return CL_SUCCESS;
}
RenewAcquisitionsResponseMsg VisorClientPortal::Core::Renew(ClientId client, std::vector<StoryId> const& stories)
{
    if(shuttingDown.load(std::memory_order_acquire))
        return RenewAcquisitionsResponseMsg(CL_ERR_SHUTDOWN_INCOMPLETE, {});
    std::vector<StoryId> notHeld;
    int status = leases.renew(client, stories, notHeld);
    if(status != CL_SUCCESS)
        LOG_DEBUG("[VisorClientPortal] Renewal from ClientID={}, which has no record: {}", client, status);
    else if(!notHeld.empty())
        LOG_DEBUG("[VisorClientPortal] Renewal from ClientID={} names {} stories it does not hold",
                  client,
                  notHeld.size());
    return RenewAcquisitionsResponseMsg(status, std::move(notHeld));
}

void VisorClientPortal::Core::ClaimTask(thallium::request const& rpcRequest,
                                        ClientId client,
                                        TaskClaimRequest const& request,
                                        bool takeOver)
{
    answerTaskClaim<TaskClaimReply>(
            *this,
            rpcRequest,
            {takeOver ? "TakeOverTaskClaim" : "ClaimTask",
             client,
             request.chronicle,
             request.task,
             request.after,
             request.holder,
             true},
            [&](uint64_t now)
            {
                if(checkTaskClaim(request) != CL_SUCCESS || request.seconds > taskClaimMaxSecs ||
                   !task_claim_rules::endTime(request.seconds, now))
                    return task_claim_rules::reply(CL_ERR_INVALID_ARG, now);
                return takeOver ? catalog->takeOverTask(request, now) : catalog->claimTask(request, now);
            },
            &request.request_id);
}

void VisorClientPortal::Core::ExtendTaskClaim(thallium::request const& request,
                                              ClientId client,
                                              std::string const& chronicle,
                                              std::string const& task,
                                              uint64_t number,
                                              uint64_t seconds,
                                              std::optional<std::string> const& note)
{
    answerTaskClaim<TaskClaimReply>(*this,
                                    request,
                                    {"ExtendTaskClaim", client, chronicle, task, number},
                                    [&](uint64_t now)
                                    {
                                        using namespace task_claim_rules;
                                        if(seconds > taskClaimMaxSecs ||
                                           !validUpdate(chronicle, task, {Change::Extend, number, note, seconds}, now))
                                            return reply(CL_ERR_INVALID_ARG, now);
                                        return catalog->extendTaskClaim(chronicle, task, number, seconds, note, now);
                                    });
}

void VisorClientPortal::Core::FinishTaskClaim(thallium::request const& request,
                                              ClientId client,
                                              std::string const& chronicle,
                                              std::string const& task,
                                              uint64_t number,
                                              TaskClaimState state,
                                              std::optional<EventId> const& result,
                                              std::optional<std::string> const& note)
{
    answerTaskClaim<TaskClaimReply>(
            *this,
            request,
            {"FinishTaskClaim", client, chronicle, task, number, {}, true},
            [&](uint64_t now)
            {
                using namespace task_claim_rules;
                if(!validUpdate(chronicle, task, {Change::Finish, number, note, 0, state, result}, now))
                    return reply(CL_ERR_INVALID_ARG, now);
                return catalog->finishTaskClaim(chronicle, task, number, state, result, note, now);
            });
}

void VisorClientPortal::Core::ReleaseTaskClaim(thallium::request const& request,
                                               ClientId client,
                                               std::string const& chronicle,
                                               std::string const& task,
                                               uint64_t number)
{
    answerTaskClaim<TaskClaimReply>(*this,
                                    request,
                                    {"ReleaseTaskClaim", client, chronicle, task, number},
                                    [&](uint64_t now)
                                    {
                                        using namespace task_claim_rules;
                                        if(!validUpdate(chronicle, task, {Change::Release, number}, now))
                                            return reply(CL_ERR_INVALID_ARG, now);
                                        return catalog->releaseTaskClaim(chronicle, task, number, now);
                                    });
}

void VisorClientPortal::Core::ListTaskClaims(thallium::request const& request,
                                             ClientId client,
                                             TaskClaimQuery const& query)
{
    answerTaskClaim<TaskClaimList>(*this,
                                   request,
                                   {"ListTaskClaims", client, query.chronicle, query.prefix},
                                   [&](uint64_t now)
                                   {
                                       if(auto status = checkTaskQuery(query); status != CL_SUCCESS)
                                           return TaskClaimList{status, now, {}, false};
                                       return catalog->listTaskClaims(query, now);
                                   });
}

void VisorClientPortal::Core::ExpireLeases()
{
    if(!registry || shuttingDown.load(std::memory_order_acquire))
        return;
    std::vector<VisorLeaseTable::ExpiredHold> holds;
    std::vector<ClientId> expiredClients;
    leases.expired(holds, expiredClients);
    if(holds.empty() && expiredClients.empty())
        return;
    if(afterLeaseScan)
        afterLeaseScan();
    auto budget = std::chrono::milliseconds(registry->adminOwner()->policy.control_ms);
    // Each expiry runs as a control action of its own, under operationMutex,
    // and claims its entry there: a release, renewal or repeated acquire that
    // ran since the scan keeps it from running. One that cannot get the
    // mutex in time is listed again on the next pass.
    // After a full restart every loaded hold expires at once, and each expiry
    // commits and may send a stop. Before each one the timer waits while a
    // client request waits for operationMutex, up to one control_ms, so a
    // pass of many expiries cannot hold client requests past their budget.
    auto yieldToRequests = [&]
    {
        auto until = rpc::RpcDeadline::after(budget);
        while(requestsWaiting.load(std::memory_order_acquire) != 0 && !until.expired() &&
              !shuttingDown.load(std::memory_order_acquire))
            std::this_thread::sleep_for(1ms);
        return !shuttingDown.load(std::memory_order_acquire);
    };
    for(auto const& hold: holds)
    {
        if(!yieldToRequests())
            return;
        Execute(VisorControlAction::ExpireLease,
                hold.client,
                hold.chronicle,
                hold.storyName,
                0,
                CLIENT_PROTOCOL_VERSION,
                rpc::RpcDeadline::after(budget));
    }
    for(auto client: expiredClients)
    {
        if(!yieldToRequests())
            return;
        Execute(VisorControlAction::ExpireClient,
                client,
                "",
                "",
                0,
                CLIENT_PROTOCOL_VERSION,
                rpc::RpcDeadline::after(budget));
    }
}
void VisorClientPortal::Core::StartLeaseTimer(std::chrono::milliseconds tick)
{
    std::lock_guard<std::mutex> lock(timerMutex);
    if(leaseTimer.joinable() || timerStopped)
        return;
    leaseTimer = std::thread(
            [this, tick]
            {
                std::unique_lock<std::mutex> lock(timerMutex);
                while(!timerStopped)
                {
                    // The deadline is read on the table's clock; the wait is
                    // real time, never longer than one tick.
                    auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(tick);
                    auto next = leases.nextDeadline();
                    if(next != VisorLeaseTable::Clock::time_point::max())
                    {
                        auto due = next - leases.now();
                        if(due < wait)
                            wait = std::max(std::chrono::duration_cast<std::chrono::milliseconds>(due),
                                            std::chrono::milliseconds(10));
                    }
                    timerWake.wait_for(lock, wait, [this] { return timerStopped; });
                    if(timerStopped)
                        break;
                    lock.unlock();
                    ExpireLeases();
                    lock.lock();
                }
            });
}
void VisorClientPortal::Core::StopLeaseTimer()
{
    {
        std::lock_guard<std::mutex> lock(timerMutex);
        timerStopped = true;
    }
    timerWake.notify_all();
    if(leaseTimer.joinable() && leaseTimer.get_id() != std::this_thread::get_id())
        leaseTimer.join();
}
VisorClientPortal::VisorClientPortal()
    : core_(std::make_shared<Core>())
{}
VisorClientPortal::VisorClientPortal(std::shared_ptr<VisorCatalogStore> store)
    : core_(std::make_shared<Core>(std::move(store)))
{}
int VisorClientPortal::LoadCatalog(CatalogSnapshot& loaded) { return core_->LoadCatalog(loaded); }
VisorClientPortal::~VisorClientPortal() { ShutdownServices(); }
void VisorClientPortal::ShutdownServices()
{
    core_->shuttingDown.store(true);
    // An expiry under way finishes its stop first, within control_ms.
    core_->StopLeaseTimer();
}
int VisorClientPortal::StartServices(RPCProviderConf const& conf, std::shared_ptr<KeeperRegistry> registry)
{
    return core_->StartServices(conf, std::move(registry));
}
int VisorClientPortal::Core::StartServices(RPCProviderConf const& conf, std::shared_ptr<KeeperRegistry> r)
{
    if(engine)
        return CL_SUCCESS;
    if(!catalogLoaded.load(std::memory_order_acquire))
    {
        LOG_ERROR("[VisorClientPortal] Refusing to open the client portal before the catalog is loaded");
        return CL_ERR_UNKNOWN;
    }
    bindRegistry(std::move(r));
    auto address = conf.PROTO_CONF + "://" + conf.IP + ":" + std::to_string(conf.BASE_PORT);
    auto mid = margo_init(address.c_str(), MARGO_SERVER_MODE, 1, 2);
    if(mid == MARGO_INSTANCE_NULL)
        return CL_ERR_UNKNOWN;
    engine = std::make_shared<thallium::engine>(mid);
    provider = ClientPortalService::CreateClientPortalService(*engine, conf.SERVICE_PROVIDER_ID, shared_from_this());
    // Provider roots Core through daemon lifetime. B12 must prove incoming and
    // outgoing settlement before breaking this lease and finalizing engines.
    return CL_SUCCESS;
}
int VisorClientPortal::Core::StartOwnedServices(RPCProviderConf const& conf,
                                                std::shared_ptr<KeeperRegistry> r,
                                                std::shared_ptr<thallium::engine> const& native)
{
    if(engine || !native)
        return CL_ERR_SHUTDOWN_INCOMPLETE;
    if(!catalogLoaded.load(std::memory_order_acquire))
    {
        LOG_ERROR("[VisorClientPortal] Refusing to open the client portal before the catalog is loaded");
        return CL_ERR_UNKNOWN;
    }
    bindRegistry(std::move(r));
    engine = native;
    provider = ClientPortalService::CreateOwned(*native, conf.SERVICE_PROVIDER_ID, shared_from_this(), ownedProvider);
    return CL_SUCCESS;
}
void VisorClientPortal::Core::bindRegistry(std::shared_ptr<KeeperRegistry> r)
{
    if(!r || r == registry)
        return;
    registry = std::move(r);
    std::weak_ptr<Core> weak = shared_from_this();
    registry->attachCatalog(catalog,
                            [weak](RecordingGroupId group,
                                   std::vector<FinishedDestroy> const& stories,
                                   rpc::RpcDeadline const& deadline)
                            {
                                auto core = weak.lock();
                                return core ? core->FinishReportedDestroys(group, stories, deadline) : CL_ERR_UNKNOWN;
                            });
}
int VisorClientPortal::Core::FinishReportedDestroys(RecordingGroupId group,
                                                    std::vector<FinishedDestroy> const& stories,
                                                    rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::mutex> lock(operationMutex, std::defer_lock);
    while(!deadline.expired() && !shuttingDown.load(std::memory_order_acquire) && !lock.try_lock())
        std::this_thread::sleep_for(std::min(deadline.remaining(), rpc::RpcDeadline::Clock::duration(1ms)));
    if(!lock.owns_lock())
        return CL_ERR_DEADLINE_EXCEEDED;
    int status = CL_SUCCESS;
    std::vector<StoryId> gone;
    for(auto const& report: stories)
    {
        // Another stats worker may have cleared the old row before we took operationMutex.
        if(!registry->matchesPendingDestroy(group, report))
            continue;
        auto const story = report.first;
        int deleted = directory.delete_pending_destroy(story, group);
        if(deleted == CL_SUCCESS || deleted == CL_ERR_NOT_EXIST)
        {
            LOG_INFO("[VisorClientPortal] The grapher of RecordingGroup {} finished the destroy of StoryID={}",
                     group,
                     story);
            gone.push_back(story);
        }
        else
        {
            LOG_ERROR("[VisorClientPortal] Cannot delete the pending destroy of StoryID={} for RecordingGroup {}: {}",
                      story,
                      group,
                      deleted);
            status = CL_ERR_UNKNOWN;
        }
    }
    if(registry)
        registry->forgetPendingDestroys(group, gone);
    return status;
}
void VisorClientPortal::Core::releaseOwnedServices()
{
    ownedProvider.reset();
    provider = nullptr;
    engine.reset();
    registry.reset();
}
namespace
{
std::optional<VisorClientPortal::Core::RequestKey>
orderedKey(VisorControlAction action, ClientId client, std::string const& chronicle, std::string const& story)
{
    switch(action)
    {
        case VisorControlAction::CreateChronicle:
        case VisorControlAction::DestroyChronicle:
            return VisorClientPortal::Core::RequestKey{client, chronicle, ""};
        case VisorControlAction::Acquire:
        case VisorControlAction::AcquireExisting:
        case VisorControlAction::Release:
        case VisorControlAction::DestroyStory:
            return VisorClientPortal::Core::RequestKey{client, chronicle, story};
        case VisorControlAction::Disconnect: // chronicle names are never empty
            return VisorClientPortal::Core::RequestKey{client, "", ""};
        default:
            return std::nullopt;
    }
}
} // namespace
uint64_t VisorClientPortal::Core::arrive(VisorControlAction action,
                                         ClientId client,
                                         std::string const& chronicle,
                                         std::string const& story)
{
    auto key = orderedKey(action, client, chronicle, story);
    if(!key)
        return 0;
    std::lock_guard<std::mutex> lock(arrivalMutex);
    ++arrivalEntries[*key].queued;
    return ++arrivals;
}
void VisorClientPortal::Core::depart(VisorControlAction action,
                                     ClientId client,
                                     std::string const& chronicle,
                                     std::string const& story)
{
    auto key = orderedKey(action, client, chronicle, story);
    if(!key)
        return;
    std::lock_guard<std::mutex> lock(arrivalMutex);
    auto it = arrivalEntries.find(*key);
    if(it != arrivalEntries.end() && --it->second.queued == 0)
        arrivalEntries.erase(it);
}
bool VisorClientPortal::Core::quiesce(rpc::RpcDeadline const& deadline)
{
    shuttingDown.store(true);
    std::unique_lock<std::timed_mutex> admission(admissionMutex, std::defer_lock);
    // Joining this short admission gate observes every older reserve/copy/submit.
    // Original admitted work still settles on the same C32 before proof.
    if(!admission.try_lock_until(deadline.expiresAt()))
        return false;
    admission.unlock();
    while(taskClaimRequests.load() != 0 && !deadline.expired())
        std::this_thread::sleep_for(std::min(deadline.remaining(), rpc::RpcDeadline::Clock::duration(1ms)));
    return !deadline.expired();
}
std::shared_ptr<VisorControlReply> VisorClientPortal::Core::Invoke(VisorControlAction action,
                                                                   ClientId client,
                                                                   std::string const& chronicle,
                                                                   std::string const& story,
                                                                   uint32_t account)
{
    auto started = rpc::RpcDeadline::Clock::now();
    if(!registry || shuttingDown.load(std::memory_order_acquire))
        return failure(CL_ERR_SHUTDOWN_INCOMPLETE);
    auto owner = registry->adminOwner();
    auto deadline = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(owner->policy.control_ms));
    std::unique_lock<std::timed_mutex> admission(admissionMutex, std::defer_lock);
    if(!admission.try_lock_until(deadline.expiresAt()) || deadline.expired())
        return failure(CL_ERR_DEADLINE_EXCEEDED);
    if(shuttingDown.load(std::memory_order_acquire))
        return failure(CL_ERR_SHUTDOWN_INCOMPLETE);
    auto token = owner->runtime.reserve(deadline);
    if(!token)
        return failure(token.status());
    auto work = std::make_shared<PortalWork>(shared_from_this(),
                                             action,
                                             client,
                                             chronicle,
                                             story,
                                             account,
                                             CLIENT_PROTOCOL_VERSION,
                                             nullptr);
    auto pending = owner->runtime.submit<std::shared_ptr<VisorControlReply>>(std::move(token), std::move(work));
    admission.unlock();
    auto result = pending.wait();
    return result.reply ? std::move(*result.reply) : failure(result.status);
}
void VisorClientPortal::Core::Dispatch(thallium::request const& request,
                                       VisorControlAction action,
                                       ClientId client,
                                       std::string const& chronicle,
                                       std::string const& story,
                                       uint32_t account,
                                       uint32_t protocol)
{
    auto started = rpc::RpcDeadline::Clock::now();
    if(!registry || shuttingDown.load(std::memory_order_acquire))
        return;
    auto owner = registry->adminOwner();
    auto deadline = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(owner->policy.control_ms));
    std::unique_lock<std::timed_mutex> admission(admissionMutex, std::defer_lock);
    if(!admission.try_lock_until(deadline.expiresAt()) || deadline.expired() ||
       shuttingDown.load(std::memory_order_acquire))
        return;
    auto token = owner->runtime.reserve(deadline);
    // At saturation no request copy, argument ownership, response context or
    // mutation is created. The unchanged-wire client must bound its own wait.
    if(!token)
    {
        static RefusalLog refusals;
        if(auto refused = refusals.note())
            LOG_WARNING("[VisorClientPortal] Dropped {} client request(s) without a reply since the last such "
                        "warning, the latest with status {}: no free slot among the visor's {} (rpc_slots). Those "
                        "clients get CL_ERR_OUTCOME_UNCONFIRMED when their control_ms runs out",
                        refused,
                        token.status(),
                        owner->runtime.capacity());
        return;
    }
    auto work = std::make_shared<PortalWork>(shared_from_this(),
                                             action,
                                             client,
                                             chronicle,
                                             story,
                                             account,
                                             protocol,
                                             &request);
    auto pending = owner->runtime.submit<std::shared_ptr<VisorControlReply>>(std::move(token), std::move(work));
    admission.unlock();
    pending.wait();
}
std::shared_ptr<VisorControlReply> VisorClientPortal::Core::Execute(VisorControlAction action,
                                                                    ClientId client,
                                                                    std::string const& chronicle,
                                                                    std::string const& story,
                                                                    uint32_t account,
                                                                    uint32_t protocol,
                                                                    rpc::RpcDeadline const& deadline,
                                                                    uint64_t arrival)
{
    bool const expiry = action == VisorControlAction::ExpireLease || action == VisorControlAction::ExpireClient;
    std::unique_lock<std::mutex> lock(operationMutex, std::defer_lock);
    {
        // A client request counts itself while it waits, so the lease timer
        // lets it in between two expiries.
        if(!expiry)
            ++requestsWaiting;
        while(!deadline.expired() && !shuttingDown.load(std::memory_order_acquire) && !lock.try_lock())
            std::this_thread::sleep_for(std::min(deadline.remaining(), rpc::RpcDeadline::Clock::duration(1ms)));
        if(!expiry)
            --requestsWaiting;
    }
    if(!lock.owns_lock() && shuttingDown.load(std::memory_order_acquire))
        return failure(CL_ERR_SHUTDOWN_INCOMPLETE);
    if(!lock.owns_lock() || deadline.expired())
        return failure(CL_ERR_DEADLINE_EXCEEDED);
    if(shuttingDown.load(std::memory_order_acquire))
        return failure(CL_ERR_SHUTDOWN_INCOMPLETE);
    if(auto key = orderedKey(action, client, chronicle, story); key && arrival != 0)
    {
        std::lock_guard<std::mutex> order(arrivalMutex);
        auto entry = arrivalEntries.find(*key);
        if(entry != arrivalEntries.end())
        {
            if(entry->second.lastRun > arrival)
                return failure(CL_ERR_OUTCOME_UNCONFIRMED);
            entry->second.lastRun = arrival;
        }
        // A disconnect releases everything the client holds: its requests
        // that arrived earlier and still wait must not run after it.
        if(action == VisorControlAction::Disconnect)
            for(auto it = arrivalEntries.lower_bound(RequestKey{client, "", ""});
                it != arrivalEntries.end() && std::get<0>(it->first) == client;
                ++it)
                it->second.lastRun = std::max(it->second.lastRun, arrival);
    }
    auto r = failure(CL_ERR_UNKNOWN);
    StoryId id = 0;
    bool last = false;
    // The pending_stops rows a release of each story's last hold commits
    // with its delete.
    auto stopRowsFor = [this](std::vector<StoryId> const& stories)
    { return registry ? registry->stopRowsFor(stories) : std::vector<CatalogPendingStop>{}; };
    // Every grapher confirmed the destroy of the chronicle (story empty) or
    // the story: its rows are deleted, which also clears their flag. If the
    // delete fails, the name stays, still flagged, and the registry keeps the
    // destroy as unconfirmed, so the next destroy, create or acquire of the
    // name sends it again and retries the delete.
    auto removeDestroyed = [&](std::string const& c, std::string const& s) -> int
    {
        int removed = s.empty() ? directory.destroy_chronicle(c) : directory.destroy_story(c, s);
        if(removed == CL_SUCCESS || removed == CL_ERR_NOT_EXIST)
            return CL_SUCCESS;
        if(s.empty())
            registry->restoreUnconfirmedChronicleDestruction(c);
        else
            registry->restoreUnconfirmedStoryDestruction(c, s, Chronicle::storyIdOf(c, s));
        return CL_ERR_OUTCOME_UNCONFIRMED;
    };
    // Every registered grapher confirmed the destroy of the chronicle (story
    // empty) or the story. With no pending_destroys row left the name is
    // removed as above. With rows left for groups whose grapher was not
    // registered, the flag moves to Confirmed and the name stays, blocked,
    // until the last of those graphers reports the destroy finished:
    // CL_ERR_DESTROY_PENDING. A failed commit keeps the destroy unconfirmed.
    auto confirmDestroyed = [&](std::string const& c, std::string const& s) -> int
    {
        auto confirmed = s.empty() ? directory.confirm_chronicle_destroy(c) : directory.confirm_story_destroy(c, s);
        if(confirmed.status == CL_SUCCESS && confirmed.hasPendingRows)
            return CL_ERR_DESTROY_PENDING;
        if(confirmed.status == CL_SUCCESS || confirmed.status == CL_ERR_NOT_EXIST)
            return removeDestroyed(c, s);
        if(s.empty())
            registry->restoreUnconfirmedChronicleDestruction(c);
        else
            registry->restoreUnconfirmedStoryDestruction(c, s, Chronicle::storyIdOf(c, s));
        return CL_ERR_OUTCOME_UNCONFIRMED;
    };
    // Runs before a destroy is sent: stores the groups the catalog does not
    // know yet, then commits the flag and a pending row for each group with
    // no registered grapher.
    auto commitDestroy = [&](std::string const& c, std::string const& s) -> KeeperRegistry::DestroyCommit
    {
        return [this, c, s](KeeperRegistry::DestroyGroups const& groups,
                            std::vector<CatalogPendingDestroy>& rows) -> int
        {
            for(auto group: groups.unstored)
                if(int stored = catalog->insertRecordingGroup(group); stored != CL_SUCCESS)
                {
                    LOG_ERROR("[VisorClientPortal] Cannot store RecordingGroup {} in the catalog: {}", group, stored);
                    return CL_ERR_UNKNOWN;
                }
            if(!groups.unregistered.empty())
                LOG_INFO("[VisorClientPortal] The destroy of {} stays pending for {} recording groups with no "
                         "registered grapher",
                         s.empty() ? c : c + "/" + s,
                         groups.unregistered.size());
            return s.empty() ? directory.destroy_chronicle_pending(c, groups.unregistered, rows)
                             : directory.destroy_story_pending(c, s, groups.unregistered, rows);
        };
    };
    // A destroy of the chronicle, or of the story, that a grapher did not
    // confirm is sent again before a create or acquire of the name, as an
    // unconfirmed stop is; once every grapher confirms it, the name is removed
    // here too, and the create or acquire goes on as for a new name.
    // The destroy gets half the time left, so the create or acquire still
    // answers within the client's budget when a grapher does not.
    // A name that still has pending rows of groups that were not registered
    // (its chronicle Confirmed, or the story itself) gets
    // CL_ERR_DESTROY_PENDING.
    auto finishDestruction = [&](std::string const& c, std::string const& s, bool* removedChronicle = nullptr) -> int
    {
        bool chronicleDestroyed = false, storyDestroyed = false;
        auto half = std::chrono::duration_cast<std::chrono::milliseconds>(deadline.remaining() / 2);
        auto resend = half > std::chrono::milliseconds::zero() ? rpc::RpcDeadline::after(half) : deadline;
        int status = registry->finishUnconfirmedDestruction(c,
                                                            s,
                                                            resend,
                                                            chronicleDestroyed,
                                                            storyDestroyed,
                                                            commitDestroy(c, ""),
                                                            commitDestroy(c, s));
        if(status != CL_SUCCESS)
            return status;
        if(chronicleDestroyed)
        {
            status = confirmDestroyed(c, "");
            if(removedChronicle != nullptr)
                *removedChronicle = status == CL_SUCCESS;
        }
        else if(storyDestroyed)
            status = confirmDestroyed(c, s);
        if(status != CL_SUCCESS)
            return status;
        if(directory.chronicle_destroy_confirmed(c) ||
           (!s.empty() && registry->hasPendingDestroys(Chronicle::storyIdOf(c, s))))
            return CL_ERR_DESTROY_PENDING;
        return CL_SUCCESS;
    };
    // The lease of a client record ExpireClient claimed, for a retry.
    std::optional<uint32_t> claimedLease;
    switch(action)
    {
        case VisorControlAction::Connect:
        {
            if(protocol != CLIENT_PROTOCOL_VERSION)
            {
                r->status = CL_ERR_PROTOCOL_VERSION_MISMATCH;
                break;
            }
            ClientInfo info;
            // A client loaded from the catalog is known already: its Connect
            // fills the record in and writes nothing.
            r->status = clients.claim_loaded_client(client, info);
            if(r->status != CL_ERR_NOT_EXIST)
                break;
            // The row, with the lease the client is answered with, is
            // committed before the client is known.
            int stored = catalog->insertClient(client, leaseSecs);
            if(stored != CL_SUCCESS)
            {
                LOG_ERROR("[VisorClientPortal] Cannot store ClientID={} in the catalog: {}", client, stored);
                r->status = stored == CL_ERR_INVALID_ARG ? CL_ERR_INVALID_ARG : CL_ERR_UNKNOWN;
                break;
            }
            r->status = clients.add_client_record(client, info);
            break;
        }
        case VisorControlAction::CreateChronicle:
            if(chronicle.empty())
            {
                r->status = CL_ERR_INVALID_ARG;
                break;
            }
            // A pending destroy that cannot be finished now leaves the old
            // chronicle in the directory, so nothing was created: the answer
            // is definite, and a later create sends the destroy again.
            r->status = finishDestruction(chronicle, "");
            if(r->status == CL_SUCCESS)
                r->status = directory.create_chronicle(chronicle);
            else if(r->status == CL_ERR_OUTCOME_UNCONFIRMED) // a destroy was pending
                r->status = CL_ERR_CHRONICLE_EXISTS;
            break;
        case VisorControlAction::Acquire:
        case VisorControlAction::AcquireExisting:
        {
            if(chronicle.empty() || story.empty())
            {
                r->status = CL_ERR_INVALID_ARG;
                break;
            }
            // AcquireExisting of a missing name needs no keepers, and sends no
            // pending destroy of the chronicle again.
            if(action == VisorControlAction::AcquireExisting && clients.get_client_info(client) &&
               !directory.has_story(chronicle, story))
            {
                r->status = CL_ERR_NOT_EXIST;
                break;
            }
            if(!registry->is_running())
            {
                r->status = CL_ERR_NO_KEEPERS;
                break;
            }
            // A client that disconnected, or never connected, holds nothing:
            // its acquire admitted after its disconnect (one admitted before
            // it is refused above as stale) must not record a story no release
            // will come for.
            if(!clients.get_client_info(client))
            {
                r->status = CL_ERR_NO_CONNECTION;
                break;
            }
            // Before the acquisition is added, so a destroy finished here never
            // deletes it. A chronicle destroyed here leaves CL_ERR_NOT_EXIST.
            r->status = finishDestruction(chronicle, story);
            if(r->status != CL_SUCCESS)
                break;
            // AcquireExisting ends here if the destroy finished above removed
            // the story. operationMutex is held until the hold is taken, so no
            // other destroy runs in between.
            r->status =
                    directory.prepare_acquisition(client, chronicle, story, id, action == VisorControlAction::Acquire);
            // The client already holds the story: an earlier acquire whose reply
            // it did not get. Answer with the story's current recording, as a
            // second client would get, so the client can settle that outcome.
            // The acquisition is the earlier call's, so this call never rolls it
            // back.
            bool repeated = r->status == CL_ERR_ACQUIRED;
            if(r->status != CL_SUCCESS && !repeated)
                break;
            StoryIncarnation incarnation;
            r->status = catalog->storyIncarnation(id, incarnation);
            if(r->status != CL_SUCCESS)
                break;
            std::vector<KeeperIdCard> keepers;
            ServiceId player;
            bool locallyRejectedBeforeSetup = false;
            // The acquisition row is committed, and the hold taken, once the
            // registry knows the story's group and before any start is sent
            // A failed commit is refused with nothing sent.
            bool held = false;
            RecordingGroupId group = 0;
            auto takeHold = [&](RecordingGroupId g) -> int
            {
                group = g;
                if(repeated)
                    return CL_SUCCESS;
                int status = directory.add_acquisition(client, chronicle, story, g, leaseSecs);
                held = status == CL_SUCCESS;
                return status;
            };
            r->status = registry->notifyRecordingGroupOfStoryRecordingStart(chronicle,
                                                                            story,
                                                                            id,
                                                                            keepers,
                                                                            player,
                                                                            &deadline,
                                                                            &locallyRejectedBeforeSetup,
                                                                            takeHold,
                                                                            incarnation);
            // This local proof is set only before roster admission/insertion and
            // child submission, never from a remote error code. Core exclusion
            // preserves this operation's acquisition until the checked rollback.
            // A refusal before the hold was taken leaves nothing to roll back
            // and its answer stands.
            bool rejectedBeforeSetup = r->status != CL_SUCCESS && locallyRejectedBeforeSetup && !repeated;
            // The registry runs takeHold last before it sends or answers, so
            // no local rejection follows a hold today. The rollback stays so
            // that a check added after takeHold cannot leave a hold, and its
            // row, behind for an acquire that sent nothing.
            if(rejectedBeforeSetup && held)
            {
                StoryId released = 0;
                bool wasLast = false;
                if(directory.release_story(client, chronicle, story, released, wasLast, id) == CL_SUCCESS)
                    held = false;
                else
                    r->status = CL_ERR_OUTCOME_UNCONFIRMED;
            }
            else if(!rejectedBeforeSetup && r->status != CL_SUCCESS && r->status != CL_ERR_DEADLINE_EXCEEDED &&
                    r->status != CL_ERR_RPC_CAPACITY)
                // The client holds the story and some start may have run, so no
                // answer may read as a definite failure: the client would forget
                // the acquisition this registry keeps. Its next acquire or release
                // of the story settles it. The client reads -22 and -24 as
                // unknown already.
                r->status = CL_ERR_OUTCOME_UNCONFIRMED;
            // A hold this call took, or the holder's repeated acquire, gets a
            // full lease from now, whatever the answer: a hold that stays
            // must also expire. The repeated acquire renews it, so an expiry
            // that has not yet run when it is answered no longer applies.
            if(held || repeated)
                leases.grant(id, client, chronicle, story, leaseSecs);
            // Dispatched/possibly dispatched setup retains acquisition. After a
            // lost reply or a remote -22/-24, a repeated acquire by the same
            // client settles the recording and answers with it.
            // The roster the acquire answers with is committed before the
            // answer; one already stored writes nothing. If the write fails
            // the client still holds the story and a start may have run, so
            // the answer is unconfirmed and its next acquire writes it.
            if(r->status == CL_SUCCESS &&
               directory.store_recording(CatalogRecording{id, group, keepers, player}) != CL_SUCCESS)
                r->status = CL_ERR_OUTCOME_UNCONFIRMED;
            if(r->status == CL_SUCCESS)
            {
                std::vector<ServiceId> services;
                for(auto const& k: keepers) services.push_back(k.getRecordingServiceId());
                r->acquisition = AcquireStoryResponseMsg(CL_SUCCESS, id, services, player, leaseSecs);
            }
            break;
        }
        case VisorControlAction::ExpireLease:
        case VisorControlAction::Release:
        {
            auto const storyId = Chronicle::storyIdOf(chronicle, story);
            std::optional<uint32_t> expiredLease;
            if(action == VisorControlAction::ExpireLease)
            {
                expiredLease = leases.claimHold(storyId, client);
                if(!expiredLease)
                {
                    r->status = CL_SUCCESS;
                    break;
                }
                LOG_INFO("[VisorClientPortal] The lease of ClientID={} on StoryName={} in ChronicleName={} expired; "
                         "releasing it",
                         client,
                         story,
                         chronicle);
            }
            // The stops a release of the last hold owes are committed with
            // its delete; they are kept only then.
            auto stops = stopRowsFor({storyId});
            r->status = directory.release_story(client, chronicle, story, id, last, 0, stops);
            if(r->status == CL_SUCCESS)
                leases.remove(id, client);
            else if(expiredLease && r->status == CL_ERR_UNKNOWN)
            {
                // The row's delete failed and the hold stays: try again in a
                // second.
                LOG_ERROR("[VisorClientPortal] Cannot release the expired hold of ClientID={} on StoryName={} in "
                          "ChronicleName={}; retrying",
                          client,
                          story,
                          chronicle);
                leases.retryHold({storyId, client, chronicle, story}, *expiredLease, 1s);
            }
            if(r->status == CL_SUCCESS && last)
            {
                registry->keepStopRows(stops);
                r->status = registry->notifyRecordingGroupOfStoryRecordingStop(id, &deadline);
            }
            break;
        }
        case VisorControlAction::DestroyStory:
        {
            bool held = false;
            r->status = directory.evaluate_story_destroy(chronicle, story, client, id, held);
            if(r->status != CL_SUCCESS)
                break;
            // A pending parent destroy covers this story. Finish it before
            // releasing a hold or writing a separate story destroy flag.
            bool parentRemoved = false;
            r->status = finishDestruction(chronicle, "", &parentRemoved);
            if(r->status != CL_SUCCESS || parentRemoved)
                break;
            if(held)
            {
                auto stops = stopRowsFor({id});
                r->status = directory.release_story(client, chronicle, story, id, last, 0, stops);
                if(r->status != CL_SUCCESS)
                    break;
                leases.remove(id, client);
                if(last)
                {
                    registry->keepStopRows(stops);
                    r->status = registry->notifyRecordingGroupOfStoryRecordingStop(id, &deadline);
                    if(r->status != CL_SUCCESS)
                        break;
                }
            }
            // The flag is committed once the destroy is about to be sent, so
            // a visor restart before every grapher confirmed sends it again.
            // If that write fails the answer is CL_ERR_UNKNOWN and nothing
            // goes to the graphers, but a hold the caller had is already
            // released and its stop sent, as when the destroy below answers
            // -22 or -24. The pending rows of groups with no registered
            // grapher are the visor's to finish: once every registered
            // grapher confirmed, the answer is CL_SUCCESS.
            r->status = registry->notifyAllGraphersOfStoryDestruction(chronicle,
                                                                      story,
                                                                      id,
                                                                      &deadline,
                                                                      commitDestroy(chronicle, story));
            if(r->status == CL_SUCCESS)
                r->status = confirmDestroyed(chronicle, story);
            if(r->status == CL_ERR_DESTROY_PENDING)
                r->status = CL_SUCCESS;
            break;
        }
        case VisorControlAction::DestroyChronicle:
        {
            std::vector<std::pair<StoryId, std::string>> held;
            r->status = directory.evaluate_chronicle_destroy(chronicle, client, held);
            if(r->status != CL_SUCCESS)
                break;
            for(auto const& item: held)
            {
                auto stops = stopRowsFor({item.first});
                r->status = directory.release_story(client, chronicle, item.second, id, last, 0, stops);
                if(r->status != CL_SUCCESS)
                    break;
                leases.remove(id, client);
                if(last)
                {
                    registry->keepStopRows(stops);
                    r->status = registry->notifyRecordingGroupOfStoryRecordingStop(id, &deadline);
                    if(r->status != CL_SUCCESS)
                        break;
                }
            }
            if(r->status != CL_SUCCESS)
                break;
            // As for a story: a failed flag write answers CL_ERR_UNKNOWN with
            // nothing sent to the graphers, after the caller's holds above
            // were released and their stops sent.
            r->status = registry->notifyAllGraphersOfChronicleDestruction(chronicle,
                                                                          &deadline,
                                                                          commitDestroy(chronicle, ""));
            if(r->status == CL_SUCCESS)
                r->status = confirmDestroyed(chronicle, "");
            if(r->status == CL_ERR_DESTROY_PENDING)
                r->status = CL_SUCCESS;
            break;
        }
        case VisorControlAction::ExpireClient:
            // A renewal, or an acquire that left a hold, since the timer
            // listed the record keeps it.
            claimedLease = leases.claimClient(client);
            if(!claimedLease)
            {
                r->status = CL_SUCCESS;
                break;
            }
            LOG_INFO("[VisorClientPortal] The lease of ClientID={}, which holds no story, expired; removing its "
                     "record",
                     client);
            [[fallthrough]];
        case VisorControlAction::Disconnect:
        {
            std::vector<StoryId> released;
            // The stops owed for each story the client is the last holder of
            // are committed with the client's delete.
            std::vector<StoryId> holding;
            {
                std::vector<std::pair<uint64_t, Story*>> snapshot;
                if(clients.get_acquired_stories_snapshot(client, snapshot) == CL_SUCCESS)
                    for(auto const& item: snapshot) holding.push_back(item.first);
            }
            auto stops = stopRowsFor(holding);
            r->status = directory.disconnect_client(client, released, stops);
            if(r->status != CL_SUCCESS)
            {
                if(action == VisorControlAction::ExpireClient)
                {
                    LOG_ERROR("[VisorClientPortal] Cannot remove the expired record of ClientID={}; retrying", client);
                    leases.retryClient(client, claimedLease.value_or(leaseSecs), 1s);
                }
                break;
            }
            leases.removeClient(client);
            registry->keepStopRows(stopsOfStories(released, stops));
            for(auto sid: released)
            {
                auto status = registry->notifyRecordingGroupOfStoryRecordingStop(sid, &deadline);
                if(status != CL_SUCCESS)
                    r->status = status;
            }
            // A client with no record, as after its record expired, is already
            // disconnected. A failure would leave its library connected, so it
            // could never Connect again.
            auto status = clients.get_client_info(client) ? clients.remove_client_record(client) : CL_SUCCESS;
            if(r->status == CL_SUCCESS)
                r->status = status;
            break;
        }
        case VisorControlAction::ShowChronicles:
            r->status = directory.show_chronicles(r->names);
            break;
        case VisorControlAction::ShowStories:
            r->status = directory.show_stories(chronicle, r->names);
            break;
    }
    if(action == VisorControlAction::Connect && r->status == CL_SUCCESS)
        leases.addClient(client, leaseSecs);
    if((action == VisorControlAction::Acquire || action == VisorControlAction::AcquireExisting) &&
       r->status != CL_SUCCESS)
        r->acquisition = AcquireStoryResponseMsg(r->status, id, {});
    return r;
}
int VisorClientPortal::ClientConnect(uint32_t account, ClientId& client, uint64_t& offset)
{
    offset = 0;
    return core_->Invoke(VisorControlAction::Connect, client, "", "", account)->status;
}
int VisorClientPortal::ClientDisconnect(ClientId const& c)
{
    return core_->Invoke(VisorControlAction::Disconnect, c)->status;
}
int VisorClientPortal::CreateChronicle(ClientId const& c, ChronicleName const& n)
{
    return core_->Invoke(VisorControlAction::CreateChronicle, c, n)->status;
}
int VisorClientPortal::DestroyChronicle(ClientId const& c, ChronicleName const& n)
{
    return core_->Invoke(VisorControlAction::DestroyChronicle, c, n)->status;
}
int VisorClientPortal::DestroyStory(ClientId const& c, std::string const& n, std::string const& s)
{
    return core_->Invoke(VisorControlAction::DestroyStory, c, n, s)->status;
}
AcquireStoryResponseMsg VisorClientPortal::AcquireStory(ClientId const& c, std::string const& n, std::string const& s)
{
    return core_->Invoke(VisorControlAction::Acquire, c, n, s)->acquisition;
}
AcquireStoryResponseMsg
VisorClientPortal::AcquireExistingStory(ClientId const& c, std::string const& n, std::string const& s)
{
    return core_->Invoke(VisorControlAction::AcquireExisting, c, n, s)->acquisition;
}
int VisorClientPortal::ReleaseStory(ClientId const& c, std::string const& n, std::string const& s)
{
    return core_->Invoke(VisorControlAction::Release, c, n, s)->status;
}
RenewAcquisitionsResponseMsg VisorClientPortal::RenewAcquisitions(ClientId const& c, std::vector<StoryId> const& s)
{
    return core_->Renew(c, s);
}
int VisorClientPortal::ShowChronicles(ClientId const& c, std::vector<std::string>& n)
{
    auto r = core_->Invoke(VisorControlAction::ShowChronicles, c);
    if(r->status == CL_SUCCESS)
        n = std::move(r->names);
    return r->status;
}
int VisorClientPortal::ShowStories(ClientId const& c, std::string const& n, std::vector<std::string>& s)
{
    auto r = core_->Invoke(VisorControlAction::ShowStories, c, n);
    if(r->status == CL_SUCCESS)
        s = std::move(r->names);
    return r->status;
}
} // namespace chronolog
