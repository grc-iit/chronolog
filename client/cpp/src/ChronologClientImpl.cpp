#include "ChronologClientImpl.h"
#include "ClientQueryService.h"
#include "ReplayInfoOutput.h"
#include "StorytellerClient.h"
#include "TaskClaimWire.h"
#include "rpcVisorClient.h"
#include <sys/random.h>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>
namespace chronolog
{
std::mutex ChronologClientImpl::factoryMutex_;
std::weak_ptr<ClientRpcContext> ChronologClientImpl::instance_;
ChronologClientImpl::ChronologClientImpl(std::shared_ptr<ClientRpcContext> context,
                                         std::shared_ptr<rpc::RpcRuntime> runtime,
                                         bool admitted)
    : context_(std::move(context))
    , runtime_(std::move(runtime))
    , facadeAdmitted_(admitted)
{}
std::shared_ptr<ChronologClientImpl> ChronologClientImpl::GetClientImplInstance(ClientPortalServiceConf const& portal,
                                                                                ClientMode const& mode,
                                                                                ClientQueryServiceConf const& query,
                                                                                ChronologTimer::RawSource source)
{
    std::lock_guard<std::mutex> lock(factoryMutex_);
    auto context = instance_.lock();
    if(context && !context->cleanupComplete.load(std::memory_order_acquire))
    {
        if(source)
            throw std::invalid_argument("Cannot replace the clock source of an existing client context");
        // Lock the runtime BEFORE retaining a facade. The last old facade can
        // otherwise drop that runtime between the count CAS and weak lock.
        auto runtime = context->runtime.lock();
        bool admitted = runtime && context->retainFacade();
        if(!admitted)
            runtime.reset();
        try
        {
            auto* facade = new ChronologClientImpl(context, runtime, admitted);
            admitted = false; // shared_ptr construction deletes facade if allocation fails
            return std::shared_ptr<ChronologClientImpl>(facade);
        }
        catch(...)
        {
            if(admitted)
                context->releaseFacade();
            throw;
        }
    }
    context = std::make_shared<ClientRpcContext>(portal, mode == READER_MODE, query, std::move(source));
    auto runtime = std::make_shared<rpc::RpcRuntime>();
    context->runtime = runtime;
    runtime->retainOwner(context, [context] { context->cleanup(); });
    context->retainFacade();
    instance_ = context;
    ChronologClientImpl* facade;
    try
    {
        facade = new ChronologClientImpl(context, runtime, true);
    }
    catch(...)
    {
        context->releaseFacade();
        throw;
    }
    return std::shared_ptr<ChronologClientImpl>(facade);
}
ChronologClientImpl::~ChronologClientImpl()
{
    if(facadeAdmitted_)
        context_->releaseFacade();
    // Context native fields are rooted by runtime state; this drops only a
    // facade/runtime handle. Worker cleanup owns actual native finalization.
}
int ChronologClientImpl::SetRpcTimeoutPolicy(RpcTimeoutPolicy const& policy)
{
    if(validateRpcTimeoutPolicy(policy) != CL_SUCCESS)
        return CL_ERR_INVALID_ARG;
    return runtime_ && !context_->closing() ? context_->policy->setPolicy(policy) : CL_ERR_RPC_CAPACITY;
}
MetadataOperationState::Kind ChronologClientImpl::mutationKind(Action action)
{
    using Kind = MetadataOperationState::Kind;
    switch(action)
    {
        case Action::AcquireStory:
        case Action::AcquireExistingStory:
            return Kind::Acquire;
        case Action::ReleaseStory:
            return Kind::Release;
        case Action::Disconnect:
            return Kind::Disconnect;
        default:
            return Kind::Other;
    }
}
class ChronologClientImpl::Work final: public rpc::OwnedRpcWork<Reply>
{
public:
    Work(std::shared_ptr<ClientRpcContext> owner,
         RpcPolicyContext::Snapshot snapshot,
         Action action,
         std::string chronicle,
         std::string story)
        : owner_(std::move(owner))
        , snapshot_(std::move(snapshot))
        , action_(action)
        , chronicle_(std::move(chronicle))
        , story_(std::move(story))
    {}
    rpc::RpcResult<Reply> run(rpc::OperationContext& operation) override
    {
        if(action_ == Action::Connect)
        {
            int status = owner_->initialize(operation.deadline());
            if(status != CL_SUCCESS)
                return {status, false, std::nullopt};
        }
        std::unique_lock<std::timed_mutex> lock(owner_->metadataMutex, std::defer_lock);
        if(!lock.try_lock_until(operation.deadline().expiresAt()))
            return {CL_ERR_DEADLINE_EXCEEDED, false, std::nullopt};
        bool readOnly = action_ == Action::ShowChronicles || action_ == Action::ShowStories;
        std::optional<MetadataOperationState::Ticket> ticket;
        if(!readOnly)
        {
            ticket = owner_->mutations.begin(chronicle_, story_, mutationKind(action_));
            if(!ticket)
                return local(CL_ERR_OUTCOME_UNCONFIRMED);
        }
        // A retry settles an earlier unknown outcome only through the Visor's
        // reply; a local answer leaves it unknown.
        bool retry = ticket && ticket->retry;
        auto reject = [&](int status, StoryHandle* handle = nullptr)
        {
            if(ticket && retry)
                owner_->mutations.keepEarlier(*ticket);
            else if(ticket)
                owner_->mutations.finish(*ticket, true);
            return local(retry ? CL_ERR_OUTCOME_UNCONFIRMED : status, handle);
        };
        if(action_ == Action::Connect && owner_->connected)
            return reject(CL_SUCCESS);
        if(action_ == Action::Disconnect && !owner_->connected)
            return reject(CL_SUCCESS);
        if(action_ != Action::Connect && !owner_->connected)
            return reject(CL_ERR_NO_CONNECTION);
        // A story the Visor said this client no longer holds (a renewal
        // answer) is acquired from the Visor again, and released locally: the
        // Visor has nothing to release.
        bool notHeld =
                (acquires(action_) || action_ == Action::ReleaseStory) && !retry && owner_->storyteller &&
                owner_->storyteller->removeNotHeldStoryHandle(chronicle_, story_, action_ == Action::ReleaseStory);
        if(notHeld && owner_->reader)
            owner_->reader->removeStoryReader(chronicle_, story_);
        if(notHeld && action_ == Action::ReleaseStory)
            return reject(CL_SUCCESS);
        // A retried acquire follows one with an unknown outcome, which left no
        // handle; a retried release may follow an acquire whose outcome is
        // unknown, so it asks the Visor whether this client holds the story.
        if(acquires(action_) && owner_->storyteller && !retry)
            if(auto handle = owner_->storyteller->findStoryHandle(chronicle_, story_))
                return reject(CL_SUCCESS, handle);
        if(action_ == Action::ReleaseStory && !retry &&
           (!owner_->storyteller || !owner_->storyteller->findStoryHandle(chronicle_, story_)))
            return reject(CL_ERR_NOT_ACQUIRED);
        lock.unlock();
        if(ticket)
            owner_->observeMetadataSend();
        auto result = execute(operation);
        // This is worker-only state publication. The public result is private
        // staging; no returned caller frame/output is ever retained here.
        lock.lock();
        if(ticket && !owner_->mutations.matches(*ticket))
            return local(CL_ERR_OUTCOME_UNCONFIRMED);
        if(result.reply)
        {
            auto& reply = *result.reply;
            bool uncertain = reply.status == CL_ERR_OUTCOME_UNCONFIRMED || reply.status == CL_ERR_DEADLINE_EXCEEDED ||
                             reply.status == CL_ERR_RPC_CAPACITY;
            if(!readOnly && uncertain)
                reply.status = CL_ERR_OUTCOME_UNCONFIRMED;
            // A retried release that the Visor answers "not acquired" means this
            // client no longer holds the story: the earlier release took effect,
            // or the earlier acquire never did.
            if(retry && action_ == Action::ReleaseStory && reply.status == CL_ERR_NOT_ACQUIRED)
                reply.status = CL_SUCCESS;
            if(reply.status == CL_SUCCESS)
            {
                if(action_ == Action::Connect)
                {
                    owner_->clientId.store(reply.id, std::memory_order_release);
                    if(!owner_->storyteller)
                        owner_->storyteller = std::make_unique<StorytellerClient>(owner_->timer,
                                                                                  *owner_->engine,
                                                                                  reply.id,
                                                                                  owner_->policy,
                                                                                  0,
                                                                                  owner_,
                                                                                  owner_->procedures);
                    owner_->connected = true;
                    owner_->publishTaskClaimPolicy(snapshot_.policy());
                    // Renewing from Connect on keeps the client record alive
                    // while the client holds nothing.
                    owner_->startRenewal(reply.id, reply.leaseSecs, snapshot_.policy());
                }
                else if(acquires(action_))
                {
                    auto const& acquisition = *reply.acquisition;
                    reply.handle = owner_->storyteller->initializeStoryHandle(chronicle_,
                                                                              story_,
                                                                              acquisition.getStoryId(),
                                                                              acquisition.getKeepers(),
                                                                              acquisition.getPlayer());
                    if(!reply.handle)
                    {
                        reply.status = CL_ERR_OUTCOME_UNCONFIRMED;
                        uncertain = true;
                    }
                    else
                        owner_->observeLease(acquisition.getLeaseSecs());
                    if(reply.handle && owner_->reader && acquisition.getPlayer().is_valid())
                        owner_->reader->addStoryReader(chronicle_,
                                                       story_,
                                                       acquisition.getStoryId(),
                                                       acquisition.getPlayer());
                    reply.acquisition.reset();
                }
                else if(action_ == Action::ReleaseStory)
                {
                    owner_->storyteller->removeAcquiredStoryHandle(chronicle_, story_);
                    if(owner_->reader)
                        owner_->reader->removeStoryReader(chronicle_, story_);
                }
                else if(action_ == Action::Disconnect)
                {
                    owner_->connected = false;
                    owner_->stopRenewal();
                    owner_->clientId.store(0, std::memory_order_release);
                    owner_->storyteller->clearAcquiredStoryHandles();
                    owner_->mutations.settleAcquisitions();
                }
            }
            if(ticket)
                owner_->mutations.finish(*ticket, !uncertain);
        }
        else if(ticket)
        {
            // No reply. A call that was not sent changed nothing; a retry that
            // was not sent leaves the earlier outcome unknown, as its local
            // answers do.
            if(retry && !result.may_have_dispatched)
            {
                owner_->mutations.keepEarlier(*ticket);
                result.status = CL_ERR_OUTCOME_UNCONFIRMED;
            }
            else
                owner_->mutations.finish(*ticket, !result.may_have_dispatched);
        }
        if(readOnly && !result.reply && result.may_have_dispatched)
            result.status = CL_ERR_DEADLINE_EXCEEDED;
        return result;
    }

private:
    rpc::RpcResult<Reply> local(int status, StoryHandle* handle = nullptr)
    {
        return {CL_SUCCESS, false, Reply{status, handle, {}}};
    }
    rpc::RpcResult<Reply> execute(rpc::OperationContext& operation)
    {
        auto& visor = *owner_->visor;
        auto attempt = snapshot_.policy().attempt_ms;
        auto id = owner_->clientId.load(std::memory_order_acquire);
        if(action_ == Action::Connect)
        {
            auto result = visor.call<ConnectResponseMsg>(ClientRpcProcedures::Connect,
                                                         operation,
                                                         attempt,
                                                         native_,
                                                         owner_->euid,
                                                         owner_->identity.pack(),
                                                         CLIENT_PROTOCOL_VERSION);
            if(!result.reply)
                return {result.status, result.may_have_dispatched, std::nullopt};
            Reply reply{result.reply->getErrorCode(), nullptr, {}, result.reply->getClientId()};
            reply.leaseSecs = result.reply->getLeaseSecs();
            return {CL_SUCCESS, true, std::move(reply)};
        }
        if(acquires(action_))
        {
            auto result = visor.call<AcquireStoryResponseMsg>(action_ == Action::AcquireStory
                                                                      ? ClientRpcProcedures::AcquireStory
                                                                      : ClientRpcProcedures::AcquireExistingStory,
                                                              operation,
                                                              attempt,
                                                              native_,
                                                              id,
                                                              chronicle_,
                                                              story_);
            if(!result.reply)
                return {result.status, result.may_have_dispatched, std::nullopt};
            auto status = result.reply->getErrorCode();
            if(status == CL_ERR_ACQUIRED || (status == CL_SUCCESS && result.reply->getKeepers().empty()))
                status = CL_ERR_OUTCOME_UNCONFIRMED;
            Reply reply{status, nullptr, {}};
            if(status == CL_SUCCESS)
                reply.acquisition = std::make_shared<AcquireStoryResponseMsg>(*result.reply);
            return {CL_SUCCESS, true, std::move(reply)};
        }
        if(action_ == Action::ShowChronicles || action_ == Action::ShowStories)
        {
            using Names = std::pair<int, std::vector<std::string>>;
            auto result =
                    action_ == Action::ShowChronicles
                            ? visor.call<Names>(ClientRpcProcedures::ShowChronicles, operation, attempt, native_, id)
                            : visor.call<Names>(ClientRpcProcedures::ShowStories,
                                                operation,
                                                attempt,
                                                native_,
                                                id,
                                                chronicle_);
            if(!result.reply)
                return {result.status, result.may_have_dispatched, std::nullopt};
            return {CL_SUCCESS, true, Reply{result.reply->first, nullptr, std::move(result.reply->second)}};
        }
        rpc::RpcResult<int> result{CL_ERR_UNKNOWN, false, std::nullopt};
        switch(action_)
        {
            case Action::Disconnect:
                result = visor.call<int>(ClientRpcProcedures::Disconnect, operation, attempt, native_, id);
                break;
            case Action::CreateChronicle:
                result = visor.call<int>(ClientRpcProcedures::CreateChronicle,
                                         operation,
                                         attempt,
                                         native_,
                                         id,
                                         chronicle_);
                break;
            case Action::DestroyChronicle:
                result = visor.call<int>(ClientRpcProcedures::DestroyChronicle,
                                         operation,
                                         attempt,
                                         native_,
                                         id,
                                         chronicle_);
                break;
            case Action::ReleaseStory:
                result = visor.call<int>(ClientRpcProcedures::ReleaseStory,
                                         operation,
                                         attempt,
                                         native_,
                                         id,
                                         chronicle_,
                                         story_);
                break;
            case Action::DestroyStory:
                result = visor.call<int>(ClientRpcProcedures::DestroyStory,
                                         operation,
                                         attempt,
                                         native_,
                                         id,
                                         chronicle_,
                                         story_);
                break;
            default:
                break;
        }
        if(!result.reply)
            return {result.status, result.may_have_dispatched, std::nullopt};
        return {CL_SUCCESS, true, Reply{*result.reply, nullptr, {}}};
    }
    std::shared_ptr<ClientRpcContext> owner_;
    RpcPolicyContext::Snapshot snapshot_;
    Action action_;
    std::string chronicle_, story_;
    rpc::RpcCallState native_;
};
ChronologClientImpl::Reply ChronologClientImpl::invoke(Action action,
                                                       std::string const& chronicle,
                                                       std::string const& story,
                                                       Clock::time_point started)
{
    if(action == Action::Connect)
        context_->policy->freeze();
    if(!runtime_ || context_->closing())
        return {CL_ERR_RPC_CAPACITY, nullptr, {}};
    auto snapshot = context_->policy->tryAcquire();
    if(!snapshot)
        return {CL_ERR_RPC_CAPACITY, nullptr, {}};
    auto deadline = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(snapshot->policy().control_ms));
    if(action != Action::ShowChronicles && action != Action::ShowStories)
    {
        // Preserve known uncertainty even while completed prior jobs still
        // occupy their retirement slots. Worker begin() rechecks after reserve.
        std::unique_lock<std::timed_mutex> lock(context_->metadataMutex, std::defer_lock);
        if(!lock.try_lock_until(deadline.expiresAt()))
            return {CL_ERR_DEADLINE_EXCEEDED, nullptr, {}};
        if(context_->mutations.conflicts(chronicle, story, mutationKind(action)))
            return {CL_ERR_OUTCOME_UNCONFIRMED, nullptr, {}};
    }
    auto reservation = runtime_->reserve(deadline);
    if(!reservation)
        return {reservation.status(), nullptr, {}};
    auto result =
            runtime_->invoke<Reply>(std::move(reservation),
                                    std::make_shared<Work>(context_, std::move(*snapshot), action, chronicle, story));
    if(result.reply)
        return std::move(*result.reply);
    bool readOnly = action == Action::ShowChronicles || action == Action::ShowStories;
    return {readOnly && result.may_have_dispatched ? CL_ERR_DEADLINE_EXCEEDED : result.status, nullptr, {}};
}
int ChronologClientImpl::Connect(Clock::time_point start) { return invoke(Action::Connect, "", "", start).status; }
int ChronologClientImpl::Disconnect(Clock::time_point start)
{
    return invoke(Action::Disconnect, "", "", start).status;
}
int ChronologClientImpl::CreateChronicle(std::string const& c, Clock::time_point start)
{
    return c.empty() ? CL_ERR_INVALID_ARG : invoke(Action::CreateChronicle, c, "", start).status;
}
int ChronologClientImpl::DestroyChronicle(std::string const& c, Clock::time_point start)
{
    return c.empty() ? CL_ERR_INVALID_ARG : invoke(Action::DestroyChronicle, c, "", start).status;
}
std::pair<int, StoryHandle*>
ChronologClientImpl::AcquireStory(std::string const& c, std::string const& s, Clock::time_point start)
{
    if(c.empty() || s.empty())
        return {CL_ERR_INVALID_ARG, nullptr};
    auto result = invoke(Action::AcquireStory, c, s, start);
    return {result.status, result.handle};
}
std::pair<int, StoryHandle*>
ChronologClientImpl::AcquireExistingStory(std::string const& c, std::string const& s, Clock::time_point start)
{
    if(c.empty() || s.empty())
        return {CL_ERR_INVALID_ARG, nullptr};
    auto result = invoke(Action::AcquireExistingStory, c, s, start);
    return {result.status, result.handle};
}
int ChronologClientImpl::ReleaseStory(std::string const& c, std::string const& s, Clock::time_point start)
{
    return c.empty() || s.empty() ? CL_ERR_INVALID_ARG : invoke(Action::ReleaseStory, c, s, start).status;
}
int ChronologClientImpl::DestroyStory(std::string const& c, std::string const& s, Clock::time_point start)
{
    return c.empty() || s.empty() ? CL_ERR_INVALID_ARG : invoke(Action::DestroyStory, c, s, start).status;
}
std::pair<int, std::vector<std::string>> ChronologClientImpl::ShowChronicles(Clock::time_point start)
{
    auto result = invoke(Action::ShowChronicles, "", "", start);
    return {result.status, std::move(result.names)};
}
std::pair<int, std::vector<std::string>> ChronologClientImpl::ShowStories(std::string const& c, Clock::time_point start)
{
    if(c.empty())
        return {CL_ERR_INVALID_ARG, {}};
    auto result = invoke(Action::ShowStories, c, "", start);
    return {result.status, std::move(result.names)};
}

namespace
{
template <typename Reply, typename... Args>
class TaskClaimWork final: public rpc::OwnedRpcWork<Reply>
{
public:
    TaskClaimWork(ClientRpcContext::NativeLease lease,
                  RpcVisorClient& visor,
                  ClientRpcProcedures::Name method,
                  uint64_t attemptMs,
                  ClientId client,
                  Args const&... args)
        : lease_(std::move(lease))
        , visor_(visor)
        , method_(method)
        , attemptMs_(attemptMs)
        , client_(client)
        , args_(args...)
    {}

    rpc::RpcResult<Reply> run(rpc::OperationContext& operation) override
    {
        return std::apply([&](auto const&... args)
                          { return visor_.call<Reply>(method_, operation, attemptMs_, native_, client_, args...); },
                          args_);
    }

private:
    ClientRpcContext::NativeLease lease_;
    RpcVisorClient& visor_;
    ClientRpcProcedures::Name method_;
    uint64_t attemptMs_;
    ClientId client_;
    std::tuple<Args...> args_;
    rpc::RpcCallState native_;
};

template <typename Reply>
Reply taskClaimError(int status)
{
    Reply reply;
    reply.status = status;
    return reply;
}

TaskClaimReply checkedTaskClaimReply(TaskClaimReply reply,
                                     std::string const& chronicle,
                                     std::string const& task,
                                     TaskClaimState state,
                                     std::optional<uint64_t> number = std::nullopt,
                                     std::string_view requestId = {})
{
    // An empty or short wire answer can decode as zeros, including a success
    // status. Require the answer to identify the task claim we asked to change.
    auto const& claim = reply.claim;
    if(reply.status > CL_SUCCESS ||
       (reply.status == CL_SUCCESS &&
        (!claim || claim->number == 0 || claim->chronicle != chronicle || claim->task != task ||
         claim->state != state || (number && claim->number != *number) ||
         (!requestId.empty() && claim->request_id != requestId))))
        return taskClaimError<TaskClaimReply>(CL_ERR_OUTCOME_UNCONFIRMED);
    return reply;
}

// A success says that the caller holds the task now. The visor read its clock
// after this call began, so once the call has taken as long as the claim had
// left, the claim may be over and another holder may have the task.
TaskClaimReply unconfirmedIfOver(TaskClaimReply reply, ChronologClientImpl::Clock::time_point start)
{
    if(reply.status != CL_SUCCESS)
        return reply;
    auto const taken =
            std::chrono::duration_cast<std::chrono::nanoseconds>(ChronologClientImpl::Clock::now() - start).count();
    if(static_cast<uint64_t>(taken) >= reply.left())
        return taskClaimError<TaskClaimReply>(CL_ERR_OUTCOME_UNCONFIRMED);
    return reply;
}

template <typename Reply, typename... Args>
Reply invokeTaskClaim(ClientRpcContext& context,
                      ClientRpcProcedures::Name method,
                      ChronologClientImpl::Clock::time_point start,
                      Args const&... args)
{
    auto const* policy = context.taskClaimPolicy();
    auto lease = context.acquireNative();
    if(!policy || !lease)
        return taskClaimError<Reply>(CL_ERR_NO_CONNECTION);
    auto deadline = rpc::RpcDeadline::fromStart(start, std::chrono::milliseconds(policy->control_ms));
    ClientId client;
    {
        std::unique_lock<std::timed_mutex> lock(context.metadataMutex, std::defer_lock);
        if(!lock.try_lock_until(deadline.expiresAt()))
            return taskClaimError<Reply>(CL_ERR_DEADLINE_EXCEEDED);
        if(!context.connected)
            return taskClaimError<Reply>(CL_ERR_NO_CONNECTION);
        client = context.clientId.load(std::memory_order_relaxed);
    }
    auto [status, runtime] = context.taskClaimRuntime(deadline);
    if(!runtime)
        return taskClaimError<Reply>(status);
    auto reservation = runtime->reserve(deadline);
    if(!reservation)
        return taskClaimError<Reply>(reservation.status());
    std::shared_ptr<TaskClaimWork<Reply, Args...>> work;
    try
    {
        work = std::make_shared<TaskClaimWork<Reply, Args...>>(std::move(*lease),
                                                               *context.visor,
                                                               method,
                                                               policy->attempt_ms,
                                                               client,
                                                               args...);
    }
    catch(std::bad_alloc const&)
    {
        return taskClaimError<Reply>(CL_ERR_RPC_CAPACITY);
    }
    auto result = runtime->invoke<Reply>(std::move(reservation), std::move(work));
    if(result.reply)
        return std::move(*result.reply);
    if(result.may_have_dispatched)
        return taskClaimError<Reply>(method == ClientRpcProcedures::ListTaskClaims ? CL_ERR_DEADLINE_EXCEEDED
                                                                                   : CL_ERR_OUTCOME_UNCONFIRMED);
    return taskClaimError<Reply>(result.status);
}

bool generateTaskClaimId(std::string& id)
{
    unsigned char bytes[16];
    if(getrandom(bytes, sizeof(bytes), GRND_NONBLOCK) != sizeof(bytes))
        return false;
    constexpr char hex[] = "0123456789abcdef";
    id.resize(2 * sizeof(bytes));
    for(size_t i = 0; i < sizeof(bytes); ++i)
    {
        id[2 * i] = hex[bytes[i] >> 4];
        id[2 * i + 1] = hex[bytes[i] & 0xf];
    }
    return true;
}

bool validTaskClaimTarget(std::string const& chronicle,
                          std::string const& task,
                          std::optional<std::string> const& note = std::nullopt)
{
    using task_claim_detail::validText;
    return !chronicle.empty() && !task.empty() && validText(task, kMaxTaskNameBytes) &&
           (!note || validText(*note, kMaxTaskNoteBytes));
}
} // namespace

TaskClaimReply ChronologClientImpl::claimTask(std::shared_ptr<ClientRpcContext> context,
                                              TaskClaimRequest const& request,
                                              bool takeOver,
                                              Clock::time_point start)
{
    std::optional<TaskClaimRequest> generated;
    if(request.request_id.empty())
    {
        generated = request;
        if(!generateTaskClaimId(generated->request_id))
            return taskClaimError<TaskClaimReply>(CL_ERR_UNKNOWN);
    }
    auto const& outgoing = generated ? *generated : request;
    auto const method = takeOver ? ClientRpcProcedures::TakeOverTaskClaim : ClientRpcProcedures::ClaimTask;
    auto const status = checkTaskClaim(outgoing);
    if(status != CL_SUCCESS)
    {
        auto reply = taskClaimError<TaskClaimReply>(status);
        reply.request_id = outgoing.request_id;
        return reply;
    }
    auto reply = checkedTaskClaimReply(invokeTaskClaim<TaskClaimReply>(*context, method, start, outgoing),
                                       outgoing.chronicle,
                                       outgoing.task,
                                       TaskClaimState::Held,
                                       std::nullopt,
                                       outgoing.request_id);
    reply = unconfirmedIfOver(std::move(reply), start);
    reply.request_id = outgoing.request_id;
    return reply;
}

TaskClaimReply ChronologClientImpl::extendTaskClaim(std::shared_ptr<ClientRpcContext> context,
                                                    std::string const& chronicle,
                                                    std::string const& task,
                                                    uint64_t number,
                                                    uint64_t seconds,
                                                    std::optional<std::string> const& note,
                                                    Clock::time_point start)
{
    if(seconds == 0 || !validTaskClaimTarget(chronicle, task, note))
        return taskClaimError<TaskClaimReply>(CL_ERR_INVALID_ARG);
    auto reply = invokeTaskClaim<TaskClaimReply>(*context,
                                                 ClientRpcProcedures::ExtendTaskClaim,
                                                 start,
                                                 chronicle,
                                                 task,
                                                 number,
                                                 seconds,
                                                 TaskClaimWireNote{note});
    return unconfirmedIfOver(checkedTaskClaimReply(std::move(reply), chronicle, task, TaskClaimState::Held, number),
                             start);
}

TaskClaimReply ChronologClientImpl::finishTaskClaim(std::shared_ptr<ClientRpcContext> context,
                                                    std::string const& chronicle,
                                                    std::string const& task,
                                                    uint64_t number,
                                                    TaskClaimState outcome,
                                                    std::optional<EventId> const& result,
                                                    std::optional<std::string> const& note,
                                                    Clock::time_point start)
{
    if((outcome != TaskClaimState::Done && outcome != TaskClaimState::Failed) ||
       !validTaskClaimTarget(chronicle, task, note))
        return taskClaimError<TaskClaimReply>(CL_ERR_INVALID_ARG);
    auto reply = invokeTaskClaim<TaskClaimReply>(*context,
                                                 ClientRpcProcedures::FinishTaskClaim,
                                                 start,
                                                 chronicle,
                                                 task,
                                                 number,
                                                 outcome,
                                                 TaskClaimWireResult{result},
                                                 TaskClaimWireNote{note});
    return checkedTaskClaimReply(std::move(reply), chronicle, task, outcome, number);
}

TaskClaimReply ChronologClientImpl::releaseTaskClaim(std::shared_ptr<ClientRpcContext> context,
                                                     std::string const& chronicle,
                                                     std::string const& task,
                                                     uint64_t number,
                                                     Clock::time_point start)
{
    if(!validTaskClaimTarget(chronicle, task))
        return taskClaimError<TaskClaimReply>(CL_ERR_INVALID_ARG);
    auto reply = invokeTaskClaim<TaskClaimReply>(*context,
                                                 ClientRpcProcedures::ReleaseTaskClaim,
                                                 start,
                                                 chronicle,
                                                 task,
                                                 number);
    return checkedTaskClaimReply(std::move(reply), chronicle, task, TaskClaimState::Released, number);
}

TaskClaimList ChronologClientImpl::listTaskClaims(std::shared_ptr<ClientRpcContext> context,
                                                  TaskClaimQuery const& query,
                                                  Clock::time_point start)
{
    auto const status = checkTaskQuery(query);
    if(status != CL_SUCCESS)
        return taskClaimError<TaskClaimList>(status);
    auto reply = invokeTaskClaim<TaskClaimList>(*context, ClientRpcProcedures::ListTaskClaims, start, query);
    if(reply.status > CL_SUCCESS)
        return taskClaimError<TaskClaimList>(CL_ERR_DEADLINE_EXCEEDED);
    return reply;
}

template <typename Invoke>
int ChronologClientImpl::withReaderCall(Clock::time_point started,
                                        bool checkCallback,
                                        Client::EventCallback const* callback,
                                        Invoke&& invoke,
                                        Clock::time_point cap)
{
    auto lease = context_->acquireNative();
    if(!lease)
        return CL_ERR_RPC_CAPACITY;
    if(!context_->readerMode)
        return CL_ERR_NOT_READER_MODE;
    if(checkCallback && (callback == nullptr || !*callback))
        return CL_ERR_INVALID_ARG;
    auto snapshot = context_->policy->tryAcquire();
    if(!snapshot)
        return CL_ERR_RPC_CAPACITY;
    auto deadline = rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(snapshot->policy().replay_ms));
    if(cap < deadline.expiresAt())
    {
        if(cap <= started)
            return CL_ERR_QUERY_TIMED_OUT;
        auto budget = std::chrono::duration_cast<std::chrono::milliseconds>(cap - started);
        if(budget.count() == 0)
            return CL_ERR_QUERY_TIMED_OUT;
        deadline = rpc::RpcDeadline::fromStart(started, budget);
    }
    auto admission = context_->admitReader(deadline);
    if(admission.first != CL_SUCCESS)
        return admission.first;
    auto retained = std::make_shared<ReplayEntry>(std::move(*lease), std::move(*snapshot));
    return std::forward<Invoke>(invoke)(*admission.second, deadline, std::move(retained));
}
int ChronologClientImpl::replay_story_vector(ChronicleName const& c,
                                             StoryName const& s,
                                             uint64_t begin,
                                             uint64_t end,
                                             EventPredicate const& predicate,
                                             std::vector<Event>& events,
                                             ReplayInfo* info,
                                             Clock::time_point started,
                                             Clock::time_point cap)
{
    resetReplayInfo(info);
    if(predicate.validate() != CL_SUCCESS)
        return finishReplay(info, CL_ERR_INVALID_ARG);
    int const status = withReaderCall(
            started,
            false,
            nullptr,
            [&](ClientQueryService& service, rpc::RpcDeadline const& deadline, std::shared_ptr<ReplayEntry> entry)
            {
                if(info)
                    return service.replay_story(c, s, begin, end, predicate, events, *info, deadline, std::move(entry));
                return service.replay_story(c, s, begin, end, predicate, events, deadline, std::move(entry));
            },
            cap);
    return finishReplay(info, status);
}
int ChronologClientImpl::replay_story(ChronicleName const& c,
                                      StoryName const& s,
                                      uint64_t begin,
                                      uint64_t end,
                                      EventPredicate const& predicate,
                                      std::vector<Event>& events,
                                      Clock::time_point started)
{
    return replay_story_vector(c, s, begin, end, predicate, events, nullptr, started);
}
int ChronologClientImpl::replay_story(ChronicleName const& c,
                                      StoryName const& s,
                                      uint64_t begin,
                                      uint64_t end,
                                      EventPredicate const& predicate,
                                      std::vector<Event>& events,
                                      ReplayInfo& info,
                                      Clock::time_point started)
{
    return replay_story_vector(c, s, begin, end, predicate, events, &info, started);
}
int ChronologClientImpl::replay_story(ChronicleName const& c,
                                      StoryName const& s,
                                      uint64_t begin,
                                      uint64_t end,
                                      EventPredicate const& predicate,
                                      Client::EventCallback callback,
                                      Clock::time_point started)
{
    if(predicate.validate() != CL_SUCCESS)
        return CL_ERR_INVALID_ARG;
    return withReaderCall(
            started,
            true,
            &callback,
            [&](ClientQueryService& service, rpc::RpcDeadline const& deadline, std::shared_ptr<ReplayEntry> entry) {
                return service
                        .replay_story(c, s, begin, end, predicate, std::move(callback), deadline, std::move(entry));
            });
}
int ChronologClientImpl::tail_story(ChronicleName const& c,
                                    StoryName const& s,
                                    TailPosition const& after,
                                    std::size_t max_events,
                                    EventPredicate const& predicate,
                                    std::vector<Event>& events,
                                    TailInfo& info,
                                    Clock::time_point started)
{
    info.status = CL_ERR_UNKNOWN;
    info.next = after;
    info.frontier = 0;
    info.holding_back.clear();
    if(max_events == 0)
    {
        info.status = CL_ERR_INVALID_ARG;
        return CL_ERR_INVALID_ARG;
    }
    if(predicate.validate() != CL_SUCCESS)
    {
        info.status = CL_ERR_INVALID_ARG;
        return CL_ERR_INVALID_ARG;
    }
    uint32_t const wireMax = max_events > std::numeric_limits<uint32_t>::max() ? std::numeric_limits<uint32_t>::max()
                                                                               : static_cast<uint32_t>(max_events);
    int const status = withReaderCall(
            started,
            false,
            nullptr,
            [&](ClientQueryService& service, rpc::RpcDeadline const& deadline, std::shared_ptr<ReplayEntry> entry)
            { return service.tail_story(c, s, after, wireMax, predicate, events, info, deadline, std::move(entry)); });
    info.status = status;
    return status;
}
} // namespace chronolog
