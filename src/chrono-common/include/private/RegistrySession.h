#ifndef CHRONOLOG_REGISTRY_SESSION_H
#define CHRONOLOG_REGISTRY_SESSION_H
#include <private/RpcBulkOwner.h>
#include <private/RpcCallState.h>
#include <chrono_monitor.h>
#include <private/OfiSavedReplies.h>
#include <algorithm>
#include <array>
#include <csignal>
#include <optional>
#include <thread>
namespace chronolog::rpc
{
// Registry calls use the sending MID and run on the admin owner's runtime.
// Each admitted call retains the session, callable and copied arguments.
class RegistrySession: public std::enable_shared_from_this<RegistrySession>
{
    friend struct RegistrySessionTestAccess; // Private test observation, no runtime hook or state.
public:
    enum Action
    {
        Register,
        Stats,
        Unregister
    };
    struct Completion
    {
        std::atomic<bool> done{false};
        bool known = false, dispatched = false;
        int status = CL_ERR_OUTCOME_UNCONFIRMED;
    };
    // A settled call: answered when the visor replied with status; otherwise
    // status is the local outcome of a call that got no reply.
    struct Reply
    {
        int status;
        bool answered;
    };
    RegistrySession(std::shared_ptr<RpcBulkOwner> const& owner,
                    std::shared_ptr<thallium::engine> engine,
                    std::string kind,
                    std::string address,
                    uint16_t provider)
        : owner_(owner)
        , engine_(std::move(engine))
        , address_(std::move(address))
        , provider_(provider)
    {
        names_ = {"register_" + kind,
                  kind == "keeper" ? "handle_stats_msg" : "handle_" + kind + "_stats_msg",
                  "unregister_" + kind};
    }
    static std::shared_ptr<RegistrySession> Create(std::shared_ptr<RpcBulkOwner> const& owner,
                                                   std::string kind,
                                                   std::string address,
                                                   uint16_t provider,
                                                   RpcDeadline const& deadline,
                                                   std::shared_ptr<thallium::engine> const& sendingEngine = {})
    {
        auto runtime = owner ? owner->runtime.lock() : nullptr;
        if(!runtime || !owner->engine || owner->registrySession)
            return {};
        auto reservation = runtime->reserve(deadline);
        if(!reservation)
            return {};
        auto session = std::make_shared<RegistrySession>(owner,
                                                         sendingEngine ? sendingEngine : owner->engine,
                                                         std::move(kind),
                                                         std::move(address),
                                                         provider);
        owner->registrySession = session; // Root precedes the first native definition.
        class Initialize final: public OwnedRpcWork<int>
        {
            std::shared_ptr<RegistrySession> session_;
            std::shared_ptr<RpcBulkOwner> owner_;

        public:
            Initialize(std::shared_ptr<RegistrySession> session, std::shared_ptr<RpcBulkOwner> owner)
                : session_(std::move(session))
                , owner_(std::move(owner))
            {}
            RpcResult<int> run(OperationContext& operation) override
            {
                if(operation.deadline().expired())
                    return {CL_ERR_DEADLINE_EXCEEDED, false, CL_ERR_DEADLINE_EXCEEDED};
                session_->initialize();
                return {CL_SUCCESS, false, CL_SUCCESS};
            }
        };
        auto result = runtime->invoke<int>(std::move(reservation), std::make_shared<Initialize>(session, owner));
        return result.reply && *result.reply == CL_SUCCESS ? session : nullptr;
    }
    // Called once on an admitted native startup worker, before use/exposure.
    void initialize()
    {
        if(attempted_)
            throw std::logic_error("Registry procedures cannot be initialized twice");
        attempted_ = true;
        for(std::size_t i = 0; i < calls_.size(); ++i) calls_[i] = engine_->define(names_[i]);
        registrations_ = std::make_unique<RpcProviderRegistration>(*engine_);
        savedReplyLimit_ = ofiTcpSavedReplyLimit();
        initialized_.store(true, std::memory_order_release);
    }
    // The startup registration and the unregister keep an untimed forward, and
    // a call in flight stays the one call of its action (see start()). A
    // registration that ended without an answer also stays. An unregister that
    // did is sent again by the next call: the caller waits for its answer before
    // it ends, and the visor that lost it may have been replaced by one that
    // answers. Repeating it is safe, since a visor that no longer has the process
    // answers CL_SUCCESS.
    //
    // What remains: the visor finds a keeper by its recording group, address and
    // port, and a grapher or player by its recording group only. If the first
    // message is still on its way although its forward ended, and arrives after
    // this process has ended and a new one registered in its place, the visor
    // removes the new one. Its next stats message, sent every 10 s, is
    // answered with CL_ERR_NOT_REGISTERED and it registers again.
    template <class Message>
    int send(Action action,
             Message const& message,
             RpcDeadline const& supplied,
             bool wait = true,
             volatile sig_atomic_t const* interrupt = nullptr)
    {
        return admit(action, message, supplied, wait, interrupt, false);
    }
    // Starts a call of this action without waiting for it, for the stats
    // messages and for registering again with a visor that may have restarted.
    // A settled earlier call of the action is dropped whatever its outcome (a
    // registration confirmed by a visor that has since restarted no longer
    // counts); a call still in flight is kept and no second one starts.
    // The forward is timed at attempt_ms, so a call to a visor that was killed
    // settles as not answered and the next start() sends a new one.
    // Returns CL_SUCCESS once the call is admitted; take() gives its outcome.
    template <class Message>
    int start(Action action, Message const& message, RpcDeadline const& supplied)
    {
        {
            std::unique_lock<std::timed_mutex> lock(mutex_, std::defer_lock);
            if(!lock.try_lock())
                return CL_ERR_DEADLINE_EXCEEDED;
            auto& current = pending_[action];
            if(current && current->done.load(std::memory_order_acquire))
                current.reset();
        }
        return admit(action, message, supplied, false, nullptr, true);
    }
    // The outcome of the action's call once it has settled, which removes it,
    // so the next start() sends a new call. Nothing while the call is in
    // flight or when none was started.
    std::optional<Reply> take(Action action)
    {
        std::unique_lock<std::timed_mutex> lock(mutex_, std::defer_lock);
        if(!lock.try_lock())
            return std::nullopt;
        auto& current = pending_[action];
        if(!current || !current->done.load(std::memory_order_acquire))
            return std::nullopt;
        Reply reply{current->status, current->dispatched && current->known};
        current.reset();
        return reply;
    }

private:
    void noteTimeout()
    {
        if(address_.rfind("ofi+tcp://", 0) != 0)
            return;
        auto const count = ++timedOutCalls_;
        if(ofiSavedReplyWarningDue(count, savedReplyLimit_))
            LOG_WARNING("[RegistrySession] {} timed-out registry RPCs to {} since startup (saved-reply limit {}). "
                        "If registry calls stop working, restart this service.",
                        count,
                        address_,
                        savedReplyLimit_);
    }
    template <class Message>
    int admit(Action action,
              Message const& message,
              RpcDeadline const& supplied,
              bool wait,
              volatile sig_atomic_t const* interrupt,
              bool timed)
    {
        auto entered = RpcDeadline::Clock::now();
        auto owner = owner_.lock();
        if(!owner || !initialized_.load(std::memory_order_acquire))
            return CL_ERR_SHUTDOWN_INCOMPLETE;
        auto limit = RpcDeadline::fromStart(entered, std::chrono::milliseconds(owner->policy.attempt_ms));
        auto deadline = supplied.expiresAt() < limit.expiresAt() ? supplied : limit;
        auto runtime = owner->runtime.lock();
        if(!runtime)
            return CL_ERR_SHUTDOWN_INCOMPLETE;
        std::shared_ptr<Completion> completion;
        {
            std::unique_lock<std::timed_mutex> lock(mutex_, std::defer_lock);
            if((wait ? !lock.try_lock_until(deadline.expiresAt()) : !lock.try_lock()) || deadline.expired())
                return CL_ERR_DEADLINE_EXCEEDED;
            auto& current = pending_[action];
            if(current && current->done.load(std::memory_order_acquire) &&
               (current->known ? action == Stats || current->status != CL_SUCCESS : action == Unregister))
                current.reset();
            if(!current)
            {
                auto reservation = runtime->reserve(deadline);
                if(!reservation)
                    return reservation.status();
                auto prepared = std::make_shared<Completion>();
                auto work =
                        std::make_shared<Call<Message>>(shared_from_this(), owner, action, message, prepared, timed);
                runtime->submit<int>(std::move(reservation), std::move(work)).releaseToRuntime();
                current = std::move(prepared);
            }
            completion = current;
        }
        if(!wait)
            return CL_SUCCESS; // Admission only; local send is no remote ACK.
        while(!completion->done.load(std::memory_order_acquire) && !deadline.expired() && (!interrupt || !*interrupt))
            std::this_thread::sleep_for(
                    std::min(deadline.remaining(),
                             std::chrono::duration_cast<RpcDeadline::Clock::duration>(std::chrono::milliseconds(1))));
        if(!completion->done.load(std::memory_order_acquire))
            return CL_ERR_DEADLINE_EXCEEDED;
        return completion->status;
    }
    template <class Message>
    class Call final: public OwnedRpcWork<int>
    {
        std::shared_ptr<RegistrySession> session_;
        std::shared_ptr<RpcBulkOwner> owner_;
        Action action_;
        Message message_;
        std::shared_ptr<Completion> completion_;
        RpcCallState native_;
        bool timed_;
        bool entered_ = false;

    public:
        Call(std::shared_ptr<RegistrySession> session,
             std::shared_ptr<RpcBulkOwner> owner,
             Action action,
             Message const& message,
             std::shared_ptr<Completion> completion,
             bool timed)
            : session_(std::move(session))
            , owner_(std::move(owner))
            , action_(action)
            , message_(message)
            , completion_(std::move(completion))
            , timed_(timed)
        {}
        ~Call() override
        {
            if(!entered_)
            {
                completion_->status = CL_ERR_DEADLINE_EXCEEDED;
                completion_->known = true;
                completion_->done.store(true, std::memory_order_release);
            }
        }
        RpcResult<int> run(OperationContext& operation) override
        {
            entered_ = true;
            bool dispatched = false;
            int status = session_->registrations_->provision(session_->names_[action_].c_str(),
                                                             session_->provider_,
                                                             operation.deadline());
            if(status == CL_SUCCESS)
            {
                try
                {
                    native_.bind(*session_->engine_,
                                 session_->calls_[action_],
                                 session_->address_,
                                 session_->provider_);
                    auto attempt =
                            operation.deadline().cappedAttempt(std::chrono::milliseconds(owner_->policy.attempt_ms));
                    if((timed_ && !attempt) || !operation.tryBeginDispatch())
                        status = CL_ERR_DEADLINE_EXCEEDED;
                    else
                    {
                        dispatched = true;
                        SettledOnExit settled{operation};
                        // A timed forward returns, or throws, only after
                        // Mercury is done with it.
                        if(timed_)
                            status = native_.callable().timed(*attempt, message_);
                        else
                            status = native_.callable()(message_);
                        native_.clearKnown();
                        completion_->known = true;
                    }
                }
                catch(thallium::timeout const&)
                {
                    session_->noteTimeout();
                    status = CL_ERR_OUTCOME_UNCONFIRMED;
                }
                catch(...)
                {
                    status = dispatched ? CL_ERR_OUTCOME_UNCONFIRMED : CL_ERR_UNKNOWN;
                }
            }
            if(!dispatched)
                completion_->known = true;
            completion_->status = status;
            completion_->dispatched = dispatched;
            completion_->done.store(true, std::memory_order_release);
            return {status, dispatched, completion_->known ? std::optional<int>(status) : std::nullopt};
        }
    };
    std::weak_ptr<RpcBulkOwner> owner_;
    std::shared_ptr<thallium::engine> engine_;
    std::string address_;
    uint16_t provider_;
    std::array<std::string, 3> names_;
    std::array<thallium::remote_procedure, 3> calls_;
    std::unique_ptr<RpcProviderRegistration> registrations_;
    unsigned savedReplyLimit_ = 64;
    std::atomic<uint64_t> timedOutCalls_{0};
    std::array<std::shared_ptr<Completion>, 3> pending_;
    std::timed_mutex mutex_;
    bool attempted_ = false;
    std::atomic<bool> initialized_{false};
};
} // namespace chronolog::rpc
#endif
