#ifndef CHRONOLOG_PLAYBACK_RPC_OWNER_H
#define CHRONOLOG_PLAYBACK_RPC_OWNER_H
#include <RpcRuntime.h>
#include <NativeRuntime.h>
#include <thread>
#include <private/RpcProviderRegistration.h>
#include <private/RpcBulkLifetime.h>
#include <private/ServiceLifecycle.h>
#include <map>
#include <mutex>
#include <RpcPolicy.h>
#include <thallium.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <stdexcept>
namespace chronolog
{
// The actual player engine/provider owner. Main retains all referenced queues
// and stores behind its teardown gate; children retain this owner independently.
// Native incoming/bulk settlement is intentionally not claimed in B08.
class PlaybackRpcOwner: public std::enable_shared_from_this<PlaybackRpcOwner>
{
public:
    PlaybackRpcOwner(std::unique_ptr<thallium::engine> native,
                     RpcTimeoutPolicy policy,
                     rpc::ExposedSourceHold::Thresholds thresholds = {})
        : engine(std::move(native))
        , unsettledSources(thresholds)
        , policy(policy)
        , registrations_(std::make_unique<rpc::RpcProviderRegistration>(*engine))
    {}
    static std::shared_ptr<PlaybackRpcOwner> Prepare(std::shared_ptr<rpc::RpcRuntime> const& runtime,
                                                     RpcTimeoutPolicy const& policy,
                                                     std::unique_ptr<rpc::NativeMidRuntime> native,
                                                     rpc::ExposedSourceHold::Thresholds thresholds = {})
    {
        auto owner = std::shared_ptr<PlaybackRpcOwner>(new PlaybackRpcOwner(policy, thresholds));
        owner->native_ = std::move(native);
        owner->runtime = runtime;
        runtime->retainOwner(owner,
                             [owner]
                             {
                                 while(!owner->retirementReady.load(std::memory_order_acquire) ||
                                       !owner->entriesIdle() || owner->hotPermits.used() ||
                                       owner->queryPermits.used() || owner->responseSources.used())
                                     std::this_thread::sleep_for(std::chrono::milliseconds(1));
                                 auto mid = owner->engine ? owner->engine->get_margo_instance() : MARGO_INSTANCE_NULL;
                                 owner->native_->finalize();
                                 {
                                     std::lock_guard<std::mutex> lock(registryMutex());
                                     auto found = registry().find(mid);
                                     if(found != registry().end() && found->second.lock().get() == owner.get())
                                         registry().erase(found);
                                 }
                                 // Thallium objects hold references on the MID
                                 // and Margo cleans up only when the last one
                                 // goes: release them after finalization, while
                                 // Mercury is still there. Exposed sources from
                                 // a bulk send that threw are the same kind of
                                 // reference: the peer can no longer make
                                 // progress, and the registration is freed
                                 // before the engine.
                                 owner->unsettledSources.release();
                                 owner->provider.reset();
                                 owner->hotFetch = {};
                                 owner->receiveResponse = {};
                                 owner->responseAvailable = {};
                                 owner->registrations_.reset();
                                 owner->engine.reset();
                                 owner->dependencies.reset();
                                 owner->native_->awaitApplicationReferences();
                                 owner->native_->cleanup();
                                 owner->cleanupComplete.store(true, std::memory_order_release);
                                 if(owner->afterCleanup)
                                     owner->afterCleanup();
                             });
        return owner;
    }
    int initialize(rpc::NativeMidSpec spec)
    {
        if(bindingAttempted_)
            return bindingStatus_;
        bindingAttempted_ = true;
        bindingStatus_ = native_->initialize(std::move(spec));
        if(bindingStatus_ != CL_SUCCESS)
            return bindingStatus_;
        bindingStatus_ = CL_ERR_UNKNOWN;
        engine = native_->engine();
        registrations_ = std::make_unique<rpc::RpcProviderRegistration>(*engine);
        {
            std::lock_guard<std::mutex> lock(registryMutex());
            auto& old = registry()[engine->get_margo_instance()];
            if(!old.expired())
                throw std::logic_error("Playback MID already has an owner");
            old = shared_from_this();
        }
        initializeProcedure();
        bindingStatus_ = CL_SUCCESS;
        return bindingStatus_;
    }
    void attach(std::shared_ptr<rpc::RpcRuntime> const& ownerRuntime)
    {
        {
            std::lock_guard<std::mutex> lock(registryMutex());
            auto& old = registry()[engine->get_margo_instance()];
            if(!old.expired())
                throw std::logic_error("Playback owner already exists for MID");
            old = shared_from_this();
        }
        runtime = ownerRuntime;
        auto retained = shared_from_this();
        ownerRuntime->retainOwner(retained,
                                  [retained]
                                  {
                                      // Outbound idle alone cannot authorize provider/Margo destruction.
                                      // B10/B12 must supply the real incoming and bulk settlement proof.
                                      throw std::runtime_error("Player incoming native settlement is unproven");
                                  });
    }
    static std::shared_ptr<PlaybackRpcOwner> Find(margo_instance_id mid)
    {
        std::lock_guard<std::mutex> lock(registryMutex());
        auto found = registry().find(mid);
        return found == registry().end() ? nullptr : found->second.lock();
    }
    void initializeProcedure()
    {
        hotFetch = engine->define("story_range_fetch");
        receiveResponse = engine->define("receive_query_response");
        responseAvailable = engine->define("receiver_is_available");
    }
    int provisionResponse(uint16_t provider, rpc::RpcDeadline const& deadline)
    {
        return registrations_ ? registrations_->provision("receive_query_response", provider, deadline)
                              : CL_ERR_SHUTDOWN_INCOMPLETE;
    }
    struct QueryAdmission
    {
        rpc::RpcReservation coordinator, response;
        rpc::BulkPermits::Permit queryPermit, sourcePermit;
    };
    // The longest admission waits for admissionMutex. Its holders are this
    // function and the hot fetch waves in PlaybackService::prepareQuery. Under
    // the lock they take permits (atomic counts) and runtime slots; reserve()
    // spins for at most a few microseconds on a full runtime and may destroy
    // finished jobs whose callers are done, which runs no native cleanup. They
    // also move or drop permits and reservations (dropping a reservation only
    // queues its cleanup). None of them blocks, sleeps, allocates or yields
    // under the lock; quiesceQueries takes it and lets it go at once. A longer
    // wait means the holder is not running, and a refusal the client can retry
    // serves it better than an answer after its attempt expired.
    static constexpr std::chrono::milliseconds AdmissionLockWait{10};
    // Gives up admission at admitBy. It waits for the admission lock at most
    // AdmissionLockWait or a quarter of the time left before admitBy, so that
    // most of the attempt is left for the answer; when that quarter is under
    // 1 ms it only tries the lock once. The reserved work keeps deadline.
    std::optional<QueryAdmission> reserveQuery(rpc::RpcDeadline const& deadline, rpc::RpcDeadline const& admitBy)
    {
        auto sharedRuntime = runtime.lock();
        if(!sharedRuntime || closing())
            return std::nullopt;
        std::unique_lock<std::timed_mutex> lock(admissionMutex, std::defer_lock);
        // One absolute cutoff, from the same clock reading as the budget, so
        // that a pause before the wait does not lengthen it.
        auto now = rpc::RpcDeadline::Clock::now();
        auto left = admitBy.expiresAt() > now ? admitBy.expiresAt() - now : rpc::RpcDeadline::Clock::duration::zero();
        auto wait = std::min<rpc::RpcDeadline::Clock::duration>(AdmissionLockWait, left / 4);
        bool locked = wait < std::chrono::milliseconds(1) ? lock.try_lock() : lock.try_lock_until(now + wait);
        if(!locked || admitBy.expired() || deadline.expired() || closing())
            return std::nullopt;
        auto query = queryPermits.acquire();
        if(!query)
            return std::nullopt;
        auto source = responseSources.acquire();
        if(!source)
            return std::nullopt;
        auto coordinator = sharedRuntime->reserve(admitBy, deadline);
        if(!coordinator)
            return std::nullopt;
        auto response = sharedRuntime->reserve(admitBy, deadline);
        if(!response)
            return std::nullopt;
        return QueryAdmission{std::move(coordinator), std::move(response), std::move(*query), std::move(*source)};
    }
    // Close new entries, join all older reserve/copy/submit paths, then prove
    // original C6 work and native member cleanup settled. The fact stays true.
    bool quiesceQueries(rpc::RpcDeadline const& deadline, std::function<void()> const& afterIdle = {})
    {
        quiesce();
        if(queriesSettled.load(std::memory_order_acquire))
            return true;
        auto actual = runtime.lock();
        if(!actual)
            return false;
        while(!entriesIdle())
        {
            if(deadline.expired())
                return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        {
            std::unique_lock<std::timed_mutex> lock(admissionMutex, std::defer_lock);
            if(!lock.try_lock_until(deadline.expiresAt()) || deadline.expired())
                return false;
        }
        if(!rpc::allControlIdle(*actual, 6, deadline))
            return false;
        while(hotPermits.used() || queryPermits.used() || responseSources.used())
        {
            if(deadline.expired())
                return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if(afterIdle)
            afterIdle();
        queriesSettled.store(true, std::memory_order_release);
        return true;
    }
    std::atomic<bool> queriesSettled{false};
    int provisionHotFetch(uint16_t provider, rpc::RpcDeadline const& deadline)
    {
        return registrations_ ? registrations_->provision("story_range_fetch", provider, deadline)
                              : CL_ERR_SHUTDOWN_INCOMPLETE;
    }
    class Entry
    {
    public:
        explicit Entry(std::shared_ptr<PlaybackRpcOwner> owner)
            : owner_(std::move(owner))
        {}
        Entry(Entry const&) = delete;
        Entry(Entry&& other) noexcept
            : owner_(std::move(other.owner_))
        {}
        ~Entry()
        {
            if(owner_)
                owner_->entries_.fetch_sub(1, std::memory_order_acq_rel);
        }

    private:
        std::shared_ptr<PlaybackRpcOwner> owner_;
    };
    std::optional<Entry> enter()
    {
        auto observed = entries_.load(std::memory_order_acquire);
        while(!(observed & Closed) && observed != Closed - 1)
            if(entries_.compare_exchange_weak(observed, observed + 1, std::memory_order_acq_rel))
                return Entry(shared_from_this());
        return std::nullopt;
    }
    void quiesce() noexcept { entries_.fetch_or(Closed, std::memory_order_acq_rel); }
    bool closing() const noexcept { return (entries_.load(std::memory_order_acquire) & Closed) != 0; }
    bool entriesIdle() const noexcept { return entries_.load(std::memory_order_acquire) == Closed; }

    rpc::RpcDeadline replyDeadlineAfterTransferAndAttempt(rpc::RpcDeadline::Clock::time_point start) const
    {
        // Each policy value is valid on its own. Adding them separately
        // saturates the time point even when their sum exceeds the clock range.
        auto pull = rpc::RpcDeadline::fromStart(start, std::chrono::milliseconds(policy.transfer_ms));
        return rpc::RpcDeadline::fromStart(pull.expiresAt(), std::chrono::milliseconds(policy.attempt_ms));
    }

    rpc::PostedRpcDeadline postedReplyDeadline(rpc::RpcDeadline const& limit, uint32_t queryId)
    {
        // Each posted call cuts its wait to at most 30 s + 5 s with the
        // defaults, starting when it observes closing. A query still waiting
        // on the archive can use its remaining replay time before posting.
        // For replies already posted, that leaves about 295 s of the shared
        // 330 s before other stop overhead, including the keepers' 150 s wait.
        return {limit,
                [owner = shared_from_this()]() -> std::optional<rpc::RpcDeadline>
                {
                    if(owner->closing())
                        return owner->replyDeadlineAfterTransferAndAttempt(rpc::RpcDeadline::Clock::now());
                    return std::nullopt;
                },
                queryId};
    }

    std::atomic<bool> retirementReady{false}, cleanupComplete{false};
    std::shared_ptr<thallium::engine> engine;
    // Destroyed before engine. Prepare() also releases this after
    // margo_finalize_and_wait and before engine.reset().
    rpc::ExposedSourceHold unsettledSources;
    thallium::remote_procedure hotFetch, receiveResponse, responseAvailable;
    rpc::BulkPermits hotPermits, queryPermits, responseSources;
    std::timed_mutex admissionMutex;
    std::shared_ptr<void> dependencies;
    std::shared_ptr<void> provider;
    std::weak_ptr<rpc::RpcRuntime> runtime;
    RpcTimeoutPolicy const policy;
    // Set before this owner's runtime is closed. Runs std-only on the cleanup
    // worker after the physical native cleanup; the Player writes its Stopped
    // record here. The runtime's drain stays incomplete until it returns.
    std::function<void()> afterCleanup;

private:
    PlaybackRpcOwner(RpcTimeoutPolicy policy, rpc::ExposedSourceHold::Thresholds thresholds)
        : unsettledSources(thresholds)
        , policy(policy)
    {}
    std::unique_ptr<rpc::NativeMidRuntime> native_;
    bool bindingAttempted_ = false;
    int bindingStatus_ = CL_ERR_UNKNOWN;
    static std::map<margo_instance_id, std::weak_ptr<PlaybackRpcOwner>>& registry()
    {
        static std::map<margo_instance_id, std::weak_ptr<PlaybackRpcOwner>> owners;
        return owners;
    }
    static std::mutex& registryMutex()
    {
        static std::mutex mutex;
        return mutex;
    }
    static constexpr unsigned Closed = 1u << 31;
    std::atomic<unsigned> entries_{0};
    std::unique_ptr<rpc::RpcProviderRegistration> registrations_;
};
} // namespace chronolog
#endif
