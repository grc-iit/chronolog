#include "ClientRpcContext.h"
#include "ClientLoginName.h"
#include "ClientQueryService.h"
#include "QueryServiceAddress.h"
#include "StorytellerClient.h"
#include "rpcVisorClient.h"
#include <margo.h>
#include <algorithm>
#include <charconv>
#include <cstring>
#include <limits>
#include <system_error>
#include <unistd.h>
#include <thread>
#include <chrono_monitor.h>
namespace chronolog
{
namespace
{
constexpr char const* names[] = {"Connect",
                                 "Disconnect",
                                 "CreateChronicle",
                                 "DestroyChronicle",
                                 "AcquireStory",
                                 "AcquireExistingStory",
                                 "ReleaseStory",
                                 "DestroyStory",
                                 "ShowChronicles",
                                 "ShowStories",
                                 "RenewAcquisitions",
                                 "record_event",
                                 "record_event_durable",
                                 "tail_get_sequences",
                                 "tail_get_events",
                                 "playback_service_available",
                                 "story_playback_request",
                                 "story_tail_request",
                                 "ClaimTask",
                                 "ExtendTaskClaim",
                                 "FinishTaskClaim",
                                 "ReleaseTaskClaim",
                                 "TakeOverTaskClaim",
                                 "ListTaskClaims"};
static_assert(sizeof(names) / sizeof(names[0]) == ClientRpcProcedures::Count, "one name per procedure");

bool resolveBoundPort(margo_instance_id mid, uint16_t& port, std::string& boundAddress, std::string& error)
{
    if(mid == MARGO_INSTANCE_NULL)
    {
        error = "margo instance is null";
        return false;
    }
    hg_addr_t selfAddr = HG_ADDR_NULL;
    hg_return_t hret = margo_addr_self(mid, &selfAddr);
    if(hret != HG_SUCCESS)
    {
        error = std::string("margo_addr_self failed: ") + HG_Error_to_string(hret);
        return false;
    }
    struct AddrGuard
    {
        margo_instance_id mid;
        hg_addr_t addr;
        ~AddrGuard()
        {
            if(addr != HG_ADDR_NULL)
                margo_addr_free(mid, addr);
        }
    } guard{mid, selfAddr};

    hg_size_t size = 0;
    hret = margo_addr_to_string(mid, nullptr, &size, selfAddr);
    if(hret != HG_SUCCESS || size == 0)
    {
        error = std::string("margo_addr_to_string(size) failed: ") + HG_Error_to_string(hret);
        return false;
    }
    std::string text(size, '\0');
    hret = margo_addr_to_string(mid, text.data(), &size, selfAddr);
    if(hret != HG_SUCCESS)
    {
        error = std::string("margo_addr_to_string failed: ") + HG_Error_to_string(hret);
        return false;
    }
    text.resize(std::strlen(text.c_str()));
    boundAddress = text;

    auto const colon = text.rfind(':');
    if(colon == std::string::npos)
    {
        error = "bound address has no port separator: " + text;
        return false;
    }
    unsigned parsed = 0;
    char const* const begin = text.data() + colon + 1;
    char const* const end = text.data() + text.size();
    auto const decoded = std::from_chars(begin, end, parsed);
    if(decoded.ec != std::errc{} || decoded.ptr != end || parsed == 0 || parsed > std::numeric_limits<uint16_t>::max())
    {
        error = "bound address has invalid port: " + text;
        return false;
    }
    port = static_cast<uint16_t>(parsed);
    return true;
}
} // namespace
ClientRpcProcedures::ClientRpcProcedures(thallium::engine& engine)
    : registrations_(engine)
{
    for(size_t i = 0; i < calls.size(); ++i) calls[i] = engine.define(names[i]);
}
int ClientRpcProcedures::provision(Name name, uint16_t provider, rpc::RpcDeadline const& deadline)
{
    auto index = static_cast<size_t>(name);
    return index < Count ? registrations_.provision(names[index], provider, deadline) : CL_ERR_INVALID_ARG;
}
// Margo owns these once-defined registrations through its final incoming fence.
// Descriptor destruction is std-only even when a reader still shares the cache.
ClientRpcProcedures::~ClientRpcProcedures() = default;
ClientRpcContext::ClientRpcContext(ClientPortalServiceConf const& portal,
                                   bool mode,
                                   ClientQueryServiceConf const& query,
                                   ChronologTimer::RawSource source)
    : policy(std::make_shared<RpcPolicyContext>(portal.RPC_POLICY))
    , timer(std::move(source))
    , portalConf(portal)
    , queryConf(query)
    , readerMode(mode)
    , renewal_([this](ClientId client, std::vector<StoryId> const& stories) { return sendRenewal(client, stories); },
               [this] { return storyteller ? storyteller->heldStories() : std::vector<HeldStory>{}; },
               [this](std::vector<HeldStory> const& lost)
               {
                   if(storyteller)
                       storyteller->markNotHeld(lost);
               })
{
    // A pull of a replay answer and the answer to the player end at these
    // limits, as the services' receives do, so a player that died cannot keep
    // a receive slot.
    incomingResponses.pullMs = portal.RPC_POLICY.transfer_ms;
    incomingResponses.answerMs = portal.RPC_POLICY.attempt_ms;
}
int ClientRpcContext::initialize(rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::timed_mutex> lock(initializeMutex_, std::defer_lock);
    if(!lock.try_lock_until(deadline.expiresAt()))
        return CL_ERR_DEADLINE_EXCEEDED;
    struct PublishSettlement
    {
        std::atomic<bool>& settled;
        ~PublishSettlement() { settled.store(true, std::memory_order_release); }
    } publication{initializationSettled};
    initializationSettled.store(false, std::memory_order_release);
    if(visor || initializeStatus_ != CL_SUCCESS)
        return initializeStatus_;
    if(deadline.expired())
        return CL_ERR_DEADLINE_EXCEEDED;
    chrono_monitor::initialize("file",
                               "/tmp/chrono_client.log",
                               LogLevel::info,
                               "chrono_client",
                               1024000,
                               3,
                               LogLevel::warn);
    auto towards = address_towards_remote_visor(portalConf.IP);
    QueryServiceIp queryIp;
    if(readerMode)
        queryIp = query_service_ip(queryConf.IP, towards);
    euid = geteuid();
    identity.ip = client_host_ipv4(readerMode ? std::optional<std::string>(queryIp.ip) : std::nullopt, towards);
    identity.port = 0;
    identity.instance = static_cast<uint16_t>(getpid() & 0xffffu);
    if(deadline.expired())
        return CL_ERR_DEADLINE_EXCEEDED;
    std::string const requestedQueryAddress =
            readerMode ? queryConf.PROTO_CONF + "://" + queryIp.ip + ":" + std::to_string(queryConf.PORT)
                       : std::string{};
    if(!engine)
    {
        if(readerMode)
        {
            int const initStatus = native_.initialize(requestedQueryAddress, MARGO_SERVER_MODE);
            if(initStatus != CL_SUCCESS)
            {
                if(initStatus == CL_ERR_UNKNOWN)
                {
                    // CL_ERR_UNKNOWN is also the status when the Thallium
                    // wrapper throws after a live MID, or when native setup
                    // fails before margo_init_ext returns. Say which one the
                    // observed-null flag and the MID actually show.
                    if(native_.initReturnedNull())
                    {
                        int const err = native_.initErrno();
                        if(err != 0)
                        {
                            LOG_ERROR("[ClientRpcContext] Failed to initialize reader query service at {}: "
                                      "margo_init_ext returned MARGO_INSTANCE_NULL "
                                      "(incidental errno={}: {})",
                                      requestedQueryAddress,
                                      err,
                                      std::system_category().message(err));
                        }
                        else
                        {
                            LOG_ERROR("[ClientRpcContext] Failed to initialize reader query service at {}: "
                                      "margo_init_ext returned MARGO_INSTANCE_NULL",
                                      requestedQueryAddress);
                        }
                    }
                    else if(native_.initReturnedLiveMid())
                    {
                        LOG_ERROR("[ClientRpcContext] Failed to initialize reader query service at {}: "
                                  "margo_init_ext returned a live MID, then initialization failed",
                                  requestedQueryAddress);
                    }
                    else
                    {
                        LOG_ERROR("[ClientRpcContext] Failed to initialize reader query service at {}: "
                                  "initialization failed before margo_init_ext returned",
                                  requestedQueryAddress);
                    }
                    initializeStatus_ = CL_ERR_QUERY_SERVICE_UNAVAILABLE;
                }
                else
                {
                    initializeStatus_ = initStatus;
                }
                return initializeStatus_;
            }
        }
        else
        {
            initializeStatus_ = native_.initialize(portalConf.PROTO_CONF, MARGO_CLIENT_MODE);
            if(initializeStatus_ != CL_SUCCESS)
            {
                return initializeStatus_;
            }
        }
        engine = native_.engine();
    }
    if(readerMode)
    {
        uint16_t port = 0;
        std::string boundAddress;
        std::string portError;
        if(!resolveBoundPort(engine->get_margo_instance(), port, boundAddress, portError))
        {
            LOG_ERROR("[ClientRpcContext] Failed to determine bound port for reader query service at {}: {}",
                      requestedQueryAddress,
                      portError);
            initializeStatus_ = CL_ERR_QUERY_SERVICE_UNAVAILABLE;
            abandonReaderEngine();
            return initializeStatus_;
        }
        boundQueryPort = port;
        identity.port = boundQueryPort;
        queryListenAddress = queryConf.PROTO_CONF + "://" + queryIp.ip + ":" + std::to_string(boundQueryPort);
        LOG_INFO("[ClientRpcContext] Reader query service listening at {} (margo self {})",
                 queryListenAddress,
                 boundAddress);
    }
    if(!procedures)
        procedures = std::make_shared<ClientRpcProcedures>(*engine);
    if(readerMode && !reader)
    {
        try
        {
            reader = ClientQueryService::CreateClientQueryService(
                    *engine,
                    ServiceId(queryConf.PROTO_CONF, queryIp.ip, boundQueryPort, queryConf.PROVIDER_ID),
                    procedures,
                    shared_from_this());
            if(!reader)
            {
                LOG_ERROR("[ClientRpcContext] Failed to create reader query service at {}: CreateClientQueryService "
                          "returned null",
                          queryListenAddress);
                initializeStatus_ = CL_ERR_QUERY_SERVICE_UNAVAILABLE;
                abandonReaderEngine();
                return initializeStatus_;
            }
        }
        catch(std::exception const& error)
        {
            // A nonnull provider root after partial registration is not a
            // successful initialization. Never retry into a partial reader.
            LOG_ERROR("[ClientRpcContext] Failed to create reader query service at {}: {}",
                      queryListenAddress,
                      error.what());
            initializeStatus_ = CL_ERR_QUERY_SERVICE_UNAVAILABLE;
            abandonReaderEngine();
            return initializeStatus_;
        }
        catch(...)
        {
            // A nonnull provider root after partial registration is not a
            // successful initialization. Never retry into a partial reader.
            LOG_ERROR("[ClientRpcContext] Failed to create reader query service at {}: unknown exception",
                      queryListenAddress);
            initializeStatus_ = CL_ERR_QUERY_SERVICE_UNAVAILABLE;
            abandonReaderEngine();
            return initializeStatus_;
        }
    }
    auto address = portalConf.PROTO_CONF + "://" + portalConf.IP + ":" + std::to_string(portalConf.PORT);
    visor = std::make_unique<RpcVisorClient>(*engine, address, portalConf.PROVIDER_ID, procedures);
    if(beforeInitializeUnlock_)
        beforeInitializeUnlock_();
    return deadline.expired() ? CL_ERR_DEADLINE_EXCEEDED : CL_SUCCESS;
}
void ClientRpcContext::abandonReaderEngine()
{
    // margo_init returned a live MID and a later reader step failed. Finalize
    // that engine and retire its Argobots streams, pool and MID reservation
    // now, the way a null MID releases its reservation inside initialize. The
    // process generation stays until cleanup(), so a later Connect on this
    // context returns the stored error and does not start another MID.
    native_.finalize();
    delete reader;
    reader = nullptr;
    procedures.reset();
    engine.reset();
    native_.awaitApplicationReferences();
    native_.retireLiveMid();
}

std::pair<int, ClientQueryService*> ClientRpcContext::admitReader(rpc::RpcDeadline const& deadline)
{
    if(deadline.expired())
        return {CL_ERR_DEADLINE_EXCEEDED, nullptr};
    std::unique_lock<std::timed_mutex> lock(initializeMutex_, std::defer_lock);
    if(!lock.try_lock_until(deadline.expiresAt()) || deadline.expired())
        return {CL_ERR_DEADLINE_EXCEEDED, nullptr};
    if(initializeStatus_ == CL_ERR_QUERY_SERVICE_UNAVAILABLE)
        return {CL_ERR_QUERY_SERVICE_UNAVAILABLE, nullptr};
    return {reader ? CL_SUCCESS : CL_ERR_NO_PLAYERS, reader};
}

namespace
{
// One RenewAcquisitions. It holds a native lease, so cleanup() retires the
// engine only after the renewal has returned.
class RenewWork final: public rpc::OwnedRpcWork<RenewAcquisitionsResponseMsg>
{
public:
    RenewWork(ClientRpcContext::NativeLease lease,
              RpcVisorClient& visor,
              uint64_t attemptMs,
              ClientId client,
              std::vector<StoryId> stories)
        : lease_(std::move(lease))
        , visor_(visor)
        , attemptMs_(attemptMs)
        , client_(client)
        , stories_(std::move(stories))
    {}
    rpc::RpcResult<RenewAcquisitionsResponseMsg> run(rpc::OperationContext& operation) override
    {
        return visor_.call<RenewAcquisitionsResponseMsg>(ClientRpcProcedures::RenewAcquisitions,
                                                         operation,
                                                         attemptMs_,
                                                         native_,
                                                         client_,
                                                         stories_);
    }

private:
    ClientRpcContext::NativeLease lease_;
    RpcVisorClient& visor_;
    uint64_t attemptMs_;
    ClientId client_;
    std::vector<StoryId> stories_;
    rpc::RpcCallState native_;
};
} // namespace
void ClientRpcContext::startRenewal(ClientId client, uint32_t leaseSecs, RpcTimeoutPolicy const& frozen)
{
    // The Connect is confirmed already; a renewal that cannot start leaves
    // the client connected without renewals, and says so.
    try
    {
        if(!renewalRuntime_)
        {
            // Written once, before the first thread that reads them starts.
            // The thread takes no policy snapshot: the try-lock it would hold
            // can get a write or a control call CL_ERR_RPC_CAPACITY.
            renewalBudget_ = std::chrono::milliseconds(std::min(frozen.control_ms, frozen.shutdown_ms));
            renewalAttemptMs_ = frozen.attempt_ms;
            renewalRuntime_ = std::make_shared<rpc::RpcRuntime>(1);
        }
        renewal_.start(client, std::chrono::seconds(leaseSecs));
    }
    catch(std::exception const& error)
    {
        LOG_ERROR("[ClientRpcContext] ClientID={} cannot start lease renewal: {}; its acquisitions expire after one "
                  "lease",
                  client,
                  error.what());
    }
}
void ClientRpcContext::observeLease(uint32_t leaseSecs) { renewal_.observeLease(std::chrono::seconds(leaseSecs)); }
void ClientRpcContext::stopRenewal() noexcept { renewal_.stop(); }
bool ClientRpcContext::renewalRunning() const { return renewal_.running(); }

void ClientRpcContext::publishTaskClaimPolicy(RpcTimeoutPolicy const& frozen) noexcept
{
    // Connect calls this with metadataMutex held, including on reconnect.
    if(!taskClaimPolicyPublished_.load(std::memory_order_relaxed))
    {
        taskClaimPolicy_ = frozen;
        taskClaimPolicyPublished_.store(true, std::memory_order_release);
    }
}

RpcTimeoutPolicy const* ClientRpcContext::taskClaimPolicy() const noexcept
{
    return taskClaimPolicyPublished_.load(std::memory_order_acquire) ? &taskClaimPolicy_ : nullptr;
}

std::pair<int, std::shared_ptr<rpc::RpcRuntime>> ClientRpcContext::taskClaimRuntime(rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::timed_mutex> lock(taskClaimRuntimeMutex_, std::defer_lock);
    if(!lock.try_lock_until(deadline.expiresAt()) || deadline.expired())
        return {CL_ERR_DEADLINE_EXCEEDED, nullptr};
    if(closing())
        return {CL_ERR_NO_CONNECTION, nullptr};
    if(!taskClaimRuntime_)
    {
        try
        {
            taskClaimRuntime_ = std::make_shared<rpc::RpcRuntime>(2);
        }
        catch(std::exception const&)
        {
            return {CL_ERR_UNKNOWN, nullptr};
        }
    }
    return {CL_SUCCESS, taskClaimRuntime_};
}

std::optional<RenewAcquisitionsResponseMsg> ClientRpcContext::sendRenewal(ClientId client,
                                                                          std::vector<StoryId> const& stories)
{
    auto lease = [this]() -> std::optional<NativeLease>
    {
        try
        {
            return acquireNative();
        }
        catch(std::bad_weak_ptr const&)
        {
            return std::nullopt; // destroyed without having been cleaned up
        }
    }();
    if(!lease || !visor || !renewalRuntime_)
        return std::nullopt;
    // invoke() returns by the deadline, so cleanup()'s join of the thread
    // waits at most renewalBudget_ for a renewal being sent. A call still
    // running then keeps its native lease, and cleanup() also waits for that
    // before it retires anything native.
    auto deadline = rpc::RpcDeadline::after(renewalBudget_);
    auto result = renewalRuntime_->invoke<RenewAcquisitionsResponseMsg>(
            deadline,
            std::make_shared<RenewWork>(std::move(*lease), *visor, renewalAttemptMs_, client, stories));
    return std::move(result.reply);
}
ClientRpcContext::~ClientRpcContext() = default;
bool ClientRpcContext::retainFacade() noexcept
{
    auto observed = facades_.load(std::memory_order_acquire);
    while(!(observed & Closed) && observed != Closed - 1)
        if(facades_.compare_exchange_weak(observed, observed + 1, std::memory_order_acq_rel))
            return true;
    return false;
}
void ClientRpcContext::releaseFacade() noexcept
{
    auto observed = facades_.load(std::memory_order_acquire);
    for(;;)
    {
        unsigned next = observed == 1 ? Closed : observed - 1;
        if(facades_.compare_exchange_weak(observed, next, std::memory_order_acq_rel))
        {
            if(next == Closed)
                nativeUses_.fetch_or(Closed, std::memory_order_acq_rel);
            return;
        }
    }
}
bool ClientRpcContext::closing() const noexcept { return (facades_.load(std::memory_order_acquire) & Closed) != 0; }
ClientRpcContext::NativeLease::NativeLease(std::shared_ptr<ClientRpcContext> owner)
    : owner_(std::move(owner))
{}
ClientRpcContext::NativeLease::NativeLease(NativeLease&& other) noexcept
    : owner_(std::move(other.owner_))
{}
ClientRpcContext::NativeLease::~NativeLease()
{
    if(owner_)
        owner_->nativeUses_.fetch_sub(1, std::memory_order_acq_rel);
}
std::optional<ClientRpcContext::NativeLease> ClientRpcContext::acquireNative()
{
    auto observed = nativeUses_.load(std::memory_order_acquire);
    while(!(observed & Closed) && observed != Closed - 1)
        if(nativeUses_.compare_exchange_weak(observed, observed + 1, std::memory_order_acq_rel))
            return NativeLease(shared_from_this());
    return std::nullopt;
}
// Dropping the last facade of a connected context sends one Disconnect, as the
// baseline Impl destructor did, so the Visor releases the acquisitions and the
// client record before this process can reconnect with the same packed
// identity. It runs on the owner's cleanup worker after all admitted work has
// settled. It is a separate operation from any earlier call: its control budget
// starts here and covers the policy snapshot, the metadata lock, the endpoint
// lookup and the dispatch. Only a CL_SUCCESS reply lets native retirement go
// on. Any other outcome throws, and the runtime quarantines this owner: the
// context, engine and call state stay rooted, cleanupComplete stays false, the
// Disconnect is never sent again and the factory refuses a replacement.
void ClientRpcContext::disconnectFinalOwner()
{
    if(!visor)
        return; // Connect never initialized the context, so nothing is registered.
    auto entered = rpc::RpcDeadline::Clock::now();
    // Connect froze the policy. Every holder of its mutex is a short
    // nonblocking section, so this loop ends; its time counts in the budget.
    auto snapshot = [this]
    {
        for(;;)
        {
            if(auto acquired = policy->tryAcquire())
                return std::move(*acquired);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }();
    auto deadline = rpc::RpcDeadline::fromStart(entered, std::chrono::milliseconds(snapshot.policy().control_ms));
    // No facade or admitted job remains, so nothing else contends for this
    // lock; it is held across the call for the same reason.
    std::unique_lock<std::timed_mutex> lock(metadataMutex, std::defer_lock);
    if(!lock.try_lock_until(deadline.expiresAt()))
        throw std::runtime_error("Final Client Disconnect could not lock metadata state");
    if(!connected)
        return; // Never connected, or an explicit Disconnect was confirmed.
    auto ticket = mutations.begin("", "", MetadataOperationState::Kind::Disconnect);
    if(!ticket)
        throw std::runtime_error("Final Client Disconnect could not begin");
    auto operation = rpc::OperationContext::forOwnerCleanup(deadline);
    auto result = visor->call<int>(ClientRpcProcedures::Disconnect,
                                   operation,
                                   snapshot.policy().attempt_ms,
                                   finalDisconnect_,
                                   clientId.load(std::memory_order_acquire));
    if(!result.reply || *result.reply != CL_SUCCESS)
    {
        mutations.finish(*ticket, false);
        throw std::runtime_error("Final Client Disconnect outcome is not confirmed");
    }
    mutations.finish(*ticket, true);
    mutations.settleAcquisitions();
    connected = false;
    clientId.store(0, std::memory_order_release);
}
void ClientRpcContext::cleanup()
{
    nativeUses_.fetch_or(Closed, std::memory_order_acq_rel);
    // No renewal starts once native uses are closed; wait for the one being
    // sent, if any. Dropping the renewal runtime lets its worker exit once
    // that renewal has settled.
    renewal_.join();
    renewalRuntime_.reset();
    {
        // Close blocks new native uses. This waits for any publication already
        // in progress. Callers keep their runtime until their wait ends, and
        // running work keeps its native lease. The idle check below waits for
        // that work before retiring the visor and engine.
        std::lock_guard<std::timed_mutex> lock(taskClaimRuntimeMutex_);
        taskClaimRuntime_.reset();
    }
    if(storyteller)
        storyteller->quiesceNativeEntries();
    // The final Disconnect below settles unknown acquire and release outcomes.
    if(mutations.unresolvedBeyondAcquisitions())
        throw std::runtime_error("Client metadata outcome remains unresolved");
    for(;;)
    {
        // Bounded public expiry can leave a consumed record behind a contended
        // map lock. Prune before its retained lease is used as an idle test.
        bool pruned = !reader || reader->pruneConsumedQueries();
        if(pruned && nativeUses_.load(std::memory_order_acquire) == Closed && incomingResponses.used() == 0 &&
           replayQueries.used() == 0)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    disconnectFinalOwner();
    storyteller.reset();
    visor.reset();
    // Copied requests/bulk/native leases are settled. Keep the actual reader,
    // procedure cache and engine wrapper rooted through Margo's final pending-
    // handler fence, including rejected entries and post-wrapper destruction.
    native_.finalize();
    // Each thallium object holds a reference on the MID and Margo cleans up
    // only when the last one goes: release them while Mercury is still there.
    delete reader;
    reader = nullptr;
    procedures.reset();
    engine.reset();
    native_.awaitApplicationReferences();
    native_.cleanup();
    cleanupComplete.store(true, std::memory_order_release);
}
} // namespace chronolog
