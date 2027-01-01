#ifndef CHRONOLOG_CLIENT_RPC_CONTEXT_H
#define CHRONOLOG_CLIENT_RPC_CONTEXT_H
#include "ChronologTimer.h"
#include "ClientNativeRuntime.h"
#include "LeaseRenewal.h"
#include "MetadataOperationState.h"
#include "RpcPolicyContext.h"
#include <RpcRuntime.h>
#include <private/RpcProviderRegistration.h>
#include <private/RpcBulkLifetime.h>
#include <private/RpcCallState.h>
#include <ClientConfiguration.h>
#include <chronolog_client.h>
#include <thallium.hpp>
#include <array>
#include <functional>
#include <atomic>
#include <memory>
#include <mutex>
#include <utility>
namespace chronolog
{
class RpcVisorClient;
class StorytellerClient;
class ClientQueryService;
struct ClientRpcProcedures
{
    enum Name
    {
        Connect,
        Disconnect,
        CreateChronicle,
        DestroyChronicle,
        AcquireStory,
        AcquireExistingStory,
        ReleaseStory,
        DestroyStory,
        ShowChronicles,
        ShowStories,
        RenewAcquisitions,
        RecordEvent,
        RecordEventDurable,
        TailSequences,
        TailEvents,
        PlaybackAvailable,
        PlaybackRequest,
        // the player's story_tail_request (TailStory)
        StoryTailRequest,
        ClaimTask,
        ExtendTaskClaim,
        FinishTaskClaim,
        ReleaseTaskClaim,
        TakeOverTaskClaim,
        ListTaskClaims,
        Count
    };
    explicit ClientRpcProcedures(thallium::engine&);
    ~ClientRpcProcedures();
    int provision(Name, uint16_t provider, rpc::RpcDeadline const&);
    std::array<thallium::remote_procedure, Count> calls;

private:
    rpc::RpcProviderRegistration registrations_;
};
// Actual native lifetime, retained by the existing runtime owner independently
// of lightweight Client wrappers. No runtime backlink or engine-copy finalizer.
class ClientRpcContext: public std::enable_shared_from_this<ClientRpcContext>
{
public:
    ClientRpcContext(ClientPortalServiceConf const&,
                     bool reader,
                     ClientQueryServiceConf const&,
                     ChronologTimer::RawSource = {});
    ~ClientRpcContext();
    bool retainFacade() noexcept;
    void releaseFacade() noexcept;
    bool closing() const noexcept;
    void cleanup();
    std::weak_ptr<rpc::RpcRuntime> runtime;
    std::atomic<bool> cleanupComplete{false};
    class NativeLease
    {
    public:
        NativeLease(NativeLease const&) = delete;
        NativeLease(NativeLease&&) noexcept;
        ~NativeLease();

    private:
        friend class ClientRpcContext;
        explicit NativeLease(std::shared_ptr<ClientRpcContext>);
        std::shared_ptr<ClientRpcContext> owner_;
    };
    std::optional<NativeLease> acquireNative();
    int initialize(rpc::RpcDeadline const&);
    // Caller retains its NativeLease through admission and the returned use.
    // Publication uses the same mutex as initialization; no RPC holds it.
    std::pair<int, ClientQueryService*> admitReader(rpc::RpcDeadline const&);
    std::atomic<bool> initializationSettled{false};
    std::shared_ptr<RpcPolicyContext> const policy;
    ChronologTimer timer;
    ClientPortalServiceConf const portalConf;
    ClientQueryServiceConf const queryConf;
    bool const readerMode;
    uint16_t boundQueryPort = 0;
    std::string queryListenAddress;
    std::timed_mutex metadataMutex;
    MetadataOperationState mutations;
    bool connected = false;
    std::atomic<ClientId> clientId{0};
    ClientIdentity identity;
    uint32_t euid = 0;
    std::shared_ptr<thallium::engine> engine;
    std::shared_ptr<ClientRpcProcedures> procedures;
    std::unique_ptr<RpcVisorClient> visor;
    std::unique_ptr<StorytellerClient> storyteller;
    ClientQueryService* reader = nullptr;
    rpc::BulkReceives incomingResponses;
    // Logical replay records: public waiters, queued/running submissions and
    // receive owners share these two permits. Unknown work keeps its permit.
    rpc::BulkPermits replayQueries;
    // The lease renewal thread (LeaseRenewal.h). A confirmed Connect starts
    // it with the lease the Visor answered, a confirmed acquire passes its
    // lease on, and a confirmed Disconnect stops it without waiting; cleanup()
    // stops it and waits before anything native is retired. Callers hold
    // metadataMutex. The policy is the one Connect froze; a renewal gets
    // control_ms, and never more than shutdown_ms.
    void startRenewal(ClientId, uint32_t leaseSecs, RpcTimeoutPolicy const& frozen);
    void observeLease(uint32_t leaseSecs);
    void stopRenewal() noexcept;
    bool renewalRunning() const;
    // Connect publishes the frozen policy once. Task claims read it without
    // taking the policy mutex that writes and other control calls try to take.
    void publishTaskClaimPolicy(RpcTimeoutPolicy const&) noexcept;
    RpcTimeoutPolicy const* taskClaimPolicy() const noexcept;
    // Caller retains a NativeLease while admitting and submitting the call.
    std::pair<int, std::shared_ptr<rpc::RpcRuntime>> taskClaimRuntime(rpc::RpcDeadline const&);
    // Runs the test observer, if any, on the worker after a metadata mutation
    // was admitted and before it is sent to the Visor.
    void observeMetadataSend() const
    {
        if(beforeMetadataSend_)
            beforeMetadataSend_();
    }

private:
    friend struct ClientRpcContextTestAccess;
    friend class ClientQueryService;
    // Test observer is installed before first Connect. It never replaces setup
    // or ownership; it observes actual construction while the init lock is held.
    std::function<void()> beforeInitializeUnlock_;
    std::function<void()> beforeMetadataSend_; // set by tests before the calls it observes
    std::function<void(ClientQueryService&, bool)> readerRegistrationObserver_;
    static constexpr unsigned Closed = 1u << 31;
    std::atomic<unsigned> facades_{0};
    std::atomic<unsigned> nativeUses_{0};
    std::timed_mutex initializeMutex_;
    ClientNativeRuntime native_;
    int initializeStatus_ = CL_SUCCESS;
    // Disconnect sent by cleanup() for a context that is still connected when
    // its last facade drops. The call state is a member so an unconfirmed
    // dispatch stays rooted with the quarantined owner.
    void disconnectFinalOwner();
    // margo_init returned a live MID and a later reader step failed. Finalize
    // that engine and retire its Argobots reservation before initialize
    // returns. The process generation stays until cleanup().
    void abandonReaderEngine();
    rpc::RpcCallState finalDisconnect_;
    // Sends one renewal on renewalRuntime_, never on the runtime that writes
    // and control calls share, so a renewal neither waits for their two slots
    // nor takes one of them.
    std::optional<RenewAcquisitionsResponseMsg> sendRenewal(ClientId, std::vector<StoryId> const&);
    std::shared_ptr<rpc::RpcRuntime> renewalRuntime_;
    std::chrono::milliseconds renewalBudget_{0};
    uint64_t renewalAttemptMs_ = 0;
    RpcTimeoutPolicy taskClaimPolicy_;
    std::atomic<bool> taskClaimPolicyPublished_{false};
    std::timed_mutex taskClaimRuntimeMutex_;
    std::shared_ptr<rpc::RpcRuntime> taskClaimRuntime_;
    // Last, so it is destroyed, and its thread joined, before the members its
    // thread uses.
    LeaseRenewal renewal_;
};
} // namespace chronolog
#endif
