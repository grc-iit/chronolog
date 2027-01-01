#ifndef CHRONO_VISOR_CLIENT_PORTAL_H
#define CHRONO_VISOR_CLIENT_PORTAL_H
#include <GrapherStatsMsg.h>
#include <thallium.hpp>
#include <VisorAdminRuntime.h>
#include <ClientRegistryManager.h>
#include <ChronicleMetaDirectory.h>
#include <VisorCatalogStore.h>
#include <AcquireStoryResponseMsg.h>
#include <RenewAcquisitionsResponseMsg.h>
#include <VisorLeaseTable.h>
#include <ConfigurationBlocks.h>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <tuple>
namespace chronolog
{
class KeeperRegistry;
class ClientPortalService;
enum class VisorControlAction
{
    Connect,
    Disconnect,
    CreateChronicle,
    DestroyChronicle,
    Acquire,
    // Acquire that creates nothing: CL_ERR_NOT_EXIST for a missing story.
    AcquireExisting,
    Release,
    DestroyStory,
    ShowChronicles,
    ShowStories,
    // Run by the lease timer, not by a client: a hold, or a client record
    // with no holds, whose lease ran out. Each goes through the release or
    // the disconnect path once the lease table hands it over.
    ExpireLease,
    ExpireClient
};
struct VisorControlReply
{
    int status = CL_ERR_UNKNOWN;
    ClientId client = 0;
    AcquireStoryResponseMsg acquisition;
    std::vector<std::string> names;
};
class VisorClientPortal
{
public:
    // Provider and admitted work share this state. No continuation borrows the
    // public portal, metadata directory, client manager, or registry lifetime.
    struct Core: std::enable_shared_from_this<Core>
    {
        // A Core given no store keeps an empty in-memory catalog and counts as
        // loaded. One given a store opens its port only after LoadCatalog.
        Core();
        explicit Core(std::shared_ptr<VisorCatalogStore>);
        ~Core();
        // Reads the store's rows into the empty directory and returns them
        // in loaded, for the registry's destroy markers. Every loaded client
        // and acquisition gets a full lease from now.
        int LoadCatalog(CatalogSnapshot& loaded);
        // RenewAcquisitions: extends the client's lease and those of the
        // listed stories it holds, in memory only. It takes neither
        // operationMutex nor a slot, so it answers while a control action
        // runs.
        RenewAcquisitionsResponseMsg Renew(ClientId, std::vector<StoryId> const&);
        void ClaimTask(thallium::request const&, ClientId, TaskClaimRequest const&, bool takeOver);
        void ExtendTaskClaim(thallium::request const&,
                             ClientId,
                             std::string const& chronicle,
                             std::string const& task,
                             uint64_t number,
                             uint64_t seconds,
                             std::optional<std::string> const& note);
        void FinishTaskClaim(thallium::request const&,
                             ClientId,
                             std::string const& chronicle,
                             std::string const& task,
                             uint64_t number,
                             TaskClaimState,
                             std::optional<EventId> const& result,
                             std::optional<std::string> const& note);
        void ReleaseTaskClaim(thallium::request const&,
                              ClientId,
                              std::string const& chronicle,
                              std::string const& task,
                              uint64_t number);
        void ListTaskClaims(thallium::request const&, ClientId, TaskClaimQuery const&);
        // One pass of the lease timer: each expired hold is released, and
        // each client record with no holds left whose lease ran out is
        // removed, through Execute as a release or disconnect would be.
        void ExpireLeases();
        // The timer thread runs ExpireLeases at the earliest deadline, and
        // at least every `tick`. Stopped by StopLeaseTimer, ShutdownServices
        // or the destructor; it is not started again.
        void StartLeaseTimer(std::chrono::milliseconds tick = std::chrono::seconds(1));
        void StopLeaseTimer();
        int StartServices(RPCProviderConf const&, std::shared_ptr<KeeperRegistry>);
        int StartOwnedServices(RPCProviderConf const&,
                               std::shared_ptr<KeeperRegistry>,
                               std::shared_ptr<thallium::engine> const&);
        void releaseOwnedServices(); // Charged worker, after actual native handler fence.
        // Sets the registry and gives it the catalog and the handler for the
        // destroys graphers report finished. StartServices calls it; the
        // visor calls it before the registry service starts, so a grapher
        // that registers first has its group stored.
        void bindRegistry(std::shared_ptr<KeeperRegistry>);
        // The handler: deletes each reported pending_destroys row of the
        // group under operationMutex, and the name with the last one when its
        // destroy is Confirmed. CL_SUCCESS once every
        // delete has committed (a row already gone counts), else
        // CL_ERR_UNKNOWN or CL_ERR_DEADLINE_EXCEEDED; the rows that did go
        // are gone from the registry too.
        int FinishReportedDestroys(RecordingGroupId, std::vector<FinishedDestroy> const&, rpc::RpcDeadline const&);
        bool quiesce(rpc::RpcDeadline const&);
        void Dispatch(thallium::request const&,
                      VisorControlAction,
                      ClientId,
                      std::string const& chronicle = {},
                      std::string const& story = {},
                      uint32_t account = 0,
                      uint32_t protocol = 3);
        std::shared_ptr<VisorControlReply> Invoke(VisorControlAction,
                                                  ClientId,
                                                  std::string const& chronicle = {},
                                                  std::string const& story = {},
                                                  uint32_t account = 0);
        // `arrival` is the request's number from arrive(), or 0 for a call
        // that is not ordered.
        std::shared_ptr<VisorControlReply> Execute(VisorControlAction,
                                                   ClientId,
                                                   std::string const&,
                                                   std::string const&,
                                                   uint32_t,
                                                   uint32_t,
                                                   rpc::RpcDeadline const&,
                                                   uint64_t arrival = 0);
        // A client's create, acquire, release and destroy of one name run in
        // the order they were admitted. A request numbered when it is admitted
        // (under admissionMutex) that gets operationMutex after a later request
        // of the same client on the same name, or after the client's later
        // disconnect, has run does nothing and answers
        // CL_ERR_OUTCOME_UNCONFIRMED. The client gave up on it before it sent
        // the later request, which settles the outcome; without this an
        // acquire that waited behind a slow call could run after the client's
        // retried release had been answered "not acquired". arrive() returns
        // 0 for the other calls. Each arrive() is matched by one depart(); an
        // entry lives only while a request on its name is queued.
        using RequestKey = std::tuple<ClientId, std::string, std::string>;
        uint64_t arrive(VisorControlAction, ClientId, std::string const& chronicle, std::string const& story);
        void depart(VisorControlAction, ClientId, std::string const& chronicle, std::string const& story);
        struct ArrivalEntry
        {
            std::size_t queued = 0;
            uint64_t lastRun = 0;
        };
        std::mutex arrivalMutex;
        uint64_t arrivals = 0;
        std::map<RequestKey, ArrivalEntry> arrivalEntries;
        std::atomic<bool> shuttingDown{false};
        std::atomic<std::size_t> incomingRequests{0};
        std::atomic<std::size_t> taskClaimRequests{0};
        std::shared_ptr<KeeperRegistry> registry;
        std::shared_ptr<thallium::engine> engine;
        ClientPortalService* provider = nullptr;
        std::shared_ptr<ClientPortalService> ownedProvider;
        std::shared_ptr<VisorCatalogStore> catalog;
        std::atomic<bool> catalogLoaded{false};
        // The lease length stored with each acquisition (acquisition_lease_secs).
        uint32_t leaseSecs = 300;
        VisorLeaseTable leases;
        uint32_t taskClaimMaxSecs = 604800;
        std::function<uint64_t()> taskClock;
        // For tests: runs in ExpireLeases after the expired entries are
        // listed and before the first of them is handled.
        std::function<void()> afterLeaseScan;
        ClientRegistryManager clients;
        ChronicleMetaDirectory directory;
        std::mutex operationMutex;
        // Client requests waiting in Execute for operationMutex; the lease
        // timer runs no expiry while one waits.
        std::atomic<int> requestsWaiting{0};
        std::timed_mutex admissionMutex;
        std::mutex timerMutex;
        std::condition_variable timerWake;
        bool timerStopped = false;
        std::thread leaseTimer;
    };
    VisorClientPortal();
    explicit VisorClientPortal(std::shared_ptr<VisorCatalogStore>);
    ~VisorClientPortal();
    int LoadCatalog(CatalogSnapshot& loaded);
    int StartServices(RPCProviderConf const&, std::shared_ptr<KeeperRegistry>);
    void ShutdownServices();
    int ClientConnect(uint32_t, ClientId&, uint64_t&);
    int ClientDisconnect(ClientId const&);
    int CreateChronicle(ClientId const&, ChronicleName const&);
    int DestroyChronicle(ClientId const&, ChronicleName const&);
    int DestroyStory(ClientId const&, std::string const&, std::string const&);
    AcquireStoryResponseMsg AcquireStory(ClientId const&, std::string const&, std::string const&);
    AcquireStoryResponseMsg AcquireExistingStory(ClientId const&, std::string const&, std::string const&);
    int ReleaseStory(ClientId const&, std::string const&, std::string const&);
    RenewAcquisitionsResponseMsg RenewAcquisitions(ClientId const&, std::vector<StoryId> const&);
    int ShowChronicles(ClientId const&, std::vector<std::string>&);
    int ShowStories(ClientId const&, std::string const&, std::vector<std::string>&);
    std::shared_ptr<Core> core() const { return core_; }

private:
    std::shared_ptr<Core> core_;
};
} // namespace chronolog
#endif
