#ifndef KEEPER_REGISTRY_H
#define KEEPER_REGISTRY_H

#include <chrono>
#include <cstdint>
#include <ctime>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <thallium.hpp>

#include "chronolog_types.h"
#include "KeeperIdCard.h"
#include "KeeperStatsMsg.h"
#include "KeeperRegistrationMsg.h"
#include "GrapherIdCard.h"
#include "GrapherRegistrationMsg.h"
#include "GrapherStatsMsg.h"
#include "PlayerIdCard.h"
#include "PlayerRegistrationMsg.h"
#include "PlayerStatsMsg.h"
#include "ConfigurationBlocks.h"
#include "VisorCatalogStore.h"
#include <RpcPolicy.h>
#include <VisorAdminRuntime.h>
#include <memory>
#include <atomic>

namespace chronolog
{

struct RegistryConfiguration
{
    std::string REGISTRY_SERVICE_PROTOCOL;
    std::string REGISTRY_SERVICE_IP;
    std::string REGISTRY_SERVICE_PORT;
    uint16_t REGISTRY_SERVICE_PROVIDER_ID;
    uint16_t SERVICE_THREAD_COUNT;
};

class DataStoreAdminClient;

class KeeperRegistryService;

class KeeperProcessEntry
{
public:
    KeeperProcessEntry(KeeperIdCard const& keeper_id_card, ServiceId const& admin_service_id)
        : idCard(keeper_id_card)
        , adminServiceId(admin_service_id)
        , keeperAdminClient(nullptr)
        , active(false)
        , lastStatsTime(0)
        , activeStoryCount(0)
    {
        idCardString += idCard;
    }

    KeeperProcessEntry(KeeperProcessEntry const& other) = default;
    ~KeeperProcessEntry() = default; // Shared descriptors retain in-flight admin work.

    KeeperIdCard idCard;
    ServiceId adminServiceId;
    std::string idCardString;
    std::shared_ptr<DataStoreAdminClient> keeperAdminClient;
    bool active;
    uint64_t lastStatsTime;
    uint32_t activeStoryCount;
    std::list<std::pair<std::time_t, std::shared_ptr<DataStoreAdminClient>>> delayedExitClients;
};

class GrapherProcessEntry
{
public:
    GrapherProcessEntry(GrapherIdCard const& id_card, ServiceId const& admin_service_id)
        : idCard(id_card)
        , adminServiceId(admin_service_id)
        , adminClient(nullptr)
        , active(false)
        , lastStatsTime(0)
        , activeStoryCount(0)
    {
        idCardString += idCard;
    }

    GrapherProcessEntry(GrapherProcessEntry const& other) = default;
    ~GrapherProcessEntry() = default; // Shared descriptors retain in-flight admin work.

    GrapherIdCard idCard;
    ServiceId adminServiceId;
    std::string idCardString;
    std::shared_ptr<DataStoreAdminClient> adminClient;
    bool active;
    uint64_t lastStatsTime;
    uint32_t activeStoryCount;
    std::list<std::pair<std::time_t, std::shared_ptr<DataStoreAdminClient>>> delayedExitGrapherClients;
};


class PlayerProcessEntry
{
public:
    PlayerProcessEntry(PlayerIdCard const& id_card, ServiceId const& admin_service_id)
        : idCard(id_card)
        , adminServiceId(admin_service_id)
        , adminClient(nullptr)
        , active(false)
        , lastStatsTime(0)
    {
        idCardString += idCard;
    }

    PlayerProcessEntry(PlayerProcessEntry const& other) = default;
    ~PlayerProcessEntry() = default; // Shared descriptors retain in-flight admin work.

    PlayerIdCard idCard;
    ServiceId adminServiceId;
    std::string idCardString;
    std::shared_ptr<DataStoreAdminClient> adminClient;
    bool active;
    uint64_t lastStatsTime;
    uint32_t activeStoryCount;
    std::list<std::pair<std::time_t, std::shared_ptr<DataStoreAdminClient>>> delayedExitPlayerClients;
};


class RecordingGroup
{
public:
    RecordingGroup(RecordingGroupId group_id,
                   std::shared_ptr<GrapherProcessEntry> grapher_ptr = nullptr,
                   std::shared_ptr<PlayerProcessEntry> player_ptr = nullptr)
        : groupId(group_id)
        , activeKeeperCount(0)
        , grapherProcess(std::move(grapher_ptr))
        , playerProcess(std::move(player_ptr))
    {}

    RecordingGroup(RecordingGroup const& other) = default;
    ~RecordingGroup() = default;

    bool isActive() const;
    void startDelayedGrapherExit(GrapherProcessEntry&, std::time_t);
    void clearDelayedExitGrapher(GrapherProcessEntry&, std::time_t);
    void startDelayedKeeperExit(KeeperProcessEntry&, std::time_t);
    void clearDelayedExitKeeper(KeeperProcessEntry&, std::time_t);
    void startDelayedPlayerExit(PlayerProcessEntry&, std::time_t);
    void clearDelayedExitPlayer(PlayerProcessEntry&, std::time_t);

    std::vector<KeeperIdCard>& getActiveKeepers(std::vector<KeeperIdCard>& keeper_id_cards);

    RecordingGroupId groupId;
    size_t activeKeeperCount;
    std::shared_ptr<GrapherProcessEntry> grapherProcess;
    std::shared_ptr<PlayerProcessEntry> playerProcess;
    std::map<std::pair<uint32_t, uint16_t>, KeeperProcessEntry> keeperProcesses;
};

class KeeperRegistry: public std::enable_shared_from_this<KeeperRegistry>
{
    enum RegistryState
    {
        UNKNOWN = 0,
        INITIALIZED = 1,  // RegistryService is initialized, no active keepers
        RUNNING = 2,      // RegistryService and active Keepers
        SHUTTING_DOWN = 3 // Shutting down services
    };

public:
    static std::shared_ptr<KeeperRegistry> Create(RpcTimeoutPolicy const& policy = {},
                                                  std::size_t control_capacity = 32);

    static std::shared_ptr<KeeperRegistry> CreateOwned(RpcTimeoutPolicy const&,
                                                       std::shared_ptr<rpc::RpcRuntime> const& actualC32);
    int InitializeOwnedRegistryService(std::shared_ptr<thallium::engine> const& engine,
                                       std::shared_ptr<thallium::engine> const& sendingEngine,
                                       uint16_t provider,
                                       size_t delayedExit);
    void releaseOwnedAdminDescriptors();
    void releaseOwnedRegistryService(); // Charged worker, after native handler fence.
    void quiescePublic() noexcept
    {
        publicClosed.store(true, std::memory_order_release);
        registryState.store(SHUTTING_DOWN, std::memory_order_release);
    }
    bool quiescePublic(rpc::RpcDeadline const&);
    bool noRecordedDependencies(rpc::RpcDeadline const&);

    ~KeeperRegistry();

    std::shared_ptr<VisorAdminRuntime> adminOwner() const { return adminRuntime; }

    bool is_initialized() const { return (INITIALIZED == registryState); }

    bool is_running() const { return !publicClosed.load(std::memory_order_acquire) && RUNNING == registryState; }

    bool is_shutting_down() const
    {
        return publicClosed.load(std::memory_order_acquire) || SHUTTING_DOWN == registryState;
    }

    int InitializeRegistryService(RPCProviderConf const&, size_t delayed_exit_secs);

    int ShutdownRegistryService();
    int ShutdownRegistryService(rpc::RpcDeadline const& deadline);
    bool dependenciesUnregistered(rpc::RpcDeadline const& deadline);

    int registerKeeperProcess(KeeperRegistrationMsg const& keeper_reg_msg);
    int unregisterKeeperProcess(KeeperIdCard const& keeper_id_card);

    // before_start, when given, runs once with the story's recording group
    // before a start is sent or before an answer about a recording that
    // exists already (its roster, or CL_ERR_OUTCOME_UNCONFIRMED while it is
    // not settled), outside the registry lock; a status other than
    // CL_SUCCESS is returned as a local rejection with no start sent (a stop
    // this call sent again to a Closing recording has gone out). The portal
    // commits the acquisition there.
    int notifyRecordingGroupOfStoryRecordingStart(ChronicleName const&,
                                                  StoryName const&,
                                                  StoryId const&,
                                                  std::vector<KeeperIdCard>&,
                                                  ServiceId&,
                                                  rpc::RpcDeadline const* = nullptr,
                                                  bool* locally_rejected_before_setup = nullptr,
                                                  std::function<int(RecordingGroupId)> const& before_start = {},
                                                  StoryIncarnation const& incarnation = {});
    int notifyRecordingGroupOfStoryRecordingStop(StoryId const&, rpc::RpcDeadline const* = nullptr);
    // Sends the stop of a Closing recording to its stopTargets and, once each
    // confirms, removes it from activeStories. CL_SUCCESS or the first failure.
    int resendStops(std::shared_ptr<StoryRecording> const&, rpc::RpcDeadline const&);

    // The recording groups a destroy has to reach that have no registered
    // grapher when it starts: every group the catalog knows (recording_groups)
    // and every group a grapher registered for in this run. unstored are
    // those of them the catalog does not know yet.
    struct DestroyGroups
    {
        std::vector<RecordingGroupId> unregistered;
        std::vector<RecordingGroupId> unstored;
    };
    // Runs without registryLock before a destroy is sent: stores the unstored
    // groups, commits the destroy_pending flag and a pending_destroys row for
    // each unregistered group, and returns those rows. The
    // registry keeps them and sends each to its group's grapher when that
    // grapher registers.
    using DestroyCommit = std::function<int(DestroyGroups const&, std::vector<CatalogPendingDestroy>&)>;

    // Broadcast destroy_story to every active Grapher in the registry.
    // A story may have been recorded by several recording groups over its
    // lifetime: an acquire picks the group from the story id and the active
    // groups, so the story moves when a group joins or leaves, and archives
    // written before #706 came from a group drawn at random at every acquire.
    // HDF5 files for the same story can therefore live on Graphers other than
    // the one currently recording it. Each Grapher filters by filename and
    // no-ops on stories it never saw.
    int notifyAllGraphersOfStoryDestruction(ChronicleName const&,
                                            StoryName const&,
                                            StoryId const&,
                                            rpc::RpcDeadline const* = nullptr,
                                            DestroyCommit const& before_send = {});

    // Broadcast destroy_chronicle to every active Grapher in the registry.
    // Both return CL_ERR_OUTCOME_UNCONFIRMED for a destroy that was sent and
    // that some grapher did not confirm, whatever it answered, and keep it
    // pending to be sent again.
    // before_send runs without registryLock once the destroy is marked in
    // flight and its slots are reserved, before anything is sent; the portal
    // commits the catalog's destroy_pending flag there. When it fails, the
    // marker is put back as it was, nothing is sent, and its status is
    // returned.
    int notifyAllGraphersOfChronicleDestruction(ChronicleName const&,
                                                rpc::RpcDeadline const* = nullptr,
                                                DestroyCommit const& before_send = {});

    // Destroys that a grapher had not confirmed when the visor stopped, from
    // the catalog's destroy_pending flags. Each is kept as
    // a destroy that ended unconfirmed, so the next destroy, create or acquire
    // of the name sends it again. Also takes the catalog's recording groups
    // and pending_destroys rows; each row is sent again when its group's
    // grapher registers. Called before the registry service starts.
    void restoreUnconfirmedDestructions(CatalogSnapshot const&);
    void restoreUnconfirmedChronicleDestruction(ChronicleName const&);
    void restoreUnconfirmedStoryDestruction(ChronicleName const&, StoryName const&, StoryId const&);

    // The stories clients held when the visor stopped, from the catalog's
    // recordings rows: each becomes an Active recording on the group in its
    // row, with the row's keepers and player as its roster and no starts, so
    // an acquire answers with that roster and the group's processes get held
    // starts when they register. A held story with no recordings row is
    // bound to the group of its acquisition rows instead (boundGroups). A
    // story with a placeholder for an unconfirmed destroy keeps it. Called
    // before the registry service starts.
    void restoreHeldRecordings(CatalogSnapshot const&);

    // Pending stops. A pending_stops row names a process
    // that may still run a story's pipeline after its last holder let it go:
    // a grapher or player by its group alone (one each, endpoint ""), a
    // keeper by its recording service. A row is deleted once that process
    // confirms the stop. No start of the story is sent to a process while it
    // has a row for the story, or while a stop of the story to it is out, so a
    // stop never reaches a pipeline that a later start opened.
    static constexpr int StopRoleGrapher = 0;
    static constexpr int StopRoleKeeper = 1;
    static constexpr int StopRolePlayer = 2;
    static std::string keeperStopEndpoint(KeeperIdCard const&);
    // The rows a release of each story's last acquisition commits with its
    // delete: every process that may run the story's pipeline. For a story
    // with a recording, the processes its starts went to, its roster's
    // keepers and the grapher, player and known keepers of its group; for a
    // held story with no roster, the grapher, player and known keepers of its
    // bound group. Under registryLock, no store call.
    std::vector<CatalogPendingStop> stopRowsFor(std::vector<StoryId> const&);
    // The rows a release committed, for stories no client holds any more.
    void keepStopRows(std::vector<CatalogPendingStop> const&);
    // The catalog's pending_stops rows, before the registry service starts.
    // No process is registered yet, so none is sent here: each goes to its
    // process when it registers, before that process's held starts.
    void restorePendingStops(CatalogSnapshot const&);

    // A destroy of `chronicle`, or of `story` in it, that a grapher did not
    // confirm is sent again, as an unconfirmed stop is: the next create or
    // acquire of the name calls this first. CL_SUCCESS with chronicleDestroyed
    // or storyDestroyed set means every grapher has now confirmed it, and the
    // caller removes the name from the directory; CL_SUCCESS with neither set
    // means no destroy was pending. Any failure leaves the destroy pending and
    // returns CL_ERR_OUTCOME_UNCONFIRMED, or CL_ERR_DEADLINE_EXCEEDED when it
    // could not take the registry lock, before it looked for a pending destroy.
    // chronicle_send or story_send goes with the destroy sent again, as
    // before_send does.
    int finishUnconfirmedDestruction(ChronicleName const&,
                                     StoryName const&,
                                     rpc::RpcDeadline const&,
                                     bool& chronicleDestroyed,
                                     bool& storyDestroyed,
                                     DestroyCommit const& chronicle_send = {},
                                     DestroyCommit const& story_send = {});

    // The portal's side of pending destroys. The catalog stores the groups
    // graphers register for, including those registered before this call.
    // The handler deletes the pending_destroys rows a grapher reported
    // finished, under the portal's operationMutex, and returns CL_SUCCESS
    // once every delete has committed (a row already gone counts). It runs on
    // an RpcRuntime worker, never on the stats handler's ULT.
    using FinishedDestroyHandler =
            std::function<int(RecordingGroupId, std::vector<FinishedDestroy> const&, rpc::RpcDeadline const&)>;
    void attachCatalog(std::shared_ptr<VisorCatalogStore> const&, FinishedDestroyHandler);
    // The story has a pending_destroys row left, for any group.
    bool hasPendingDestroys(StoryId);
    bool matchesPendingDestroy(RecordingGroupId, FinishedDestroy const&);
    // Drops the rows the handler deleted.
    void forgetPendingDestroys(RecordingGroupId, std::vector<StoryId> const&);

    int registerGrapherProcess(GrapherRegistrationMsg const& reg_msg);
    int unregisterGrapherProcess(GrapherIdCard const& id_card);

    int registerPlayerProcess(PlayerRegistrationMsg const& reg_msg);
    int unregisterPlayerProcess(PlayerIdCard const& id_card);

    // The answers to the three stats messages, which also record the stats:
    // CL_SUCCESS; CL_ERR_NOT_REGISTERED for a process the registry does not
    // know, such as after a visor restart, which then registers again; and
    // CL_ERR_UNKNOWN while the visor is shutting down (the SIGTERM grace of
    // --restart-visor), when it still knows the process.
    // A grapher's finished_destroys delete its group's pending_destroys rows,
    // but only rows this registration of the grapher was sent a destroy for,
    // and answered CL_SUCCESS: an entry that finished before is an older
    // destroy of the same story. The answer is CL_SUCCESS only once those
    // deletes have committed, else CL_ERR_UNKNOWN, so the grapher keeps its
    // list and sends it again.
    int answerKeeperStats(KeeperStatsMsg const& stats);
    int answerGrapherStats(GrapherStatsMsg const& stats);
    int answerPlayerStats(PlayerStatsMsg const& stats);

private:
    friend struct KeeperRegistryTestAccess;
    explicit KeeperRegistry(RpcTimeoutPolicy const&,
                            std::size_t control_capacity,
                            std::shared_ptr<AdminLookup> lookup = {},
                            std::shared_ptr<rpc::RpcRuntime> actual = {});
    KeeperRegistry(KeeperRegistry const&) = delete; //disable copying
    KeeperRegistry& operator=(KeeperRegistry const&) = delete;

    std::atomic<RegistryState> registryState;
    std::atomic<bool> publicClosed{false}; // Irreversible despite an older in-flight registration commit.
    int shutdownStatus = CL_SUCCESS;
    bool shutdownPrepared = false;
    std::vector<std::shared_ptr<DataStoreAdminClient>> shutdownKeepers;
    std::vector<std::shared_ptr<DataStoreAdminClient>> shutdownDependencies;
    std::shared_ptr<VisorAdminRuntime> adminRuntime;
    uint64_t nextGeneration = 0;
    // Chronicles whose destroy was sent to the graphers and not yet confirmed
    // by all of them: true while a destroy is in flight, false once one ended
    // unconfirmed (finishUnconfirmedDestruction sends it again).
    std::map<std::string, bool> chronicleDestructions;
    std::mutex registryLock;
    std::shared_ptr<thallium::engine> registryEngine;
    KeeperRegistryService* keeperRegistryService;
    std::shared_ptr<KeeperRegistryService> ownedProvider;
    bool nativeOwned = false;
    std::string dataStoreAdminServiceProtocol;
    size_t delayedDataAdminExitSeconds;

    std::map<RecordingGroupId, RecordingGroup> recordingGroups;
    std::vector<RecordingGroup*> activeGroups;
    std::map<StoryId, std::shared_ptr<StoryRecording>> activeStories;
    // Under registryLock: true when `group` is registered and
    // RecordingGroup::isActive (an active grapher and at least one active
    // keeper), as an acquire of a new story requires.
    bool groupCanRecord(RecordingGroupId group) const;
    // Stories clients held when the visor stopped with no stored roster (a
    // first acquire answered CL_ERR_OUTCOME_UNCONFIRMED, or a crash before the
    // roster was written), by the group their acquisition rows name. A fresh
    // start of such a story goes to that group, never the hash's, until its
    // last holder releases it. Under registryLock.
    std::map<StoryId, RecordingGroupId> boundGroups;

    // Pending destroys, as committed in the catalog: one
    // row per story and group whose grapher was not registered when the
    // destroy ran. Each is sent as destroy_story when that grapher registers,
    // and again after each stats message of that grapher while no send to it
    // was answered CL_SUCCESS. `sent` is the latest destroy_story to the
    // story on that grapher: a resend, or a direct destroy of the story sent
    // while the grapher is registered. A direct chronicle destroy is not one:
    // the grapher reports only the stories it still had a pipeline for.
    // Under registryLock.
    struct DestroySend
    {
        explicit DestroySend(std::shared_ptr<DataStoreAdminClient> c)
            : client(std::move(c))
        {}
        std::shared_ptr<DataStoreAdminClient> const client;
        // Set without a lock once the send returned (done), and before that
        // when the grapher answered CL_SUCCESS (confirmed).
        std::atomic<bool> done{false};
        std::atomic<bool> confirmed{false};
        // The grapher reported the story while the send was unanswered, and
        // that report was taken: it may have been this send's own, so the row
        // is sent again once this send is answered. Under registryLock.
        bool reportTaken = false;
    };
    struct PendingDestroy
    {
        std::string chronicle, story;
        std::string request;
        std::shared_ptr<DestroySend> sent;
        // Queued waves that hold the row and have not reserved its send.
        int queuedWaves = 0;
    };
    // Under registryLock: no wave holds the row, and its latest send did not
    // go to `client`, or was answered other than CL_SUCCESS, or had a report
    // taken while it was out.
    static bool needsSend(PendingDestroy const&, std::shared_ptr<DataStoreAdminClient> const& client);
    std::map<std::pair<StoryId, RecordingGroupId>, PendingDestroy> pendingDestroys;
    // The groups in the catalog's recording_groups. Under registryLock.
    std::set<RecordingGroupId> knownGroups;
    std::shared_ptr<VisorCatalogStore> catalog;
    FinishedDestroyHandler finishedDestroyHandler;
    // Under registryLock.
    DestroyGroups destroyGroups() const;
    // Under registryLock: keeps the rows the portal committed, and queues
    // those whose grapher registered after the destroy listed the groups.
    void addPendingDestroys(std::vector<CatalogPendingDestroy> const&);
    // Under registryLock: the worker stores the group, unless it is known.
    void storeGroup(RecordingGroupId);

    // Pending stops, as committed in the catalog (or kept in memory only
    // when no catalog is attached). Under registryLock.
    using StopKey = std::tuple<StoryId, RecordingGroupId, int, std::string>;
    static StopKey stopKey(CatalogPendingStop const&);
    static CatalogPendingStop stopRow(StopKey const&);
    struct PendingStop
    {
        // Queued waves that hold the row and have not sent it.
        int queuedWaves = 0;
    };
    std::map<StopKey, PendingStop> pendingStops;
    // One stop sent for a row; set without a lock once it returned (done),
    // and before that when the process answered CL_SUCCESS (confirmed).
    struct StopSend
    {
        std::atomic<bool> done{false};
        std::atomic<bool> confirmed{false};
    };
    // Stops sent for rows and not yet seen done. Under registryLock.
    std::vector<std::pair<StopKey, std::shared_ptr<StopSend>>> stopSends;
    // Under registryLock: the admin client of the registered process a row
    // names, or none.
    std::shared_ptr<DataStoreAdminClient> stopClient(StopKey const&) const;
    // Under registryLock: a stop sent for one of the story's rows (of
    // `group` when given) has not returned.
    bool stopOut(StoryId, std::optional<RecordingGroupId> group = std::nullopt);
    // Under registryLock: a start of the row's story sent to the process the
    // row names has not returned.
    bool startOut(StopKey const&) const;
    // Under registryLock: drops the sends that have returned. A send is
    // recorded only once its slot is reserved and it is about to be
    // submitted, and its AdminWork's completion marks it done before that
    // slot is given back, so at most rpc_slots records are not done. Each
    // scan of stopSends prunes first, and only sendHeldWaves and
    // sendStoryStops add to it, each under one hold of the lock after a
    // prune; a slot freed after that prune can be taken by a new record
    // while the done one is still listed, so stopSends holds at most
    // 2 x rpc_slots.
    void pruneStopSends();
    // Under registryLock: the story has a row for a registered process of
    // `group`, or a stop of it to that group is out.
    bool stopsOwed(StoryId, RecordingGroupId);
    // Without registryLock: sends the stop of each of the story's rows whose
    // process is registered, waits for each, and deletes the rows of those
    // that confirmed. CL_SUCCESS once no row is left for a registered process.
    int sendStoryStops(StoryId, rpc::RpcDeadline const&);
    // Without registryLock: deletes the rows from the catalog, then from
    // memory, and ends a Closing recording left with none. Returns how many
    // could not be deleted; those stay and are sent again.
    std::size_t deleteStopRows(std::vector<StopKey> const&);
    // Under registryLock: erases the story's recording if it is Closing, its
    // rows were kept, no start is out and no row is left for its processes.
    void closeStopped(StoryId);
    // Without registryLock: commits a row for each of the recording's clients
    // at `indexes` that has none. CL_SUCCESS, or CL_ERR_UNKNOWN when the
    // commit failed and nothing was added.
    int storeStopRows(std::shared_ptr<StoryRecording> const&, std::vector<std::size_t> const& indexes);

    // Held starts: start_story_recording for each Active recording of a
    // group, sent to its grapher, keepers and player when one registers. A
    // registration only queues them and replies; a worker thread sends them
    // in waves, so a group with more held stories than free slots does not
    // hold the registration past the process's attempt_ms. Each start joins
    // its recording under the lock before it is sent, so a later stop waits
    // for it and also reaches the process.
    enum class HeldRole
    {
        Grapher,
        Keeper,
        Player
    };
    // Counts a registering process's held stories as their starts settle, or
    // are given up, and logs the result after the last one.
    struct HeldTally;
    // The queue and the state the worker shares with the starts' callbacks;
    // it can outlive the registry.
    struct HeldStartQueue;
    // The held stories still to start on one registered process.
    struct HeldWave
    {
        HeldRole role;
        RecordingGroupId group;
        std::pair<uint32_t, uint16_t> endpoint; // a keeper's recording service
        std::shared_ptr<DataStoreAdminClient> client;
        std::vector<std::shared_ptr<StoryRecording>> waiting;
        std::shared_ptr<HeldTally> tally;
        std::string name;
        std::chrono::steady_clock::time_point queued;
        // A grapher's pending destroys, sent before any of its held starts.
        std::vector<std::pair<StoryId, RecordingGroupId>> destroys;
        // The process's pending stops, sent after the destroys. Its held
        // starts wait until every one has returned and the rows of those it
        // confirmed are deleted; a story whose row is left gets no start.
        std::vector<StopKey> stops;
        std::vector<std::pair<StopKey, std::shared_ptr<StopSend>>> stopsOut;
        // The endpoint a row names this process by: a keeper's recording
        // service, "" for a grapher or player.
        std::string stopEndpoint;
    };
    struct HeldStart
    {
        std::shared_ptr<StoryRecording> recording;
        std::shared_ptr<DataStoreAdminClient> client;
        std::shared_ptr<AdminCompletion> completion;
        rpc::RpcReservation reservation;
        AdminAction action;
        std::vector<ServiceId> roster; // StartPlayer: the story's keepers
        std::shared_ptr<HeldTally> tally;
    };
    std::shared_ptr<HeldStartQueue> heldQueue;
    std::thread heldWorker;
    // Under registryLock: queues the Active recordings of `group` for a
    // process that just registered, and starts the worker if needed. A
    // grapher's wave also carries its group's pending destroys.
    void queueHeldStarts(HeldRole,
                         RecordingGroupId,
                         std::pair<uint32_t, uint16_t> endpoint,
                         std::shared_ptr<DataStoreAdminClient> const&,
                         std::string name);
    void queueWave(HeldWave);
    // Under registryLock: the wave gives up the rows it still holds.
    void releaseDestroys(HeldWave const&);
    void releaseStops(HeldWave const&);
    // Under registryLock: the role a wave's process has in a stop row, and
    // whether the row names that process.
    static int stopRole(HeldRole);
    static bool namesProcess(StopKey const&, HeldWave const&);
    // Under registryLock: after a stats message of a registered process,
    // queues a wave for its rows that no wave holds and no stop is out for.
    void queueStopResend(HeldRole,
                         RecordingGroupId,
                         std::pair<uint32_t, uint16_t> endpoint,
                         std::shared_ptr<DataStoreAdminClient> const&,
                         std::string stopEndpoint,
                         std::string name);
    static void runHeldStarts(std::shared_ptr<HeldStartQueue>, std::weak_ptr<KeeperRegistry>);
    // One pass of the worker: a wave for each queued process, sent without
    // registryLock. Waves that are done or given up are removed.
    void sendHeldWaves(std::vector<HeldWave>&);
    // Under registryLock: the process is still registered with the admin
    // client the wave was queued with.
    bool stillRegistered(HeldWave const&) const;
    // Under registryLock: reserves an admin slot for as many of wave.waiting
    // as the held-start budget and the free slots allow, adds each start to
    // its recording and moves those recordings out of waiting.
    std::vector<HeldStart> reserveHeldStarts(HeldWave&);
    void startHeldStories(std::vector<HeldStart>);
    // Under registryLock: how many held starts and destroys may be in flight.
    std::size_t heldBudget() const;
    // Under registryLock: reserves a slot for as many of wave.destroys as the
    // budget and the free slots allow, as reserveHeldStarts does, and records
    // each send on its row. A row deleted meanwhile is skipped.
    struct HeldDestroy
    {
        AdminArguments args;
        std::shared_ptr<DataStoreAdminClient> client;
        std::shared_ptr<AdminCompletion> completion;
        rpc::RpcReservation reservation;
    };
    std::vector<HeldDestroy> reserveHeldDestroys(HeldWave&);
    // Under registryLock: the same for wave.stops, recording each send in
    // wave.stopsOut and stopSends. A row deleted meanwhile is dropped; one
    // whose story has a start out to the process waits for a later pass.
    std::vector<HeldDestroy> reserveHeldStops(HeldWave&);
    // Submits the destroys or stops reserved, without waiting.
    void sendHeldDestroys(std::vector<HeldDestroy>);
    // The worker's half of storeGroup: commits each group, then knows it.
    // Returns the groups whose commit failed; the worker tries them again.
    std::vector<RecordingGroupId> commitGroups(std::vector<RecordingGroupId> const&);
};
} // namespace chronolog

#endif
