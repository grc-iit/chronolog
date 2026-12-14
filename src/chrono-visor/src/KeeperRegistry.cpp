#include <iostream>
#include <thread>
#include <algorithm>
#include <condition_variable>
#include <deque>
#include <limits>
#include <optional>
#include <random>
#include <ctime>
#include <cstdlib>
#include <unistd.h>
#include <thallium.hpp>

#include <KeeperRegistry.h>
#include <StoryGroupSelection.h>
#include <VisorCatalogStore.h>
#include <KeeperRegistryService.h>
#include <DataStoreAdminClient.h>
#include <chrono_monitor.h>
#include <ConfigurationBlocks.h>

/////////////////////////

namespace tl = thallium;
namespace chl = chronolog;

namespace chronolog
{

int KeeperRegistry::InitializeRegistryService(chl::RPCProviderConf const& VISOR_KEEPER_REGISTRY_SERVICE_CONF,
                                              size_t DELAYED_DATA_ADMIN_EXIT_IN_SECS)
{
    int status = chronolog::CL_ERR_UNKNOWN;
    std::lock_guard<std::mutex> lock(registryLock);

    if(registryState != UNKNOWN)
    {
        return chronolog::CL_SUCCESS;
    }

    try
    {
        // initialise thalium engine for KeeperRegistryService
        std::string KEEPER_REGISTRY_SERVICE_NA_STRING = VISOR_KEEPER_REGISTRY_SERVICE_CONF.PROTO_CONF + "://" +
                                                        VISOR_KEEPER_REGISTRY_SERVICE_CONF.IP + ":" +
                                                        std::to_string(VISOR_KEEPER_REGISTRY_SERVICE_CONF.BASE_PORT);

        uint16_t provider_id = VISOR_KEEPER_REGISTRY_SERVICE_CONF.SERVICE_PROVIDER_ID;
        margo_instance_id margo_id = margo_init(KEEPER_REGISTRY_SERVICE_NA_STRING.c_str(), MARGO_SERVER_MODE, 1, 2);

        if(MARGO_INSTANCE_NULL == margo_id)
        {
            LOG_CRITICAL("[ChronoProcessRegistry] Failed to initialize margo_instance");
            return -1;
        }
        LOG_INFO("[ChronoProcessRegistry] margo_instance initialized with NA_STRING {}",
                 KEEPER_REGISTRY_SERVICE_NA_STRING);

        registryEngine = std::make_shared<tl::engine>(margo_id);
        auto sendingAddress =
                VISOR_KEEPER_REGISTRY_SERVICE_CONF.PROTO_CONF + "://" + VISOR_KEEPER_REGISTRY_SERVICE_CONF.IP;
        auto sendingMid = margo_init(sendingAddress.c_str(), MARGO_CLIENT_MODE, 1, 1);
        if(sendingMid == MARGO_INSTANCE_NULL)
        {
            LOG_ERROR("[ChronoProcessRegistry] Failed to initialize the sending engine");
            registryEngine->finalize();
            registryEngine.reset();
            return CL_ERR_UNKNOWN;
        }
        // The engine takes margo_init's reference, so the last engine or
        // descriptor released after finalize() frees the instance. Without
        // it nothing releases that reference and the instance is never freed.
        adminRuntime->engine = std::make_shared<tl::engine>(sendingMid, true);
        adminRuntime->initializeRpcDefinitions();

        std::stringstream ss;
        ss << registryEngine->self();
        LOG_INFO("[ChronoProcessRegistry] Starting RegistryService at {} provider id: {}", ss.str(), provider_id);

        keeperRegistryService = KeeperRegistryService::CreateKeeperRegistryService(*registryEngine, provider_id, *this);

        delayedDataAdminExitSeconds = DELAYED_DATA_ADMIN_EXIT_IN_SECS;

        // Kun: This protocol will be used to create dataStoreAdminClient for both Keeper and Grapher.
        // Since they share the same Thallium engine, we have to use the same protocol for both.
        // This is a temporary solution until we have a better way to handle this.
        // Currently, it is protected by the deployment script that ensures the same protocol is used for both.
        // TODO (Kun): add DataStoreAdminService section to the configuration of ChronoVisor and make sure all three
        //  ends (Keeper, Grapher, and Visor) use the same protocol.
        //dataStoreAdminServiceProtocol = KEEPER_CONF.DATA_STORE_ADMIN_SERVICE_CONF.PROTO_CONF;

        registryState = INITIALIZED;
        status = chronolog::CL_SUCCESS;
    }
    catch(tl::exception const& ex)
    {
        LOG_ERROR("[ChronoProcessRegistry] Failed to start");
    }

    return status;
}

std::shared_ptr<KeeperRegistry> KeeperRegistry::Create(RpcTimeoutPolicy const& policy, std::size_t capacity)
{
    return std::shared_ptr<KeeperRegistry>(new KeeperRegistry(policy, capacity));
}

std::shared_ptr<KeeperRegistry> KeeperRegistry::CreateOwned(RpcTimeoutPolicy const& policy,
                                                            std::shared_ptr<rpc::RpcRuntime> const& actual)
{
    if(!actual)
        throw std::invalid_argument("Visor needs its actual shared C32 owner");
    return std::shared_ptr<KeeperRegistry>(new KeeperRegistry(policy, actual->capacity(), {}, actual));
}
int KeeperRegistry::InitializeOwnedRegistryService(std::shared_ptr<thallium::engine> const& engine,
                                                   std::shared_ptr<thallium::engine> const& sendingEngine,
                                                   uint16_t provider,
                                                   size_t delayedExit)
{
    if(registryEngine || !engine || !sendingEngine)
        return CL_ERR_SHUTDOWN_INCOMPLETE;
    nativeOwned = true;
    registryEngine = engine;
    adminRuntime->engine = sendingEngine;
    adminRuntime->initializeRpcDefinitions();
    delayedDataAdminExitSeconds = delayedExit;
    keeperRegistryService = KeeperRegistryService::CreateOwned(*engine, provider, *this, ownedProvider);
    RegistryState expected = UNKNOWN;
    registryState.compare_exchange_strong(expected, INITIALIZED, std::memory_order_acq_rel);
    return CL_SUCCESS; // A concurrent quiesce is never reopened.
}
void KeeperRegistry::releaseOwnedAdminDescriptors() { adminRuntime->releaseNativeDescriptors(); }
void KeeperRegistry::releaseOwnedRegistryService()
{
    ownedProvider.reset();
    keeperRegistryService = nullptr;
    registryEngine.reset();
}
struct KeeperRegistry::HeldStartQueue
{
    std::mutex mutex;
    std::condition_variable wake;
    std::deque<HeldWave> queued;
    // Recording groups to store in the catalog (storeGroup).
    std::vector<RecordingGroupId> groups;
    bool stop = false;
    // Held starts reserved and not yet returned, for every registering
    // process together: the waves stay within heldStartBudget.
    std::atomic<std::size_t> inFlight{0};
    // When a held start was last sent or last returned. A wave is given up
    // only when neither happened for control_ms: its slots are stuck.
    std::atomic<std::chrono::steady_clock::rep> lastActivity{0};
    void touch()
    {
        lastActivity.store(std::chrono::steady_clock::now().time_since_epoch().count(), std::memory_order_relaxed);
    }
};

KeeperRegistry::KeeperRegistry(RpcTimeoutPolicy const& policy,
                               std::size_t capacity,
                               std::shared_ptr<AdminLookup> lookup,
                               std::shared_ptr<rpc::RpcRuntime> actual)
    : registryState(UNKNOWN)
    , adminRuntime(std::make_shared<VisorAdminRuntime>(policy, capacity, std::move(lookup), std::move(actual)))
    , registryEngine(nullptr)
    , keeperRegistryService(nullptr)
    , delayedDataAdminExitSeconds(3)
    , heldQueue(std::make_shared<HeldStartQueue>())
{}

/////////////////

int KeeperRegistry::ShutdownRegistryService()
{
    auto entered = rpc::RpcDeadline::Clock::now();
    return ShutdownRegistryService(
            rpc::RpcDeadline::fromStart(entered, std::chrono::milliseconds(adminRuntime->policy.shutdown_ms)));
}

int KeeperRegistry::ShutdownRegistryService(rpc::RpcDeadline const& deadline)
{
    auto registryLease = shared_from_this();
    auto takeLock = [&]()
    {
        std::unique_lock<std::mutex> lock(registryLock, std::defer_lock);
        while(!deadline.expired())
        {
            if(lock.try_lock())
                return lock;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return lock;
    };
    std::vector<std::shared_ptr<DataStoreAdminClient>> keepers, dependencies;
    {
        auto lock = takeLock();
        if(!lock.owns_lock() || deadline.expired())
            return CL_ERR_SHUTDOWN_INCOMPLETE;
        registryState = SHUTTING_DOWN;
        if(!shutdownPrepared)
        {
            // Keep the exact descriptors and roster. Neither ACK1 nor elapsed
            // grace permits freeing a dependency still needed by a Keeper.
            for(auto const& item: recordingGroups)
            {
                auto const& group = item.second;
                for(auto const& entry: group.keeperProcesses)
                    if(entry.second.active)
                        shutdownKeepers.push_back(entry.second.keeperAdminClient);
                if(group.playerProcess && group.playerProcess->active)
                    shutdownDependencies.push_back(group.playerProcess->adminClient);
                if(group.grapherProcess && group.grapherProcess->active)
                    shutdownDependencies.push_back(group.grapherProcess->adminClient);
            }
            shutdownPrepared = true;
        }
        keepers = shutdownKeepers;
        dependencies = shutdownDependencies;
    }
    int aggregate = CL_SUCCESS;
    for(auto const& client: keepers)
        if(deadline.expired() || !client || client->shutdown_collection(registryLease, deadline) != CL_SUCCESS)
            aggregate = CL_ERR_SHUTDOWN_INCOMPLETE;
    {
        auto lock = takeLock();
        if(!lock.owns_lock() || deadline.expired())
            return CL_ERR_SHUTDOWN_INCOMPLETE;
        // A collection ACK says only that its join finished. The Keeper must
        // retain and archive its data before it sends matching unregister.
        for(auto const& group: recordingGroups)
            for(auto const& entry: group.second.keeperProcesses)
                if(entry.second.active)
                    aggregate = CL_ERR_SHUTDOWN_INCOMPLETE;
    }
    if(aggregate == CL_SUCCESS)
        for(auto const& client: dependencies)
            if(deadline.expired() || !client || client->shutdown_collection(registryLease, deadline) != CL_SUCCESS)
                aggregate = CL_ERR_SHUTDOWN_INCOMPLETE;
    {
        auto lock = takeLock();
        if(!lock.owns_lock() || deadline.expired())
            return CL_ERR_SHUTDOWN_INCOMPLETE;
        shutdownStatus = aggregate;
    }
    return aggregate; // Collection phase only, never a daemon-exit certificate.
}

bool KeeperRegistry::quiescePublic(rpc::RpcDeadline const& deadline)
{
    quiescePublic();
    std::unique_lock<std::mutex> lock(registryLock, std::defer_lock);
    while(!deadline.expired() && !lock.try_lock()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if(!lock.owns_lock() || deadline.expired())
        return false;
    registryState = SHUTTING_DOWN; // Observe every older registration critical section.
    return true;
}
bool KeeperRegistry::noRecordedDependencies(rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::mutex> lock(registryLock, std::defer_lock);
    while(!deadline.expired() && !lock.try_lock()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return lock.owns_lock() && !deadline.expired() && recordingGroups.empty();
}
bool KeeperRegistry::dependenciesUnregistered(rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::mutex> lock(registryLock, std::defer_lock);
    while(!deadline.expired() && !lock.try_lock()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if(!lock.owns_lock() || deadline.expired())
        return false;
    for(auto const& item: recordingGroups)
    {
        auto const& group = item.second;
        for(auto const& entry: group.keeperProcesses)
            if(entry.second.active)
                return false;
        if((group.grapherProcess && group.grapherProcess->active) ||
           (group.playerProcess && group.playerProcess->active))
            return false;
    }
    return true;
}

KeeperRegistry::~KeeperRegistry()
{
    // Destruction never starts remote work. Every admitted AdminWork owns this
    // registry, so this point cannot be reached by a Running/quarantined job.
    // Remote shutdown is explicit while a real shared owner is still alive.
    {
        std::lock_guard<std::mutex> lock(heldQueue->mutex);
        heldQueue->stop = true;
        heldQueue->queued.clear();
    }
    heldQueue->wake.notify_all();
    // The worker holds the registry only while it sends a wave, so the last
    // reference can be dropped on it; it then exits on its own.
    if(heldWorker.joinable())
    {
        if(heldWorker.get_id() == std::this_thread::get_id())
            heldWorker.detach();
        else
            heldWorker.join();
    }
    {
        std::lock_guard<std::mutex> lock(registryLock);
        registryState = SHUTTING_DOWN;
        activeGroups.clear();
        activeStories.clear();
        recordingGroups.clear();
    }
    if(!nativeOwned)
    {
        if(registryEngine)
            registryEngine->finalize();
        if(adminRuntime->engine)
        {
            adminRuntime->engine->finalize();
            adminRuntime->releaseNativeDescriptors();
        }
    }
    keeperRegistryService = nullptr;
}
/////////////////


struct KeeperRegistry::HeldTally
{
    HeldTally(size_t count, std::string processName)
        : remaining(count)
        , total(count)
        , process(std::move(processName))
    {}
    std::atomic<size_t> remaining, started{0};
    size_t const total;
    std::string const process; // "keeper <id card>", "grapher ..." or "player ..."
    // Logs, after the last start returns, how many the process confirmed, as
    // v3.4.0 did when it started them one after the other.
    void settle(size_t count, bool confirmed)
    {
        if(count == 0)
            return;
        if(confirmed)
            started.fetch_add(count, std::memory_order_relaxed);
        if(remaining.fetch_sub(count, std::memory_order_acq_rel) == count)
            LOG_INFO("[ChronoProcessRegistry] Started {} of {} held stories on {}",
                     started.load(std::memory_order_relaxed),
                     total,
                     process);
    }
    void skip(size_t count) { settle(count, false); }
};

int KeeperRegistry::registerKeeperProcess(KeeperRegistrationMsg const& keeper_reg_msg)
{

    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    std::unique_lock<std::mutex> lock(registryLock);
    //re-check state after ther lock is aquired
    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    KeeperIdCard keeper_id_card = keeper_reg_msg.getKeeperIdCard();
    ServiceId admin_service_id = keeper_reg_msg.getAdminServiceId();

    //find the group that keeper belongs to in the registry
    auto group_iter = recordingGroups.find(keeper_id_card.getGroupId());
    if(group_iter == recordingGroups.end())
    {
        auto insert_return = recordingGroups.insert(
                std::pair<RecordingGroupId, RecordingGroup>(keeper_id_card.getGroupId(),
                                                            RecordingGroup(keeper_id_card.getGroupId())));
        if(false == insert_return.second)
        {
            LOG_ERROR("[ChronoProcessRegistry] keeper registration failed to find RecordingGroup {}",
                      keeper_id_card.getGroupId());
            return chronolog::CL_ERR_UNKNOWN;
        }
        else
        {
            group_iter = insert_return.first;
        }
    }

    RecordingGroup& recording_group = (*group_iter).second;

    // unlikely but possible that the Registry still retains the record of the previous re-incarnation of hte Keeper process
    // running on the same host... check for this case and clean up the leftover record...
    auto keeper_process_iter =
            recording_group.keeperProcesses.find(keeper_id_card.getRecordingServiceId().get_service_endpoint());

    if(keeper_process_iter != recording_group.keeperProcesses.end())
    {
        // must be a case of the KeeperProcess exiting without unregistering or some unexpected break in communication...
        // start delayed destruction process for hte lingering keeperAdminclient to be safe...

        if((*keeper_process_iter).second.active)
        {
            std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                    std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));
            LOG_WARNING("[ChronoProcessRegistry] registerKeeperProcess: found old instance of dataAdminclient for {} "
                        "delayedExitTime={}",
                        to_string(keeper_id_card),
                        std::ctime(&delayedExitTime));
            ;

            recording_group.startDelayedKeeperExit((*keeper_process_iter).second, delayedExitTime);
        }
        else
        {
            std::time_t current_time =
                    std::chrono::high_resolution_clock::to_time_t(std::chrono::high_resolution_clock::now());
            LOG_INFO("[ChronoProcessRegistry] registerKeeperProcess tries to clear dataAdmindClient for {}",
                     to_string(keeper_id_card));
            recording_group.clearDelayedExitKeeper((*keeper_process_iter).second, current_time);
        }

        if((*keeper_process_iter).second.delayedExitClients.empty())
        {
            LOG_INFO("[ChronoProcessRegistry] registerKeeperProcess has destroyed old entry for keeper {}",
                     to_string(keeper_id_card));
            recording_group.keeperProcesses.erase(keeper_process_iter);
        }
        else
        {
            LOG_INFO("[ChronoProcessRegistry] registration for Keeper {} cant's proceed as previous AdminClient is not "
                     "yet dismantled",
                     to_string(keeper_id_card));
            return chronolog::CL_ERR_UNKNOWN;
        }
    }

    //create a client of Keeper's DataStoreAdminService listening at adminServiceId

    std::string service_na_string;
    admin_service_id.get_service_as_string(service_na_string);

    auto collectionClient = DataStoreAdminClient::CreateDataStoreAdminClient(adminRuntime,
                                                                             service_na_string,
                                                                             admin_service_id.getProviderId());
    if(nullptr == collectionClient)
    {
        LOG_ERROR("[ChronoProcessRegistry] Register Keeper: {} failed to create DataStoreAdminClient for {}",
                  to_string(keeper_id_card),
                  to_string(admin_service_id));
        return chronolog::CL_ERR_UNKNOWN;
    }

    //now create a new KeeperRecord with the new DataAdminclient
    auto insert_return =
            recording_group.keeperProcesses.insert(std::pair<std::pair<uint32_t, uint16_t>, KeeperProcessEntry>(
                    keeper_id_card.getRecordingServiceId().get_service_endpoint(),
                    KeeperProcessEntry(keeper_id_card, admin_service_id)));
    if(false == insert_return.second)
    {
        LOG_ERROR("[ChronoProcessRegistry] registration failed for Keeper {}", to_string(keeper_id_card));
        collectionClient.reset();
        return chronolog::CL_ERR_UNKNOWN;
    }

    (*insert_return.first).second.keeperAdminClient = collectionClient;
    (*insert_return.first).second.active = true;
    recording_group.activeKeeperCount += 1;

    LOG_INFO("[ChronoProcessRegistry] Register Keeper: {} created DataStoreAdminClient for {}",
             to_string(keeper_id_card),
             to_string(admin_service_id));

    LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} has {} keepers",
             recording_group.groupId,
             recording_group.keeperProcesses.size());
    if(storyStartSlots(recording_group.activeKeeperCount) > adminRuntime->runtime.capacity())
        LOG_WARNING("[ChronoProcessRegistry] RecordingGroup {} has {} active keepers: starting a story there needs "
                    "{} RPC slots at once, more than the visor's {} (rpc_slots), so every acquire of a story no "
                    "client holds in this group fails. Raise rpc_slots to at least {}",
                    recording_group.groupId,
                    recording_group.activeKeeperCount,
                    storyStartSlots(recording_group.activeKeeperCount),
                    adminRuntime->runtime.capacity(),
                    storyStartSlots(recording_group.activeKeeperCount));

    // check if this is the first keeper for the recording group and the group is ready to be part of
    //  the activeGroups rotation

    if(recording_group.isActive() && recording_group.activeKeeperCount == 1)
    {
        add_active_group(activeGroups, &recording_group);
    }

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());
    if(activeGroups.size() > 0)
    {
        registryState = RUNNING;
    }

    // A keeper registering again after a restart has no pipeline for the
    // stories clients still hold; the worker starts them after this reply.
    queueHeldStarts(HeldRole::Keeper,
                    recording_group.groupId,
                    keeper_id_card.getRecordingServiceId().get_service_endpoint(),
                    collectionClient,
                    "keeper " + to_string(keeper_id_card));
    return chronolog::CL_SUCCESS;
}

void KeeperRegistry::queueHeldStarts(HeldRole role,
                                     RecordingGroupId group,
                                     std::pair<uint32_t, uint16_t> endpoint,
                                     std::shared_ptr<DataStoreAdminClient> const& client,
                                     std::string name)
{
    auto waiting = storiesToStartOnRegistration(activeStories, group);
    // A grapher that registers gets its group's pending destroys first.
    std::vector<std::pair<StoryId, RecordingGroupId>> destroys;
    if(role == HeldRole::Grapher)
        for(auto& item: pendingDestroys)
            if(item.first.second == group)
            {
                destroys.push_back(item.first);
                ++item.second.queuedWaves;
            }
    // Then the stops owed to it, from before a visor restart or from a
    // release it missed while away. Every row goes in this wave, also one an
    // earlier registration's wave still holds: the held starts below wait
    // for this wave's own stops.
    std::string stopEndpoint;
    if(role == HeldRole::Keeper)
        if(auto g = recordingGroups.find(group); g != recordingGroups.end())
            if(auto k = g->second.keeperProcesses.find(endpoint); k != g->second.keeperProcesses.end())
                stopEndpoint = keeperStopEndpoint(k->second.idCard);
    HeldWave wave{role,
                  group,
                  endpoint,
                  client,
                  {},
                  {},
                  std::move(name),
                  std::chrono::steady_clock::now(),
                  std::move(destroys),
                  {},
                  {},
                  std::move(stopEndpoint)};
    for(auto& [key, row]: pendingStops)
        if(namesProcess(key, wave))
        {
            wave.stops.push_back(key);
            ++row.queuedWaves;
        }
    if(waiting.empty() && wave.destroys.empty() && wave.stops.empty())
        return;
    if(!wave.destroys.empty())
        LOG_INFO("[ChronoProcessRegistry] Sending {} pending destroys to {}", wave.destroys.size(), wave.name);
    if(!wave.stops.empty())
        LOG_INFO("[ChronoProcessRegistry] Sending {} pending stops to {}", wave.stops.size(), wave.name);
    if(!waiting.empty())
        LOG_INFO("[ChronoProcessRegistry] Starting {} held stories on {}", waiting.size(), wave.name);
    wave.tally = std::make_shared<HeldTally>(waiting.size(), wave.name);
    wave.waiting = std::move(waiting);
    queueWave(std::move(wave));
}

int KeeperRegistry::stopRole(HeldRole role)
{
    switch(role)
    {
        case HeldRole::Grapher:
            return StopRoleGrapher;
        case HeldRole::Keeper:
            return StopRoleKeeper;
        case HeldRole::Player:
            return StopRolePlayer;
    }
    return StopRoleKeeper;
}

bool KeeperRegistry::namesProcess(StopKey const& key, HeldWave const& wave)
{
    return std::get<1>(key) == wave.group && std::get<2>(key) == stopRole(wave.role) &&
           std::get<3>(key) == wave.stopEndpoint;
}

void KeeperRegistry::releaseStops(HeldWave const& wave)
{
    auto release = [this](StopKey const& key)
    {
        if(auto row = pendingStops.find(key); row != pendingStops.end() && row->second.queuedWaves > 0)
            --row->second.queuedWaves;
    };
    for(auto const& key: wave.stops) release(key);
    for(auto const& item: wave.stopsOut) release(item.first);
}

void KeeperRegistry::queueStopResend(HeldRole role,
                                     RecordingGroupId group,
                                     std::pair<uint32_t, uint16_t> endpoint,
                                     std::shared_ptr<DataStoreAdminClient> const& client,
                                     std::string stopEndpoint,
                                     std::string name)
{
    if(pendingStops.empty())
        return;
    pruneStopSends();
    HeldWave wave{role,
                  group,
                  endpoint,
                  client,
                  {},
                  std::make_shared<HeldTally>(0, name),
                  std::move(name),
                  std::chrono::steady_clock::now(),
                  {},
                  {},
                  {},
                  std::move(stopEndpoint)};
    for(auto& [key, row]: pendingStops)
    {
        if(row.queuedWaves > 0 || !namesProcess(key, wave))
            continue;
        bool out = false;
        for(auto const& sent: stopSends) out |= sent.first == key && !sent.second->done.load(std::memory_order_acquire);
        if(out)
            continue;
        wave.stops.push_back(key);
        ++row.queuedWaves;
    }
    if(wave.stops.empty())
        return;
    LOG_INFO("[ChronoProcessRegistry] Sending {} pending stops to {} again", wave.stops.size(), wave.name);
    queueWave(std::move(wave));
}

void KeeperRegistry::releaseDestroys(HeldWave const& wave)
{
    for(auto const& key: wave.destroys)
        if(auto row = pendingDestroys.find(key); row != pendingDestroys.end() && row->second.queuedWaves > 0)
            --row->second.queuedWaves;
}

bool KeeperRegistry::needsSend(PendingDestroy const& row, std::shared_ptr<DataStoreAdminClient> const& client)
{
    if(row.queuedWaves > 0)
        return false;
    if(!row.sent || row.sent->client != client)
        return true;
    if(!row.sent->done.load(std::memory_order_acquire))
        return false;
    return !row.sent->confirmed.load(std::memory_order_acquire) || row.sent->reportTaken;
}

void KeeperRegistry::queueWave(HeldWave wave)
{
    std::lock_guard<std::mutex> lock(heldQueue->mutex);
    if(heldQueue->stop)
    {
        releaseDestroys(wave);
        releaseStops(wave);
        return;
    }
    heldQueue->queued.push_back(std::move(wave));
    if(!heldWorker.joinable())
        heldWorker = std::thread(&KeeperRegistry::runHeldStarts, heldQueue, weak_from_this());
    heldQueue->wake.notify_one();
}

void KeeperRegistry::storeGroup(RecordingGroupId group)
{
    if(!catalog || knownGroups.count(group) != 0)
        return;
    std::lock_guard<std::mutex> lock(heldQueue->mutex);
    if(heldQueue->stop)
        return;
    heldQueue->groups.push_back(group);
    if(!heldWorker.joinable())
        heldWorker = std::thread(&KeeperRegistry::runHeldStarts, heldQueue, weak_from_this());
    heldQueue->wake.notify_one();
}

std::vector<RecordingGroupId> KeeperRegistry::commitGroups(std::vector<RecordingGroupId> const& groups)
{
    std::vector<RecordingGroupId> failed;
    std::shared_ptr<VisorCatalogStore> store;
    {
        std::lock_guard<std::mutex> lock(registryLock);
        store = catalog;
    }
    if(!store)
        return failed;
    for(auto group: groups)
    {
        {
            std::lock_guard<std::mutex> lock(registryLock);
            if(knownGroups.count(group) != 0)
                continue;
        }
        // Without the row, a destroy run while this group's grapher is away
        // after a visor restart would leave the group out. A destroy in this
        // run still stores the group before it writes rows for it.
        int status = store->insertRecordingGroup(group);
        if(status != CL_SUCCESS)
        {
            LOG_ERROR("[ChronoProcessRegistry] Cannot store RecordingGroup {} in the catalog: {}; trying again",
                      group,
                      status);
            failed.push_back(group);
            continue;
        }
        std::lock_guard<std::mutex> lock(registryLock);
        knownGroups.insert(group);
    }
    return failed;
}

void KeeperRegistry::runHeldStarts(std::shared_ptr<HeldStartQueue> queue, std::weak_ptr<KeeperRegistry> weak)
{
    std::vector<HeldWave> waves;
    // Groups whose commit failed, tried again after a delay doubling from
    // 100 ms to 5 s.
    std::vector<RecordingGroupId> retry;
    auto retryAt = std::chrono::steady_clock::time_point::max();
    auto backoff = std::chrono::milliseconds(100);
    for(;;)
    {
        std::vector<RecordingGroupId> groups;
        {
            std::unique_lock<std::mutex> lock(queue->mutex);
            auto ready = [&queue] { return queue->stop || !queue->queued.empty() || !queue->groups.empty(); };
            if(!waves.empty())
                queue->wake.wait_for(lock, std::chrono::milliseconds(1), ready);
            else if(!retry.empty())
                queue->wake.wait_until(lock, retryAt, ready);
            else
                queue->wake.wait(lock, ready);
            if(queue->stop)
                return;
            for(auto& wave: queue->queued) waves.push_back(std::move(wave));
            queue->queued.clear();
            groups.swap(queue->groups);
        }
        auto registry = weak.lock();
        if(!registry)
            return;
        // Groups that failed before and are not due yet keep their time.
        bool const waiting = !retry.empty() && std::chrono::steady_clock::now() < retryAt;
        if(!waiting)
        {
            groups.insert(groups.end(), retry.begin(), retry.end());
            retry.clear();
        }
        if(!groups.empty())
        {
            auto failed = registry->commitGroups(groups);
            for(auto group: failed)
                if(std::find(retry.begin(), retry.end(), group) == retry.end())
                    retry.push_back(group);
            // The delay starts again only once no group is left failing, not
            // when another group's first insert succeeds meanwhile.
            if(retry.empty())
                backoff = std::chrono::milliseconds(100);
            else if(!waiting)
            {
                retryAt = std::chrono::steady_clock::now() + backoff;
                backoff = std::min(backoff * 2, std::chrono::milliseconds(5000));
            }
        }
        registry->sendHeldWaves(waves);
    }
}

bool KeeperRegistry::stillRegistered(HeldWave const& wave) const
{
    auto group = recordingGroups.find(wave.group);
    if(group == recordingGroups.end())
        return false;
    switch(wave.role)
    {
        case HeldRole::Keeper:
        {
            auto process = group->second.keeperProcesses.find(wave.endpoint);
            return process != group->second.keeperProcesses.end() && process->second.active &&
                   process->second.keeperAdminClient == wave.client;
        }
        case HeldRole::Grapher:
        {
            auto const& process = group->second.grapherProcess;
            return process && process->active && process->adminClient == wave.client;
        }
        case HeldRole::Player:
        {
            auto const& process = group->second.playerProcess;
            return process && process->active && process->adminClient == wave.client;
        }
    }
    return false;
}

void KeeperRegistry::sendHeldWaves(std::vector<HeldWave>& waves)
{
    auto const idleLimit = std::chrono::milliseconds(adminRuntime->policy.control_ms);
    std::vector<HeldStart> held;
    std::vector<HeldDestroy> destroys;
    // Rows whose stop a wave's process confirmed, deleted after the lock is
    // let go; that wave reserves its held starts in a later pass.
    std::vector<StopKey> stopped;
    {
        std::lock_guard<std::mutex> lock(registryLock);
        if(is_shutting_down())
        {
            for(auto& wave: waves)
            {
                wave.tally->skip(wave.waiting.size());
                releaseDestroys(wave);
                releaseStops(wave);
            }
            waves.clear();
            return;
        }
        pruneStopSends();
        // Each pass starts with the next process, so one with many held
        // stories does not take every slot that comes free.
        if(waves.size() > 1)
            std::rotate(waves.begin(), waves.begin() + 1, waves.end());
        auto const now = std::chrono::steady_clock::now();
        auto const lastActivity = std::chrono::steady_clock::time_point(
                std::chrono::steady_clock::duration(heldQueue->lastActivity.load(std::memory_order_relaxed)));
        for(auto it = waves.begin(); it != waves.end();)
        {
            auto& wave = *it;
            // The process may have unregistered, or registered again with
            // another admin client, since the last pass.
            if(!stillRegistered(wave))
            {
                wave.tally->skip(wave.waiting.size());
                releaseDestroys(wave);
                releaseStops(wave);
                it = waves.erase(it);
                continue;
            }
            // A story released or destroyed meanwhile is not started.
            auto before = wave.waiting.size();
            wave.waiting.erase(std::remove_if(wave.waiting.begin(),
                                              wave.waiting.end(),
                                              [this](std::shared_ptr<StoryRecording> const& recording)
                                              {
                                                  auto found = activeStories.find(recording->id);
                                                  return found == activeStories.end() || found->second != recording ||
                                                         recording->phase != StoryRecording::Active;
                                              }),
                               wave.waiting.end());
            wave.tally->skip(before - wave.waiting.size());
            // The pending destroys go first; the held starts are reserved
            // only once every destroy has its slot.
            auto sends = reserveHeldDestroys(wave);
            bool reserved = !sends.empty();
            for(auto& item: sends) destroys.push_back(std::move(item));
            // Then the pending stops, once every destroy has its slot; the
            // held starts wait until each stop has returned.
            if(wave.destroys.empty())
            {
                auto stops = reserveHeldStops(wave);
                reserved |= !stops.empty();
                for(auto& item: stops) destroys.push_back(std::move(item));
            }
            bool stopsReturned = wave.stops.empty();
            for(auto const& item: wave.stopsOut) stopsReturned &= item.second->done.load(std::memory_order_acquire);
            bool deleting = false;
            if(stopsReturned && !wave.stopsOut.empty())
            {
                for(auto const& [key, send]: wave.stopsOut)
                {
                    if(auto row = pendingStops.find(key); row != pendingStops.end() && row->second.queuedWaves > 0)
                        --row->second.queuedWaves;
                    if(send->confirmed.load(std::memory_order_acquire))
                        stopped.push_back(key);
                    else
                        LOG_WARNING("[ChronoProcessRegistry] {} did not confirm the pending stop of StoryID={}; it "
                                    "is sent again after its next stats message",
                                    wave.name,
                                    std::get<0>(key));
                }
                wave.stopsOut.clear();
                deleting = true;
            }
            std::vector<HeldStart> batch;
            if(wave.destroys.empty() && stopsReturned && !deleting)
                batch = reserveHeldStarts(wave);
            for(auto& item: batch) held.push_back(std::move(item));
            if(wave.waiting.empty() && wave.destroys.empty() && wave.stops.empty() && wave.stopsOut.empty())
            {
                it = waves.erase(it);
                continue;
            }
            // A stop still out returns within its own deadline.
            if(batch.empty() && !reserved && !deleting && wave.stopsOut.empty() &&
               now - std::max(wave.queued, lastActivity) >= idleLimit)
            {
                LOG_WARNING("[ChronoProcessRegistry] No admin slot came free in {} ms to send {} more pending "
                            "destroys and {} more pending stops and start {} more held stories on {}",
                            idleLimit.count(),
                            wave.destroys.size(),
                            wave.stops.size(),
                            wave.waiting.size(),
                            wave.name);
                wave.tally->skip(wave.waiting.size());
                // The process's next stats message queues the destroys and
                // stops again.
                releaseDestroys(wave);
                releaseStops(wave);
                it = waves.erase(it);
                continue;
            }
            ++it;
        }
    }
    if(!destroys.empty())
        sendHeldDestroys(std::move(destroys));
    if(!held.empty())
        startHeldStories(std::move(held));
    if(!stopped.empty())
        deleteStopRows(stopped);
}

std::size_t KeeperRegistry::heldBudget() const
{
    // The waves leave the slots the largest acquire needs (K + 4), in any
    // group, not only the one whose processes register: the in-flight count
    // covers every wave. K is the largest active keeper count, or the
    // largest roster of an active story, whose keepers may not have
    // registered yet.
    std::size_t keepers = 0;
    for(auto const& [id, group]: recordingGroups) keepers = std::max(keepers, group.activeKeeperCount);
    for(auto const& [id, recording]: activeStories)
        if(recording->phase == StoryRecording::Active)
            keepers = std::max(keepers, recording->confirmedKeepers.size());
    return heldStartBudget(adminRuntime->runtime.capacity(), keepers);
}

std::vector<KeeperRegistry::HeldDestroy> KeeperRegistry::reserveHeldDestroys(HeldWave& wave)
{
    std::vector<HeldDestroy> sends;
    if(wave.destroys.empty())
        return sends;
    auto const budget = heldBudget();
    auto deadline = rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    size_t taken = 0;
    for(; taken < wave.destroys.size(); ++taken)
    {
        // A row the grapher reported, or that a forgotten group took, is gone.
        auto row = pendingDestroys.find(wave.destroys[taken]);
        if(row == pendingDestroys.end())
            continue;
        if(heldQueue->inFlight.load(std::memory_order_acquire) >= budget)
            break;
        auto token = adminRuntime->runtime.reserve(deadline);
        if(!token)
            break;
        heldQueue->inFlight.fetch_add(1, std::memory_order_acq_rel);
        if(row->second.queuedWaves > 0)
            --row->second.queuedWaves;
        auto send = std::make_shared<DestroySend>(wave.client);
        row->second.sent = send;
        auto completion = std::make_shared<AdminCompletion>();
        completion->finished = [send,
                                queue = heldQueue,
                                chronicle = row->second.chronicle,
                                story = row->second.story,
                                name = wave.name](AdminCompletion const& done)
        {
            queue->inFlight.fetch_sub(1, std::memory_order_acq_rel);
            queue->touch();
            bool const confirmed = done.confirmed && done.status == CL_SUCCESS;
            if(confirmed)
                send->confirmed.store(true, std::memory_order_release);
            send->done.store(true, std::memory_order_release);
            if(!confirmed)
                LOG_WARNING("[ChronoProcessRegistry] {} did not confirm the destroy of Story {}/{} sent again (status "
                            "{}); it is sent again after the grapher's next stats message",
                            name,
                            chronicle,
                            story,
                            done.status);
        };
        sends.push_back(HeldDestroy{AdminArguments{AdminAction::DestroyStory,
                                                   row->second.chronicle,
                                                   row->second.story,
                                                   row->first.first,
                                                   0,
                                                   {},
                                                   row->second.request},
                                    wave.client,
                                    std::move(completion),
                                    std::move(token)});
    }
    wave.destroys.erase(wave.destroys.begin(), wave.destroys.begin() + static_cast<std::ptrdiff_t>(taken));
    return sends;
}

std::vector<KeeperRegistry::HeldDestroy> KeeperRegistry::reserveHeldStops(HeldWave& wave)
{
    std::vector<HeldDestroy> sends;
    if(wave.stops.empty())
        return sends;
    auto const budget = heldBudget();
    auto deadline = rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    std::vector<StopKey> later;
    std::size_t taken = 0;
    for(; taken < wave.stops.size(); ++taken)
    {
        auto const& key = wave.stops[taken];
        // A row another send confirmed, or a forgotten group's, is gone.
        if(pendingStops.find(key) == pendingStops.end())
            continue;
        // A start of the story to this process still out was sent for the
        // generation the row stops: the stop goes once it has returned.
        if(startOut(key))
        {
            later.push_back(key);
            continue;
        }
        if(heldQueue->inFlight.load(std::memory_order_acquire) >= budget)
            break;
        auto token = adminRuntime->runtime.reserve(deadline);
        if(!token)
            break;
        heldQueue->inFlight.fetch_add(1, std::memory_order_acq_rel);
        auto send = std::make_shared<StopSend>();
        stopSends.emplace_back(key, send);
        wave.stopsOut.emplace_back(key, send);
        auto completion = std::make_shared<AdminCompletion>();
        completion->finished = [send, queue = heldQueue](AdminCompletion const& done)
        {
            queue->inFlight.fetch_sub(1, std::memory_order_acq_rel);
            queue->touch();
            if(done.confirmed && done.status == CL_SUCCESS)
                send->confirmed.store(true, std::memory_order_release);
            send->done.store(true, std::memory_order_release);
        };
        sends.push_back(HeldDestroy{AdminArguments{AdminAction::Stop, "", "", std::get<0>(key), 0, {}},
                                    wave.client,
                                    std::move(completion),
                                    std::move(token)});
    }
    later.insert(later.end(), wave.stops.begin() + static_cast<std::ptrdiff_t>(taken), wave.stops.end());
    wave.stops = std::move(later);
    return sends;
}

void KeeperRegistry::sendHeldDestroys(std::vector<HeldDestroy> sends)
{
    heldQueue->touch();
    for(auto& item: sends)
        // As a held start: nothing waits here, and the completion records
        // the answer on the row's send.
        adminRuntime->runtime
                .submit<int>(std::move(item.reservation),
                             std::make_shared<AdminWork>(std::move(item.client),
                                                         std::move(item.args),
                                                         std::move(item.completion),
                                                         shared_from_this()))
                .releaseToRuntime();
}

std::vector<KeeperRegistry::HeldStart> KeeperRegistry::reserveHeldStarts(HeldWave& wave)
{
    std::vector<HeldStart> held;
    // A story whose stop to this process is still owed, from an earlier
    // recording of it, gets no start here: the stop could reach the process
    // after it and close the new pipeline. The wave sent that stop first; it
    // was not confirmed, or its row could not be deleted.
    auto owed = [&](std::shared_ptr<StoryRecording> const& recording)
    {
        StopKey const key{recording->id, wave.group, stopRole(wave.role), wave.stopEndpoint};
        if(pendingStops.count(key) != 0)
            return true;
        for(auto const& [sentKey, send]: stopSends)
            if(sentKey == key && !send->done.load(std::memory_order_acquire))
                return true;
        return false;
    };
    auto before = wave.waiting.size();
    wave.waiting.erase(std::remove_if(wave.waiting.begin(),
                                      wave.waiting.end(),
                                      [&](std::shared_ptr<StoryRecording> const& recording)
                                      {
                                          if(!owed(recording))
                                              return false;
                                          LOG_WARNING("[ChronoProcessRegistry] Not starting held StoryID={} on {}: "
                                                      "a stop of an earlier recording of it is still owed there",
                                                      recording->id,
                                                      wave.name);
                                          return true;
                                      }),
                       wave.waiting.end());
    wave.tally->skip(before - wave.waiting.size());
    auto const budget = heldBudget();
    auto deadline = rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    size_t taken = 0;
    for(; taken < wave.waiting.size(); ++taken)
    {
        if(heldQueue->inFlight.load(std::memory_order_acquire) >= budget)
            break;
        auto token = adminRuntime->runtime.reserve(deadline);
        if(!token)
            break;
        heldQueue->inFlight.fetch_add(1, std::memory_order_acq_rel);
        auto const& recording = wave.waiting[taken];
        auto completion = std::make_shared<AdminCompletion>();
        recording->clients.push_back(wave.client);
        recording->processes.push_back(
                stopRow(StopKey{recording->id, wave.group, stopRole(wave.role), wave.stopEndpoint}));
        recording->starts.push_back(completion);
        HeldStart item{recording, wave.client, completion, std::move(token), AdminAction::Start, {}, wave.tally};
        // The player gets the roster the story's writers use, whether or not
        // its keepers have registered again.
        if(wave.role == HeldRole::Player)
        {
            item.action = AdminAction::StartPlayer;
            for(auto const& k: recording->confirmedKeepers) item.roster.push_back(k.getRecordingServiceId());
        }
        held.push_back(std::move(item));
    }
    wave.waiting.erase(wave.waiting.begin(), wave.waiting.begin() + static_cast<std::ptrdiff_t>(taken));
    return held;
}

void KeeperRegistry::startHeldStories(std::vector<HeldStart> held)
{
    uint64_t start = std::chrono::system_clock::now().time_since_epoch().count();
    heldQueue->touch();
    for(auto& item: held)
        item.completion->finished = [tally = item.tally, queue = heldQueue](AdminCompletion const& done)
        {
            queue->inFlight.fetch_sub(1, std::memory_order_acq_rel);
            queue->touch();
            tally->settle(1, done.confirmed && done.status == chronolog::CL_SUCCESS);
        };
    for(auto& item: held)
    {
        // start_story_recording is idempotent, so a story also started by a
        // concurrent acquire is harmless. Nothing waits for the start here:
        // the runtime keeps it to the end, and its completion records the
        // outcome for the story's stop.
        AdminArguments args{item.action,
                            item.recording->chronicle,
                            item.recording->story,
                            item.recording->id,
                            start,
                            std::move(item.roster)};
        args.incarnation = item.recording->incarnation;
        args.rosterGeneration = item.recording->generation;
        adminRuntime->runtime
                .submit<int>(std::move(item.reservation),
                             std::make_shared<AdminWork>(std::move(item.client),
                                                         std::move(args),
                                                         std::move(item.completion),
                                                         shared_from_this()))
                .releaseToRuntime();
    }
}
/////////////////

int KeeperRegistry::unregisterKeeperProcess(KeeperIdCard const& keeper_id_card)
{

    std::lock_guard<std::mutex> lock(registryLock);
    //check again after the lock is acquired

    auto group_iter = recordingGroups.find(keeper_id_card.getGroupId());
    if(group_iter == recordingGroups.end())
    {
        return chronolog::CL_SUCCESS;
    }

    RecordingGroup& recording_group = (*group_iter).second;

    auto keeper_process_iter =
            recording_group.keeperProcesses.find(keeper_id_card.getRecordingServiceId().get_service_endpoint());

    if(keeper_process_iter == recording_group.keeperProcesses.end())
    {
        //we don't have a record of this keeper, we have nothing to do
        return chronolog::CL_SUCCESS;
    }
    else
    {
        // check if the group is active and the keeper we are about to unregister is the only one this group has
        // and the group needs to be removed from the active group rotation
        if(recording_group.isActive() && (*keeper_process_iter).second.active && recording_group.activeKeeperCount == 1)
        {
            remove_active_group(activeGroups, &recording_group);
        }

        // we mark the keeperProcessEntry as inactive and set the time it would be safe to delete.
        // we delay the destruction of the keeperEntry & keeperAdminClient by 5 secs
        // to prevent the case of deleting the keeperAdminClient while it might be waiting for rpc response on the
        // other thread

        std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));
        recording_group.startDelayedKeeperExit((*keeper_process_iter).second, delayedExitTime);
    }

    LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} has {} keepers",
             recording_group.groupId,
             recording_group.keeperProcesses.size());

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());

    // update registryState if needed
    if(!is_shutting_down() && activeGroups.size() == 0)
    {
        registryState = INITIALIZED;
    }

    return chronolog::CL_SUCCESS;
}
/////////////////

int KeeperRegistry::answerKeeperStats(KeeperStatsMsg const& stats)
{
    if(is_shutting_down())
        return CL_ERR_UNKNOWN;
    KeeperIdCard const& id = stats.getKeeperIdCard();
    LOG_DEBUG("[ChronoProcessRegistry] Received KeeperStatsMsg from {}", chl::to_string(id));
    std::lock_guard<std::mutex> lock(registryLock); // A registration may insert meanwhile.
    auto group = recordingGroups.find(id.getGroupId());
    if(group == recordingGroups.end())
        return CL_ERR_NOT_REGISTERED;
    auto keeper = group->second.keeperProcesses.find(id.getRecordingServiceId().get_service_endpoint());
    if(keeper == group->second.keeperProcesses.end() || !keeper->second.active || !(keeper->second.idCard == id))
        return CL_ERR_NOT_REGISTERED;
    keeper->second.lastStatsTime = std::chrono::steady_clock::now().time_since_epoch().count();
    keeper->second.activeStoryCount = stats.getActiveStoryCount();
    // A pending stop this keeper did not confirm is sent again, once per
    // stats interval.
    queueStopResend(HeldRole::Keeper,
                    id.getGroupId(),
                    keeper->first,
                    keeper->second.keeperAdminClient,
                    keeperStopEndpoint(id),
                    "keeper " + keeper->second.idCardString);
    return CL_SUCCESS;
}
/////////////////

// NOTE: RecordingGroup methods are not currently protected by lock
// the assumptions is that the caller would use RegistryLock before calling the RecordingGroup method
// we may decide to revisit this and introduce RecordingGroup level locks later on..

std::vector<KeeperIdCard>& RecordingGroup::getActiveKeepers(std::vector<KeeperIdCard>& keeper_id_cards)
{
    // NOTE: RecordingGroup methods are not currently protected by lock
    // the assumptions is that the caller would use RegistryLock before calling the RecordingGroup
    // method
    // we may decide to revisit this and introduce RecordingGroup level locks later on..

    keeper_id_cards.clear();

    std::time_t current_time = std::chrono::high_resolution_clock::to_time_t(std::chrono::high_resolution_clock::now());

    for(auto iter = keeperProcesses.begin(); iter != keeperProcesses.end();)
    {
        // first check if there are any delayedExit DataStoreClients to be deleted
        while(!(*iter).second.delayedExitClients.empty() &&
              (current_time >= (*iter).second.delayedExitClients.front().first))
        {
            auto dataStoreClientPair = (*iter).second.delayedExitClients.front();
            LOG_INFO("[ChronoProcessRegistry] getActiveKeepers() destroys dataAdminClient for keeper {} "
                     "current_time={} delayedExitTime={}",
                     (*iter).second.idCardString,
                     ctime(&current_time),
                     ctime(&(*iter).second.delayedExitClients.front().first));
            if(dataStoreClientPair.second != nullptr)
            {
                dataStoreClientPair.second.reset();
            }
            (*iter).second.delayedExitClients.pop_front();
        }

        if((*iter).second.active)
        {
            // active keeper process is ready for story recording
            keeper_id_cards.push_back((*iter).second.idCard);
            ++iter;
        }
        else if((*iter).second.delayedExitClients.empty())
        {
            // it's safe to erase the entry for unregistered keeper process
            LOG_INFO("[ChronoProcessRegistry] getActiveKeepers() destroys keeperProcessEntry for keeper {} "
                     "current_time={}",
                     (*iter).second.idCardString,
                     std::ctime(&current_time));
            iter = keeperProcesses.erase(iter);
        }
        else
        {
            LOG_INFO("ChronoProcessRegistry] getActiveKeepers still keeps keeperProcessEntry for keeper {} "
                     "current_time={}",
                     (*iter).second.idCardString,
                     std::ctime(&current_time));
            ++iter;
        }
    }

    return keeper_id_cards;
}
/////////////////

namespace
{
using namespace std::chrono_literals;
std::unique_lock<std::mutex> boundedRegistryLock(std::mutex& mutex, rpc::RpcDeadline const& deadline)
{
    std::unique_lock<std::mutex> lock(mutex, std::defer_lock);
    while(!deadline.expired())
    {
        if(lock.try_lock())
            return lock;
        std::this_thread::sleep_for(std::min(deadline.remaining(), rpc::RpcDeadline::Clock::duration(1ms)));
    }
    return lock;
}
bool complete(std::shared_ptr<AdminCompletion> const& c) { return c->done.load(std::memory_order_acquire); }
bool success(std::shared_ptr<AdminCompletion> const& c)
{
    return complete(c) && c->confirmed && c->status == CL_SUCCESS;
}
void pause(rpc::RpcDeadline const& d)
{
    std::this_thread::sleep_for(std::min(d.remaining(), rpc::RpcDeadline::Clock::duration(1ms)));
}
// Settles a recording an earlier acquire left Unresolved (see
// settleUnresolvedStart). Returns Pending while a start's work is still out;
// otherwise the recording is Active, or Closing with the stops still to send,
// or Stop with no targets, which the caller erases. Called under the registry
// lock.
UnresolvedStart::State settleUnresolved(StoryRecording& recording)
{
    auto settled = settleUnresolvedStart(recording);
    if(settled.state == UnresolvedStart::Active)
    {
        recording.confirmedKeepers = std::move(settled.keepers);
        recording.phase = StoryRecording::Active;
        LOG_INFO("[ChronoProcessRegistry] StoryID={} left unresolved by an earlier acquire: every start was "
                 "confirmed late, the story is active",
                 recording.id);
    }
    else if(settled.state == UnresolvedStart::Stop && !settled.targets.empty())
    {
        recording.stopTargets = std::move(settled.targets);
        recording.phase = StoryRecording::Closing;
        LOG_INFO("[ChronoProcessRegistry] StoryID={} left unresolved by an earlier acquire: sending a stop to the {} "
                 "component(s) whose start may have run",
                 recording.id,
                 recording.stopTargets.size());
    }
    return settled.state;
}
// A Closing recording whose last holder let it go while a start was out
// (stopWhenSettled): once every start has returned, fixes its stop targets
// and returns true. Called under the registry lock.
bool fixStopTargets(StoryRecording& recording)
{
    auto stop = storyStopTargets(recording);
    if(stop.state != StoryStopTargets::Ready)
        return false;
    recording.stopWhenSettled = false;
    recording.stopTargets = std::move(stop.targets);
    return true;
}
// How long an acquire waits for the other keepers of the group once the
// grapher and a first keeper have confirmed the start. Keepers answer the
// same start within milliseconds of each other; without the wait the roster
// misses a keeper whose answer came a moment after the first one.
constexpr auto lateKeeperWait = std::chrono::milliseconds(200);
} // namespace

int KeeperRegistry::notifyRecordingGroupOfStoryRecordingStart(ChronicleName const& chronicle,
                                                              StoryName const& story,
                                                              StoryId const& id,
                                                              std::vector<KeeperIdCard>& output,
                                                              ServiceId& player,
                                                              rpc::RpcDeadline const* supplied,
                                                              bool* locally_rejected_before_setup,
                                                              std::function<int(RecordingGroupId)> const& before_start,
                                                              StoryIncarnation const& incarnation)
{
    if(locally_rejected_before_setup)
        *locally_rejected_before_setup = false;
    auto rejectBeforeSetup = [&](int status)
    {
        if(locally_rejected_before_setup)
            *locally_rejected_before_setup = true;
        return status;
    };
    auto deadline =
            supplied ? *supplied : rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    output.clear();
    // An answer about a recording that exists already (its roster, or
    // CL_ERR_OUTCOME_UNCONFIRMED while it is not settled) is given only once
    // before_start accepted the story's group: the caller holds the story
    // after either answer. It runs after the registry lock is let go; every
    // change to activeStories that could end the recording runs under the
    // portal's operationMutex, as this call does.
    auto answer = [&](std::pair<RecordingGroupId, int> const& given) -> int
    {
        if(before_start)
            if(int status = before_start(given.first); status != CL_SUCCESS)
            {
                output.clear();
                return rejectBeforeSetup(status);
            }
        return given.second;
    };
    std::optional<std::pair<RecordingGroupId, int>> answered;
    std::shared_ptr<StoryRecording> recording;
    std::vector<rpc::RpcReservation> reservations;
    bool resent = false;
    for(;;)
    {
        std::shared_ptr<StoryRecording> closing;
        {
            auto lock = boundedRegistryLock(registryLock, deadline);
            if(!lock.owns_lock())
                return rejectBeforeSetup(CL_ERR_DEADLINE_EXCEEDED);
            // A destroy of the chronicle or the story is in flight (the
            // portal finished any unconfirmed one first): nothing is sent, so
            // the acquisition is rolled back.
            if(chronicleDestructions.count(chronicle))
                return rejectBeforeSetup(CL_ERR_OUTCOME_UNCONFIRMED);
            auto existing = activeStories.find(id);
            if(existing == activeStories.end())
                break;
            if(existing->second->destroy)
                return rejectBeforeSetup(CL_ERR_OUTCOME_UNCONFIRMED);
            if(existing->second->phase == StoryRecording::Unresolved)
            {
                auto settled = settleUnresolved(*existing->second);
                if(settled == UnresolvedStart::Pending)
                {
                    answered.emplace(existing->second->group, CL_ERR_OUTCOME_UNCONFIRMED);
                    break;
                }
                if(existing->second->phase == StoryRecording::Unresolved)
                {
                    // Nothing may have run anywhere: start the story anew.
                    activeStories.erase(existing);
                    break;
                }
            }
            // An active story is bound to its group, so it is never moved to
            // another one. While that group cannot record, for example after
            // a visor restart before its processes registered again, the
            // acquire is refused with nothing sent and other stories go on.
            if(existing->second->phase == StoryRecording::Active && !groupCanRecord(existing->second->group))
                return rejectBeforeSetup(CL_ERR_NO_KEEPERS);
            if(existing->second->phase == StoryRecording::Active)
            {
                output = existing->second->confirmedKeepers;
                player = existing->second->player;
                answered.emplace(existing->second->group, CL_SUCCESS);
                break;
            }
            // A release that found a start still out left the recording
            // Closing with no targets yet: they are fixed once it returned.
            if(existing->second->phase == StoryRecording::Closing && existing->second->stopWhenSettled &&
               fixStopTargets(*existing->second) && existing->second->stopTargets.empty())
            {
                activeStories.erase(existing);
                break;
            }
            // A release whose stop one component did not confirm left the
            // recording Closing. Send that stop again; a fresh recording starts
            // once every component confirmed it.
            if(existing->second->phase != StoryRecording::Closing || existing->second->stopTargets.empty())
            {
                answered.emplace(existing->second->group, CL_ERR_OUTCOME_UNCONFIRMED);
                break;
            }
            closing = existing->second;
        }
        if(resendStops(closing, deadline) != CL_SUCCESS)
            return answer({closing->group, CL_ERR_OUTCOME_UNCONFIRMED});
        resent = true;
    }
    if(answered)
        return answer(*answered);
    for(;;)
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return rejectBeforeSetup(CL_ERR_DEADLINE_EXCEEDED);
        if(chronicleDestructions.count(chronicle))
            return rejectBeforeSetup(CL_ERR_OUTCOME_UNCONFIRMED);
        // Another acquire may have started the story since the check above.
        if(auto again = activeStories.find(id); again != activeStories.end())
        {
            if(again->second->destroy)
                return rejectBeforeSetup(CL_ERR_OUTCOME_UNCONFIRMED);
            if(again->second->phase != StoryRecording::Active)
            {
                answered.emplace(again->second->group, CL_ERR_OUTCOME_UNCONFIRMED);
                break;
            }
            if(!groupCanRecord(again->second->group))
                return rejectBeforeSetup(CL_ERR_NO_KEEPERS);
            output = again->second->confirmedKeepers;
            player = again->second->player;
            answered.emplace(again->second->group, CL_SUCCESS);
            break;
        }
        if(!is_running())
            return rejectBeforeSetup(CL_ERR_NO_KEEPERS);
        RecordingGroup* group = nullptr;
        // A story still held from before a visor restart, with no roster,
        // starts again on the group its holders' starts went to.
        if(auto bound = boundGroups.find(id); bound != boundGroups.end())
        {
            if(!groupCanRecord(bound->second))
                return rejectBeforeSetup(CL_ERR_NO_KEEPERS);
            group = &recordingGroups.at(bound->second);
        }
        else
            group = select_active_recording_group(id,
                                                  recordingGroups,
                                                  [](RecordingGroup const& g) {
                                                      return g.grapherProcess && g.grapherProcess->active &&
                                                             g.activeKeeperCount;
                                                  });
        if(!group)
            return rejectBeforeSetup(CL_ERR_NO_KEEPERS);
        // A stop of an earlier recording of the story still owed to a
        // process of this group, as after a visor restart, is sent and
        // confirmed, and its row deleted, before any start: otherwise it
        // could reach that process after the start and close the new
        // pipeline. A row of a process that is not registered does not wait:
        // this start does not reach it, and it gets the stop when it
        // registers, before its held starts. Nothing is started if one is not
        // confirmed, so the acquisition is rolled back.
        if(stopsOwed(id, group->groupId))
        {
            lock.unlock();
            if(sendStoryStops(id, deadline) != CL_SUCCESS)
                return rejectBeforeSetup(CL_ERR_OUTCOME_UNCONFIRMED);
            // Their slots come back a moment after their answers.
            resent = true;
            continue;
        }
        // Free the admin clients and entries of keepers that left once their
        // delayed exit has passed. A recording that still needs a client for
        // its stop holds its own reference.
        std::vector<KeeperIdCard> stillActive;
        group->getActiveKeepers(stillActive);
        recording = std::make_shared<StoryRecording>();
        recording->id = id;
        recording->chronicle = chronicle;
        recording->story = story;
        recording->generation = ++nextGeneration;
        recording->incarnation = incarnation;
        recording->group = group->groupId;
        recording->clients.push_back(group->grapherProcess->adminClient);
        recording->processes.push_back(CatalogPendingStop{id, group->groupId, StopRoleGrapher, ""});
        for(auto const& item: group->keeperProcesses)
            if(item.second.active && item.second.keeperAdminClient)
            {
                recording->keepers.push_back(item.second.idCard);
                recording->clients.push_back(item.second.keeperAdminClient);
                recording->processes.push_back(
                        CatalogPendingStop{id, group->groupId, StopRoleKeeper, keeperStopEndpoint(item.second.idCard)});
            }
        if(group->playerProcess && group->playerProcess->active && group->playerProcess->adminClient)
        {
            recording->clients.push_back(group->playerProcess->adminClient);
            recording->processes.push_back(CatalogPendingStop{id, group->groupId, StopRolePlayer, ""});
            recording->player = group->playerProcess->idCard.getPlaybackServiceId();
        }
        // All children, including the dependent Player, are admitted before any
        // forward. A portal coordinator occupies its own separately counted slot.
        bool retry = false;
        for(std::size_t i = 0; i < recording->clients.size(); ++i)
        {
            auto token = adminRuntime->runtime.reserve(deadline);
            if(!token)
            {
                // The stops just sent again return their slots a moment
                // after their results; wait for them, within this acquire's
                // deadline, instead of refusing a story that is free now.
                if(!resent || token.status() != CL_ERR_RPC_CAPACITY || deadline.expired())
                {
                    static RefusalLog refusals;
                    if(token.status() == CL_ERR_RPC_CAPACITY)
                        if(auto refused = refusals.note())
                            LOG_WARNING("[ChronoProcessRegistry] Refused {} story start(s) since the last such "
                                        "warning, the latest StoryID={}: it needs {} slots at once (the client's "
                                        "request and {} starts) and had reserved {} of the starts when the "
                                        "visor's {} slots (rpc_slots) ran out",
                                        refused,
                                        id,
                                        recording->clients.size() + 1,
                                        recording->clients.size(),
                                        i,
                                        adminRuntime->runtime.capacity());
                    return rejectBeforeSetup(token.status());
                }
                retry = true;
                break;
            }
            reservations.push_back(std::move(token));
            recording->starts.push_back(std::make_shared<AdminCompletion>());
        }
        if(retry)
        {
            reservations.clear();
            recording.reset();
            lock.unlock();
            pause(deadline);
            continue;
        }
        recording->originalStarts = recording->starts.size();
        activeStories.emplace(id, recording);
        break;
    }
    if(answered)
        return answer(*answered);
    // The recording is in activeStories with its slots reserved and nothing
    // sent; a refusal here takes it out again.
    if(before_start)
        if(int status = before_start(recording->group); status != CL_SUCCESS)
        {
            std::lock_guard<std::mutex> lock(registryLock);
            auto it = activeStories.find(id);
            if(it != activeStories.end() && it->second == recording)
                activeStories.erase(it);
            reservations.clear();
            return rejectBeforeSetup(status);
        }
    std::vector<rpc::RpcPending<int>> pending;
    uint64_t start = std::chrono::system_clock::now().time_since_epoch().count();
    for(std::size_t i = 0; i <= recording->keepers.size(); ++i)
    {
        AdminArguments args{AdminAction::Start, chronicle, story, id, start, {}};
        pending.push_back(adminRuntime->runtime.submit<int>(std::move(reservations[i]),
                                                            std::make_shared<AdminWork>(recording->clients[i],
                                                                                        std::move(args),
                                                                                        recording->starts[i],
                                                                                        shared_from_this())));
    }
    // Completion flags expose only private owned scalar state. Do not wait on
    // silent A/B before noticing responsive C or starting the reserved Player.
    bool playerSubmitted = false;
    int status = CL_ERR_OUTCOME_UNCONFIRMED;
    // Set when the grapher and a first keeper have confirmed: the roster is
    // fixed when every keeper has answered or at this time, whichever comes
    // first. The wait takes at most half the time left, so the player start
    // still has the rest of the budget.
    std::optional<rpc::RpcDeadline::Clock::time_point> rosterCloses;
    while(!deadline.expired())
    {
        if(complete(recording->starts[0]) && !success(recording->starts[0]))
        {
            status = recording->starts[0]->status;
            break;
        }
        std::vector<KeeperIdCard> confirmed;
        bool keepersDone = true;
        for(std::size_t i = 0; i < recording->keepers.size(); ++i)
        {
            keepersDone &= complete(recording->starts[i + 1]);
            if(success(recording->starts[i + 1]))
                confirmed.push_back(recording->keepers[i]);
        }
        bool rosterClosed = false;
        if(success(recording->starts[0]) && !confirmed.empty() && !playerSubmitted)
        {
            auto now = rpc::RpcDeadline::Clock::now();
            if(!rosterCloses)
                rosterCloses =
                        now + std::min<rpc::RpcDeadline::Clock::duration>(lateKeeperWait, deadline.remaining() / 2);
            rosterClosed = keepersDone || now >= *rosterCloses;
        }
        if(rosterClosed)
        {
            recording->confirmedKeepers = std::move(confirmed);
            if(recording->clients.size() == recording->keepers.size() + 1)
            {
                status = CL_SUCCESS;
                break;
            }
            std::vector<ServiceId> services;
            for(auto const& k: recording->confirmedKeepers) services.push_back(k.getRecordingServiceId());
            auto i = recording->clients.size() - 1;
            AdminArguments args{AdminAction::StartPlayer, chronicle, story, id, start, std::move(services)};
            args.incarnation = recording->incarnation;
            args.rosterGeneration = recording->generation;
            pending.push_back(adminRuntime->runtime.submit<int>(std::move(reservations[i]),
                                                                std::make_shared<AdminWork>(recording->clients[i],
                                                                                            std::move(args),
                                                                                            recording->starts[i],
                                                                                            shared_from_this())));
            playerSubmitted = true;
        }
        if(playerSubmitted && complete(recording->starts.back()))
        {
            status = recording->starts.back()->status;
            break;
        }
        if(!playerSubmitted && keepersDone && confirmed.empty())
        {
            status = CL_ERR_NO_KEEPERS;
            break;
        }
        pause(deadline);
    }
    // A player start that was never submitted is known not to have run; mark
    // it so a later acquire or release can settle the recording.
    if(!playerSubmitted && recording->clients.size() > recording->keepers.size() + 1)
    {
        auto& unsent = *recording->starts.back();
        unsent.status = CL_ERR_DEADLINE_EXCEEDED;
        unsent.done.store(true, std::memory_order_release);
    }
    {
        // Taken whatever the deadline: the wait above usually ends because
        // the deadline passed, and a recording left Starting would read as
        // an acquire still in progress to every later acquire and release.
        // The registry lock is only ever held briefly.
        std::lock_guard<std::mutex> lock(registryLock);
        // No completion callback erases or remaps a generation. Failed or
        // ambiguous setup stays Unresolved until a later acquire or release
        // settles it (settleUnresolved); timeout is not a stop instruction.
        recording->phase = status == CL_SUCCESS ? StoryRecording::Active : StoryRecording::Unresolved;
        if(status == CL_SUCCESS)
        {
            output = recording->confirmedKeepers;
            player = recording->player;
        }
    }
    return status;
}

int KeeperRegistry::notifyRecordingGroupOfStoryRecordingStop(StoryId const& id, rpc::RpcDeadline const* supplied)
{
    auto deadline =
            supplied ? *supplied : rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    // The last holder let the story go: its next acquire picks a group as
    // for any story. Erased whatever the deadline, which a disconnect shares
    // across all the stories it releases; the registry lock is only ever
    // held briefly.
    {
        std::lock_guard<std::mutex> lock(registryLock);
        boundGroups.erase(id);
    }
    std::shared_ptr<StoryRecording> recording;
    std::vector<std::size_t> targets;
    for(;;)
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_DEADLINE_EXCEEDED;
        auto it = activeStories.find(id);
        if(it == activeStories.end() || it->second->destroy)
        {
            // No recording, as for a held story with no roster after a visor
            // restart: the rows its release committed name the processes of
            // its bound group. Those registered get the stop now.
            lock.unlock();
            return sendStoryStops(id, deadline);
        }
        recording = it->second;
        if(recording->phase == StoryRecording::Unresolved)
        {
            if(settleUnresolved(*recording) == UnresolvedStart::Pending)
                return CL_ERR_OUTCOME_UNCONFIRMED;
            if(recording->phase == StoryRecording::Unresolved)
            {
                activeStories.erase(it);
                lock.unlock();
                return sendStoryStops(id, deadline);
            }
        }
        if(recording->phase == StoryRecording::Closing && recording->stopWhenSettled)
        {
            if(!fixStopTargets(*recording))
            {
                // A start is still out: wait for it within this deadline.
                lock.unlock();
                if(deadline.expired())
                    return CL_ERR_OUTCOME_UNCONFIRMED;
                pause(deadline);
                continue;
            }
            if(recording->stopTargets.empty())
            {
                activeStories.erase(it);
                lock.unlock();
                return sendStoryStops(id, deadline);
            }
        }
        if(recording->phase == StoryRecording::Closing && !recording->stopTargets.empty())
        {
            // An earlier stop was not confirmed by every component: send it
            // again rather than leave the story closed.
            lock.unlock();
            return resendStops(recording, deadline);
        }
        if(recording->phase != StoryRecording::Active)
            return CL_ERR_OUTCOME_UNCONFIRMED;
        // A late start must settle before the stop, so the stop reaches each
        // keeper after its start, and no new generation can start until every
        // stop confirms. A first-acquire start that got no answer gets a stop
        // too (see storyStopTargets).
        auto stop = storyStopTargets(*recording);
        if(stop.state == StoryStopTargets::Pending)
        {
            // The story has no holder now, so it must not stay Active, even
            // when this call's deadline ends before the start returns: an
            // acquire would answer with it, held starts would still go out,
            // and nothing would ever stop it. It is Closing from now, and its
            // targets are fixed once the start has returned: by this call
            // (the branch above waits), by the next acquire or release, or by
            // its pending stops, which cover every process a start went to.
            recording->phase = StoryRecording::Closing;
            recording->stopWhenSettled = true;
            std::vector<std::size_t> all(recording->clients.size());
            for(std::size_t i = 0; i < all.size(); ++i) all[i] = i;
            lock.unlock();
            LOG_INFO("[ChronoProcessRegistry] StoryID={} released while a start to it is still out; its stop is sent "
                     "once that start returns",
                     id);
            if(storeStopRows(recording, all) == CL_SUCCESS)
            {
                std::lock_guard<std::mutex> relock(registryLock);
                recording->rowsKept = true;
            }
            continue;
        }
        targets = std::move(stop.targets);
        recording->stopTargets = targets;
        recording->phase = StoryRecording::Closing;
        break;
    }
    return resendStops(recording, deadline);
}

int KeeperRegistry::resendStops(std::shared_ptr<StoryRecording> const& recording, rpc::RpcDeadline const& deadline)
{
    // Each target has a pending_stops row before its stop is sent, so a
    // visor restart before it confirms sends it again.
    // A settle that just made the recording Closing is stored here.
    std::vector<std::size_t> targets;
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_OUTCOME_UNCONFIRMED;
        targets = recording->stopTargets;
    }
    if(storeStopRows(recording, targets) != CL_SUCCESS)
        return CL_ERR_OUTCOME_UNCONFIRMED;
    std::vector<rpc::RpcReservation> reservations;
    std::vector<std::shared_ptr<DataStoreAdminClient>> clients;
    std::set<StopKey> targetRows, otherRows;
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_OUTCOME_UNCONFIRMED;
        recording->rowsKept = true;
        targets = recording->stopTargets;
        for(auto target: targets)
        {
            auto token = adminRuntime->runtime.reserve(deadline);
            if(!token)
                return token.status();
            reservations.push_back(std::move(token));
            clients.push_back(recording->clients[target]);
        }
        for(std::size_t i = 0; i < recording->processes.size(); ++i)
            if(std::find(targets.begin(), targets.end(), i) != targets.end())
                targetRows.insert(stopKey(recording->processes[i]));
        for(auto const& process: recording->processes)
            if(targetRows.count(stopKey(process)) == 0)
                otherRows.insert(stopKey(process));
    }
    std::vector<rpc::RpcPending<int>> pending;
    for(std::size_t i = 0; i < clients.size(); ++i)
        pending.push_back(adminRuntime->runtime.submit<int>(
                std::move(reservations[i]),
                std::make_shared<AdminWork>(clients[i],
                                            AdminArguments{AdminAction::Stop, "", "", recording->id, 0, {}},
                                            std::make_shared<AdminCompletion>(),
                                            shared_from_this())));
    int status = CL_SUCCESS;
    // The rows of the processes that confirmed go; one that did not keep
    // its row. A process with two starts (it registered again) keeps its row
    // until both stops are confirmed.
    std::set<StopKey> unconfirmed;
    for(std::size_t i = 0; i < pending.size(); ++i)
    {
        auto r = pending[i].wait();
        if(!r.reply || *r.reply != CL_SUCCESS)
        {
            status = r.reply ? *r.reply : r.status;
            if(targets[i] < recording->processes.size())
                unconfirmed.insert(stopKey(recording->processes[targets[i]]));
        }
    }
    std::vector<StopKey> confirmed;
    for(auto const& key: targetRows)
        if(unconfirmed.count(key) == 0)
            confirmed.push_back(key);
    if(status != CL_SUCCESS)
    {
        deleteStopRows(confirmed);
        LOG_WARNING("[ChronoProcessRegistry] Stop of StoryID={} not confirmed by every component ({}); it is sent "
                    "again on the story's next acquire or release",
                    recording->id,
                    status);
        return status;
    }
    // A start that failed with an answer never ran, so its process needs no
    // stop: its row, from the release, goes too.
    confirmed.insert(confirmed.end(), otherRows.begin(), otherRows.end());
    if(deleteStopRows(confirmed) != 0)
        return CL_ERR_OUTCOME_UNCONFIRMED; // the recording stays Closing, and its stop is sent again
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_OUTCOME_UNCONFIRMED;
        auto it = activeStories.find(recording->id);
        if(it != activeStories.end() && it->second == recording)
            activeStories.erase(it);
    }
    // Rows the release left for other processes, such as the roster's
    // keepers of a story rebuilt after a visor restart that registered
    // without a start: those registered get the stop now, the others when
    // they register.
    return sendStoryStops(recording->id, deadline);
}

std::string KeeperRegistry::keeperStopEndpoint(KeeperIdCard const& keeper)
{
    return to_string(keeper.getRecordingServiceId());
}

KeeperRegistry::StopKey KeeperRegistry::stopKey(CatalogPendingStop const& row)
{
    return StopKey{row.story, row.group, row.role, row.endpoint};
}

CatalogPendingStop KeeperRegistry::stopRow(StopKey const& key)
{
    return CatalogPendingStop{std::get<0>(key), std::get<1>(key), std::get<2>(key), std::get<3>(key)};
}

std::shared_ptr<DataStoreAdminClient> KeeperRegistry::stopClient(StopKey const& key) const
{
    auto group = recordingGroups.find(std::get<1>(key));
    if(group == recordingGroups.end())
        return nullptr;
    switch(std::get<2>(key))
    {
        case StopRoleGrapher:
        {
            auto const& process = group->second.grapherProcess;
            return process && process->active ? process->adminClient : nullptr;
        }
        case StopRolePlayer:
        {
            auto const& process = group->second.playerProcess;
            return process && process->active ? process->adminClient : nullptr;
        }
        default:
            for(auto const& [endpoint, process]: group->second.keeperProcesses)
                if(process.active && keeperStopEndpoint(process.idCard) == std::get<3>(key))
                    return process.keeperAdminClient;
            return nullptr;
    }
}

bool KeeperRegistry::stopOut(StoryId id, std::optional<RecordingGroupId> group)
{
    pruneStopSends();
    for(auto const& [key, send]: stopSends)
        if(std::get<0>(key) == id && (!group || std::get<1>(key) == *group))
            return true;
    return false;
}

bool KeeperRegistry::startOut(StopKey const& key) const
{
    auto found = activeStories.find(std::get<0>(key));
    if(found == activeStories.end())
        return false;
    auto const& recording = *found->second;
    // By the process, not its admin client: a start sent before the
    // process registered again still counts.
    for(std::size_t i = 0; i < recording.starts.size() && i < recording.processes.size(); ++i)
        if(stopKey(recording.processes[i]) == key && !recording.starts[i]->done.load(std::memory_order_acquire))
            return true;
    return false;
}

void KeeperRegistry::pruneStopSends()
{
    stopSends.erase(std::remove_if(stopSends.begin(),
                                   stopSends.end(),
                                   [](auto const& item) { return item.second->done.load(std::memory_order_acquire); }),
                    stopSends.end());
}

bool KeeperRegistry::stopsOwed(StoryId id, RecordingGroupId group)
{
    if(stopOut(id, group))
        return true;
    for(auto it = pendingStops.lower_bound(StopKey{id, 0, std::numeric_limits<int>::min(), ""});
        it != pendingStops.end() && std::get<0>(it->first) == id;
        ++it)
        if(std::get<1>(it->first) == group && stopClient(it->first))
            return true;
    return false;
}

int KeeperRegistry::sendStoryStops(StoryId id, rpc::RpcDeadline const& deadline)
{
    for(;;)
    {
        std::vector<StopKey> keys;
        std::vector<std::shared_ptr<DataStoreAdminClient>> clients;
        std::vector<std::shared_ptr<StopSend>> sends;
        std::vector<rpc::RpcReservation> reservations;
        bool waiting = false;
        {
            auto lock = boundedRegistryLock(registryLock, deadline);
            if(!lock.owns_lock())
                return CL_ERR_OUTCOME_UNCONFIRMED;
            // A wave's stop already out is waited for, not sent again: the
            // caller may send a start as soon as this returns.
            waiting = stopOut(id);
            for(auto it = pendingStops.lower_bound(StopKey{id, 0, std::numeric_limits<int>::min(), ""});
                it != pendingStops.end() && std::get<0>(it->first) == id;
                ++it)
            {
                auto client = stopClient(it->first);
                if(!client)
                    continue; // not registered: it gets the stop when it registers
                if(startOut(it->first))
                {
                    waiting = true;
                    continue;
                }
                keys.push_back(it->first);
                clients.push_back(std::move(client));
            }
            if(keys.empty() && !waiting)
                return CL_SUCCESS;
            // Every slot first: a send is recorded only once it will be
            // submitted, since nothing else would ever mark it done.
            for(std::size_t i = 0; i < keys.size(); ++i)
            {
                auto token = adminRuntime->runtime.reserve(deadline);
                if(!token)
                    return token.status();
                reservations.push_back(std::move(token));
            }
            for(auto const& key: keys)
            {
                sends.push_back(std::make_shared<StopSend>());
                stopSends.emplace_back(key, sends.back());
            }
        }
        if(keys.empty())
        {
            if(deadline.expired())
                return CL_ERR_OUTCOME_UNCONFIRMED;
            pause(deadline);
            continue;
        }
        std::vector<rpc::RpcPending<int>> pending;
        for(std::size_t i = 0; i < keys.size(); ++i)
        {
            // The work marks its send, not this waiter: a wait can end at the
            // deadline while the stop is still out on a worker.
            auto completion = std::make_shared<AdminCompletion>();
            completion->finished = [send = sends[i]](AdminCompletion const& done)
            {
                if(done.confirmed && done.status == CL_SUCCESS)
                    send->confirmed.store(true, std::memory_order_release);
                send->done.store(true, std::memory_order_release);
            };
            pending.push_back(adminRuntime->runtime.submit<int>(
                    std::move(reservations[i]),
                    std::make_shared<AdminWork>(clients[i],
                                                AdminArguments{AdminAction::Stop, "", "", id, 0, {}},
                                                std::move(completion),
                                                shared_from_this())));
        }
        int status = CL_SUCCESS;
        std::vector<StopKey> confirmed;
        for(std::size_t i = 0; i < pending.size(); ++i)
        {
            auto r = pending[i].wait();
            if(r.reply && *r.reply == CL_SUCCESS)
                confirmed.push_back(keys[i]);
            else
                status = r.reply ? *r.reply : r.status;
        }
        if(deleteStopRows(confirmed) != 0 && status == CL_SUCCESS)
            status = CL_ERR_OUTCOME_UNCONFIRMED;
        if(status != CL_SUCCESS)
        {
            LOG_WARNING("[ChronoProcessRegistry] A pending stop of StoryID={} was not confirmed ({}); it is sent "
                        "again on the story's next acquire or release, or after its process's next stats message",
                        id,
                        status);
            return status;
        }
    }
}

std::size_t KeeperRegistry::deleteStopRows(std::vector<StopKey> const& keys)
{
    if(keys.empty())
        return 0;
    std::shared_ptr<VisorCatalogStore> store;
    {
        std::lock_guard<std::mutex> lock(registryLock);
        store = catalog;
    }
    std::size_t failed = 0;
    std::vector<StopKey> deleted;
    for(auto const& key: keys)
    {
        if(store)
        {
            int status =
                    store->deletePendingStop(std::get<0>(key), std::get<1>(key), std::get<2>(key), std::get<3>(key));
            if(status != CL_SUCCESS && status != CL_ERR_NOT_EXIST)
            {
                LOG_ERROR("[ChronoProcessRegistry] Cannot delete the pending stop of StoryID={} for {} of "
                          "RecordingGroup {}: {}; it is sent again",
                          std::get<0>(key),
                          std::get<3>(key).empty()
                                  ? (std::get<2>(key) == StopRoleGrapher ? "the grapher" : "the player")
                                  : std::get<3>(key),
                          std::get<1>(key),
                          status);
                ++failed;
                continue;
            }
        }
        deleted.push_back(key);
    }
    std::lock_guard<std::mutex> lock(registryLock);
    std::set<StoryId> stories;
    for(auto const& key: deleted)
    {
        pendingStops.erase(key);
        stories.insert(std::get<0>(key));
    }
    for(auto id: stories) closeStopped(id);
    return failed;
}

void KeeperRegistry::closeStopped(StoryId id)
{
    auto found = activeStories.find(id);
    if(found == activeStories.end())
        return;
    auto const& recording = *found->second;
    if(recording.destroy || recording.phase != StoryRecording::Closing || !recording.rowsKept)
        return;
    for(auto const& start: recording.starts)
        if(!start->done.load(std::memory_order_acquire))
            return;
    for(auto const& process: recording.processes)
        if(pendingStops.count(stopKey(process)) != 0)
            return;
    LOG_INFO("[ChronoProcessRegistry] StoryID={}: every process confirmed its stop", id);
    activeStories.erase(found);
}

int KeeperRegistry::storeStopRows(std::shared_ptr<StoryRecording> const& recording,
                                  std::vector<std::size_t> const& indexes)
{
    std::vector<CatalogPendingStop> missing;
    std::shared_ptr<VisorCatalogStore> store;
    {
        std::lock_guard<std::mutex> lock(registryLock);
        store = catalog;
        for(auto i: indexes)
            if(i < recording->processes.size() && pendingStops.count(stopKey(recording->processes[i])) == 0 &&
               std::none_of(missing.begin(),
                            missing.end(),
                            [&](CatalogPendingStop const& row)
                            { return stopKey(row) == stopKey(recording->processes[i]); }))
                missing.push_back(recording->processes[i]);
    }
    if(missing.empty())
        return CL_SUCCESS;
    if(store)
        if(int status = store->insertPendingStops(missing); status != CL_SUCCESS)
        {
            LOG_ERROR("[ChronoProcessRegistry] Cannot store {} pending stops of StoryID={}: {}; the stop is not sent",
                      missing.size(),
                      recording->id,
                      status);
            return CL_ERR_UNKNOWN;
        }
    std::lock_guard<std::mutex> lock(registryLock);
    for(auto const& row: missing) pendingStops.emplace(stopKey(row), PendingStop{});
    return CL_SUCCESS;
}

std::vector<CatalogPendingStop> KeeperRegistry::stopRowsFor(std::vector<StoryId> const& stories)
{
    std::vector<CatalogPendingStop> rows;
    std::lock_guard<std::mutex> lock(registryLock);
    for(auto id: stories)
    {
        std::set<StopKey> keys;
        // The group's grapher and player, and every keeper registered in it:
        // one may be sent a held start of the story while the release
        // commits.
        auto addGroup = [&](RecordingGroupId g)
        {
            keys.insert(StopKey{id, g, StopRoleGrapher, ""});
            keys.insert(StopKey{id, g, StopRolePlayer, ""});
            if(auto group = recordingGroups.find(g); group != recordingGroups.end())
                for(auto const& [endpoint, process]: group->second.keeperProcesses)
                    if(process.active)
                        keys.insert(StopKey{id, g, StopRoleKeeper, keeperStopEndpoint(process.idCard)});
        };
        if(auto found = activeStories.find(id); found != activeStories.end() && !found->second->destroy)
        {
            auto const& recording = *found->second;
            for(auto const& process: recording.processes) keys.insert(stopKey(process));
            // A story rebuilt after a visor restart: the roster's keepers
            // that have not registered again may still run its pipeline.
            for(auto const& keeper: recording.confirmedKeepers)
                keys.insert(StopKey{id, recording.group, StopRoleKeeper, keeperStopEndpoint(keeper)});
            addGroup(recording.group);
        }
        // A held story with no roster after a visor restart: its earlier
        // start went to its bound group, to keepers the visor cannot name
        // now. Those of them that have not registered again when it is
        // released get no row.
        else if(auto bound = boundGroups.find(id); bound != boundGroups.end())
            addGroup(bound->second);
        for(auto const& key: keys) rows.push_back(stopRow(key));
    }
    return rows;
}

void KeeperRegistry::keepStopRows(std::vector<CatalogPendingStop> const& rows)
{
    if(rows.empty())
        return;
    std::lock_guard<std::mutex> lock(registryLock);
    std::map<StoryId, std::set<StopKey>> byStory;
    for(auto const& row: rows)
    {
        pendingStops.emplace(stopKey(row), PendingStop{});
        byStory[row.story].insert(stopKey(row));
    }
    // A recording whose every process has a row is stopped once none is left.
    for(auto const& [id, keys]: byStory)
        if(auto found = activeStories.find(id); found != activeStories.end() && !found->second->destroy)
        {
            bool all = true;
            for(auto const& process: found->second->processes) all &= keys.count(stopKey(process)) != 0;
            found->second->rowsKept = all;
        }
}

void KeeperRegistry::restorePendingStops(CatalogSnapshot const& snapshot)
{
    std::lock_guard<std::mutex> lock(registryLock);
    for(auto const& row: snapshot.pending_stops) pendingStops.emplace(stopKey(row), PendingStop{});
    if(!snapshot.pending_stops.empty())
        LOG_INFO("[ChronoProcessRegistry] {} stops are owed to processes that had not confirmed them; each is sent "
                 "when its process registers, before its held starts",
                 snapshot.pending_stops.size());
}

int KeeperRegistry::notifyAllGraphersOfStoryDestruction(ChronicleName const& chronicle,
                                                        StoryName const& story,
                                                        StoryId const& id,
                                                        rpc::RpcDeadline const* supplied,
                                                        DestroyCommit const& before_send)
{
    auto deadline =
            supplied ? *supplied : rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    std::vector<std::shared_ptr<DataStoreAdminClient>> clients;
    std::vector<rpc::RpcReservation> reservations;
    std::vector<RecordingGroupId> clientGroups;
    std::shared_ptr<StoryRecording> barrier;
    bool placed = false;
    DestroyGroups groups;
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_DEADLINE_EXCEEDED;
        // A recording, or a destroy in flight, refuses; a destroy that ended
        // unconfirmed is sent again with the same placeholder.
        auto existing = activeStories.find(id);
        if(existing != activeStories.end() && (!existing->second->destroy || existing->second->destroyInFlight))
            return CL_ERR_OUTCOME_UNCONFIRMED;
        for(auto const& group: recordingGroups)
            if(group.second.grapherProcess && group.second.grapherProcess->active)
            {
                clients.push_back(group.second.grapherProcess->adminClient);
                clientGroups.push_back(group.first);
            }
        for(std::size_t i = 0; i < clients.size(); ++i)
        {
            auto t = adminRuntime->runtime.reserve(deadline);
            if(!t)
                return t.status();
            reservations.push_back(std::move(t));
        }
        if(existing != activeStories.end())
            barrier = existing->second;
        else
        {
            barrier = std::make_shared<StoryRecording>();
            barrier->id = id;
            barrier->chronicle = chronicle;
            barrier->story = story;
            barrier->phase = StoryRecording::Closing;
            barrier->generation = ++nextGeneration;
            barrier->destroy = true;
            activeStories.emplace(id, barrier);
            placed = true;
        }
        barrier->destroyInFlight = true;
        // The same registered graphers as the clients above.
        groups = destroyGroups();
    }
    if(before_send)
    {
        std::vector<CatalogPendingDestroy> rows;
        int status = before_send(groups, rows);
        std::lock_guard<std::mutex> lock(registryLock);
        if(status != CL_SUCCESS)
        {
            barrier->destroyInFlight = false;
            auto it = activeStories.find(id);
            if(placed && it != activeStories.end() && it->second == barrier)
                activeStories.erase(it);
            return status;
        }
        knownGroups.insert(groups.unstored.begin(), groups.unstored.end());
        addPendingDestroys(rows);
    }
    // A registered grapher's row of the story, left by an earlier destroy,
    // takes this destroy as its latest send before it goes out: the grapher
    // can finish it and report it before every grapher has answered here.
    std::vector<std::shared_ptr<DestroySend>> sends(clients.size());
    std::vector<std::string> requests(clients.size());
    {
        std::lock_guard<std::mutex> lock(registryLock);
        for(std::size_t i = 0; i < clients.size(); ++i)
            if(auto row = pendingDestroys.find(std::make_pair(id, clientGroups[i])); row != pendingDestroys.end())
            {
                sends[i] = std::make_shared<DestroySend>(clients[i]);
                row->second.sent = sends[i];
                requests[i] = row->second.request;
            }
    }
    std::vector<rpc::RpcPending<int>> pending;
    for(std::size_t i = 0; i < clients.size(); ++i)
        pending.push_back(adminRuntime->runtime.submit<int>(
                std::move(reservations[i]),
                std::make_shared<AdminWork>(
                        clients[i],
                        AdminArguments{AdminAction::DestroyStory, chronicle, story, id, 0, {}, requests[i]},
                        std::make_shared<AdminCompletion>(),
                        shared_from_this())));
    // Once sent, a destroy that any grapher did not confirm stays pending and
    // is sent again later, so the caller is never told it failed: a grapher
    // may have deleted its files, and the next create or acquire of the name
    // finishes it.
    int status = CL_SUCCESS;
    for(std::size_t i = 0; i < pending.size(); ++i)
    {
        auto r = pending[i].wait();
        bool const confirmed = r.reply && *r.reply == CL_SUCCESS;
        if(!confirmed)
            status = CL_ERR_OUTCOME_UNCONFIRMED;
        if(sends[i])
        {
            if(confirmed)
                sends[i]->confirmed.store(true, std::memory_order_release);
            sends[i]->done.store(true, std::memory_order_release);
        }
    }
    {
        // Taken whatever the deadline, as in the start path: the placeholder
        // must not be left marked in flight. Held only briefly.
        std::lock_guard<std::mutex> lock(registryLock);
        barrier->destroyInFlight = false;
        auto it = activeStories.find(id);
        if(status == CL_SUCCESS && it != activeStories.end() && it->second == barrier)
            activeStories.erase(it);
    }
    return status;
}
int KeeperRegistry::notifyAllGraphersOfChronicleDestruction(ChronicleName const& chronicle,
                                                            rpc::RpcDeadline const* supplied,
                                                            DestroyCommit const& before_send)
{
    auto deadline =
            supplied ? *supplied : rpc::RpcDeadline::after(std::chrono::milliseconds(adminRuntime->policy.control_ms));
    std::vector<std::shared_ptr<DataStoreAdminClient>> clients;
    std::vector<rpc::RpcReservation> reservations;
    std::vector<std::shared_ptr<StoryRecording>> covered;
    bool wasPending = false;
    DestroyGroups groups;
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_DEADLINE_EXCEEDED;
        // A destroy in flight refuses; one that ended unconfirmed is sent
        // again. It also covers the placeholders of unconfirmed story
        // destroys in the chronicle; a recording there refuses.
        if(auto marker = chronicleDestructions.find(chronicle); marker != chronicleDestructions.end() && marker->second)
            return CL_ERR_OUTCOME_UNCONFIRMED;
        for(auto const& item: activeStories)
            if(item.second->chronicle == chronicle)
            {
                if(!item.second->destroy || item.second->destroyInFlight)
                    return CL_ERR_OUTCOME_UNCONFIRMED;
                covered.push_back(item.second);
            }
        for(auto const& group: recordingGroups)
            if(group.second.grapherProcess && group.second.grapherProcess->active)
                clients.push_back(group.second.grapherProcess->adminClient);
        for(std::size_t i = 0; i < clients.size(); ++i)
        {
            auto t = adminRuntime->runtime.reserve(deadline);
            if(!t)
                return t.status();
            reservations.push_back(std::move(t));
        }
        wasPending = chronicleDestructions.count(chronicle) != 0;
        chronicleDestructions[chronicle] = true;
        for(auto const& c: covered) c->destroyInFlight = true;
        groups = destroyGroups();
    }
    if(before_send)
    {
        std::vector<CatalogPendingDestroy> rows;
        int status = before_send(groups, rows);
        std::lock_guard<std::mutex> lock(registryLock);
        if(status != CL_SUCCESS)
        {
            for(auto const& c: covered) c->destroyInFlight = false;
            if(wasPending)
                chronicleDestructions[chronicle] = false;
            else
                chronicleDestructions.erase(chronicle);
            return status;
        }
        knownGroups.insert(groups.unstored.begin(), groups.unstored.end());
        addPendingDestroys(rows);
    }
    std::vector<rpc::RpcPending<int>> pending;
    for(std::size_t i = 0; i < clients.size(); ++i)
        pending.push_back(adminRuntime->runtime.submit<int>(
                std::move(reservations[i]),
                std::make_shared<AdminWork>(clients[i],
                                            AdminArguments{AdminAction::DestroyChronicle, chronicle, "", 0, 0, {}},
                                            std::make_shared<AdminCompletion>(),
                                            shared_from_this())));
    // Once sent, a destroy that any grapher did not confirm stays pending and
    // is sent again later, so the caller is never told it failed: a grapher
    // may have deleted its files, and the next create or acquire of the name
    // finishes it.
    int status = CL_SUCCESS;
    for(auto& p: pending)
    {
        auto r = p.wait();
        if(!r.reply || *r.reply != CL_SUCCESS)
            status = CL_ERR_OUTCOME_UNCONFIRMED;
    }
    {
        // A registered grapher's rows of the chronicle's stories keep their
        // sends: the grapher reports only the stories it still had a pipeline
        // for, so a row is cleared by the report of its own destroy_story,
        // which the grapher's next stats message sends again if needed.
        std::lock_guard<std::mutex> lock(registryLock);
        for(auto const& c: covered)
        {
            c->destroyInFlight = false;
            auto it = activeStories.find(c->id);
            if(status == CL_SUCCESS && it != activeStories.end() && it->second == c)
                activeStories.erase(it);
        }
        if(status == CL_SUCCESS)
            chronicleDestructions.erase(chronicle);
        else
            chronicleDestructions[chronicle] = false;
    }
    return status;
}

// Regenerate the request when restoring a row so a report held across a visor
// restart cannot complete the new send. Retries of a live row keep its request.
static std::string newDestroyRequest()
{
    std::random_device random;
    std::string request = std::to_string(random());
    for(unsigned i = 1; i < 4; ++i) request += "-" + std::to_string(random());
    return request;
}

void KeeperRegistry::restoreUnconfirmedDestructions(CatalogSnapshot const& snapshot)
{
    // Only Unconfirmed is #750's marker. A Confirmed destroy was confirmed by
    // every registered grapher and is not sent again; its pending_destroys
    // rows finish it.
    for(auto const& chronicle: snapshot.chronicles)
        if(chronicle.destroyPending == DestroyPending::Unconfirmed)
            restoreUnconfirmedChronicleDestruction(chronicle.name);
    for(auto const& story: snapshot.stories)
        if(story.destroyPending == DestroyPending::Unconfirmed)
            restoreUnconfirmedStoryDestruction(story.chronicle, story.story, story.id);
    std::lock_guard<std::mutex> lock(registryLock);
    knownGroups.insert(snapshot.recording_groups.begin(), snapshot.recording_groups.end());
    for(auto const& row: snapshot.pending_destroys)
        pendingDestroys.emplace(std::make_pair(row.story, row.group),
                                PendingDestroy{row.chronicle, row.story_name, newDestroyRequest(), {}});
    if(!snapshot.pending_destroys.empty())
        LOG_INFO("[ChronoProcessRegistry] {} destroys are pending for recording groups whose grapher was not "
                 "registered; each is sent when that grapher registers",
                 snapshot.pending_destroys.size());
}

KeeperRegistry::DestroyGroups KeeperRegistry::destroyGroups() const
{
    DestroyGroups groups;
    // A group whose grapher registered at some point in this run keeps its
    // entry after the grapher leaves.
    std::set<RecordingGroupId> candidates = knownGroups;
    for(auto const& [id, group]: recordingGroups)
        if(group.grapherProcess)
            candidates.insert(id);
    for(auto id: candidates)
    {
        auto group = recordingGroups.find(id);
        if(group != recordingGroups.end() && group->second.grapherProcess && group->second.grapherProcess->active)
            continue;
        groups.unregistered.push_back(id);
        if(knownGroups.count(id) == 0)
            groups.unstored.push_back(id);
    }
    return groups;
}

void KeeperRegistry::addPendingDestroys(std::vector<CatalogPendingDestroy> const& rows)
{
    std::map<RecordingGroupId, std::vector<std::pair<StoryId, RecordingGroupId>>> late;
    for(auto const& row: rows)
    {
        auto key = std::make_pair(row.story, row.group);
        auto entry =
                pendingDestroys.emplace(key, PendingDestroy{row.chronicle, row.story_name, newDestroyRequest(), {}})
                        .first;
        // Registered after the destroy listed the groups: its registration
        // did not see this row, so it is sent now, as at a registration.
        auto group = recordingGroups.find(row.group);
        if(group != recordingGroups.end() && group->second.grapherProcess && group->second.grapherProcess->active)
        {
            late[row.group].push_back(key);
            ++entry->second.queuedWaves;
        }
    }
    for(auto& [id, keys]: late)
    {
        auto const& grapher = recordingGroups.at(id).grapherProcess;
        std::string name = "grapher " + grapher->idCardString;
        LOG_INFO("[ChronoProcessRegistry] Sending {} pending destroys to {}", keys.size(), name);
        HeldWave wave{HeldRole::Grapher,
                      id,
                      {},
                      grapher->adminClient,
                      {},
                      std::make_shared<HeldTally>(0, name),
                      name,
                      std::chrono::steady_clock::now(),
                      std::move(keys)};
        queueWave(std::move(wave));
    }
}

void KeeperRegistry::attachCatalog(std::shared_ptr<VisorCatalogStore> const& store, FinishedDestroyHandler handler)
{
    std::lock_guard<std::mutex> lock(registryLock);
    catalog = store;
    finishedDestroyHandler = std::move(handler);
    for(auto const& [id, group]: recordingGroups)
        if(group.grapherProcess)
            storeGroup(id);
}

bool KeeperRegistry::hasPendingDestroys(StoryId id)
{
    std::lock_guard<std::mutex> lock(registryLock);
    auto row = pendingDestroys.lower_bound(std::make_pair(id, RecordingGroupId(0)));
    return row != pendingDestroys.end() && row->first.first == id;
}

bool KeeperRegistry::matchesPendingDestroy(RecordingGroupId group, FinishedDestroy const& report)
{
    std::lock_guard<std::mutex> lock(registryLock);
    auto row = pendingDestroys.find({report.first, group});
    return row != pendingDestroys.end() && row->second.request == report.second;
}

void KeeperRegistry::forgetPendingDestroys(RecordingGroupId group, std::vector<StoryId> const& stories)
{
    std::lock_guard<std::mutex> lock(registryLock);
    for(auto id: stories) pendingDestroys.erase(std::make_pair(id, group));
}

void KeeperRegistry::restoreUnconfirmedChronicleDestruction(ChronicleName const& chronicle)
{
    std::lock_guard<std::mutex> lock(registryLock);
    auto marker = chronicleDestructions.find(chronicle);
    if(marker == chronicleDestructions.end())
    {
        chronicleDestructions.emplace(chronicle, false);
        LOG_INFO("[ChronoProcessRegistry] The destroy of Chronicle {} was not confirmed by every grapher; it is sent "
                 "again on the next destroy, create or acquire of the name",
                 chronicle);
    }
}

void KeeperRegistry::restoreUnconfirmedStoryDestruction(ChronicleName const& chronicle,
                                                        StoryName const& story,
                                                        StoryId const& id)
{
    std::lock_guard<std::mutex> lock(registryLock);
    if(activeStories.count(id) != 0)
        return; // a recording or a placeholder for it already
    // The same placeholder a destroy that ended unconfirmed leaves.
    auto barrier = std::make_shared<StoryRecording>();
    barrier->id = id;
    barrier->chronicle = chronicle;
    barrier->story = story;
    barrier->phase = StoryRecording::Closing;
    barrier->generation = ++nextGeneration;
    barrier->destroy = true;
    activeStories.emplace(id, barrier);
    LOG_INFO("[ChronoProcessRegistry] The destroy of Story {}/{} was not confirmed by every grapher; it is sent again "
             "on the next destroy, create or acquire of the name",
             chronicle,
             story);
}

void KeeperRegistry::restoreHeldRecordings(CatalogSnapshot const& snapshot)
{
    std::map<StoryId, CatalogStory const*> names;
    for(auto const& story: snapshot.stories) names.emplace(story.id, &story);
    std::lock_guard<std::mutex> lock(registryLock);
    size_t restored = 0;
    for(auto const& row: snapshot.recordings)
    {
        auto name = names.find(row.story);
        if(name == names.end() || activeStories.count(row.story) != 0)
            continue; // load refuses the first; the second is a destroy placeholder
        // No starts and originalStarts 0: every start sent to this story
        // from now on is a later start, so a release stops each process one
        // was sent to, whatever it answered.
        auto recording = std::make_shared<StoryRecording>();
        recording->id = row.story;
        recording->chronicle = name->second->chronicle;
        recording->story = name->second->story;
        recording->incarnation = name->second->incarnation;
        recording->generation = ++nextGeneration;
        recording->group = row.group;
        recording->confirmedKeepers = row.keepers;
        recording->player = row.player;
        recording->phase = StoryRecording::Active;
        activeStories.emplace(row.story, std::move(recording));
        ++restored;
    }
    // Held stories with no roster: their acquisition rows name the group the
    // earlier start went to. Rows that disagree (an acquire made while a
    // stop to the old group was still owed) are settled by the group most
    // rows name, the lowest id on a tie.
    std::map<StoryId, std::map<RecordingGroupId, size_t>> votes;
    for(auto const& row: snapshot.acquisitions)
        if(activeStories.count(row.story) == 0)
            ++votes[row.story][row.group];
    for(auto const& [story, groups]: votes)
    {
        auto chosen = groups.begin();
        for(auto it = groups.begin(); it != groups.end(); ++it)
            if(it->second > chosen->second)
                chosen = it;
        if(groups.size() > 1)
            LOG_WARNING("[ChronoProcessRegistry] StoryID={} is held on {} recording groups by its acquisition rows; "
                        "binding it to group {}, named by {} of them",
                        story,
                        groups.size(),
                        chosen->first,
                        chosen->second);
        boundGroups[story] = chosen->first;
    }
    if(restored != 0 || !boundGroups.empty())
        LOG_INFO("[ChronoProcessRegistry] Restored {} held stories from the catalog, and {} more with no roster; "
                 "each starts on its own recording group when that group's processes register or it is acquired",
                 restored,
                 boundGroups.size());
}

bool KeeperRegistry::groupCanRecord(RecordingGroupId id) const
{
    auto group = recordingGroups.find(id);
    return group != recordingGroups.end() && group->second.isActive();
}

int KeeperRegistry::finishUnconfirmedDestruction(ChronicleName const& chronicle,
                                                 StoryName const& story,
                                                 rpc::RpcDeadline const& deadline,
                                                 bool& chronicleDestroyed,
                                                 bool& storyDestroyed,
                                                 DestroyCommit const& chronicle_send,
                                                 DestroyCommit const& story_send)
{
    chronicleDestroyed = storyDestroyed = false;
    bool chroniclePending = false;
    std::optional<StoryId> storyPending;
    {
        auto lock = boundedRegistryLock(registryLock, deadline);
        if(!lock.owns_lock())
            return CL_ERR_DEADLINE_EXCEEDED;
        if(auto marker = chronicleDestructions.find(chronicle); marker != chronicleDestructions.end())
        {
            if(marker->second)
                return CL_ERR_OUTCOME_UNCONFIRMED; // in flight
            chroniclePending = true;
        }
        else if(!story.empty())
            for(auto const& item: activeStories)
                if(item.second->destroy && item.second->chronicle == chronicle && item.second->story == story)
                {
                    if(item.second->destroyInFlight)
                        return CL_ERR_OUTCOME_UNCONFIRMED;
                    storyPending = item.first;
                }
    }
    if(!chroniclePending && !storyPending)
        return CL_SUCCESS;
    LOG_INFO("[ChronoProcessRegistry] Sending again the destroy of {} {} that a grapher did not confirm",
             chroniclePending ? "Chronicle" : "Story",
             chroniclePending ? chronicle : chronicle + "/" + story);
    // A grapher registered when the destroy first ran may have left since:
    // the commit gives its group a pending row.
    int status = chroniclePending
                         ? notifyAllGraphersOfChronicleDestruction(chronicle, &deadline, chronicle_send)
                         : notifyAllGraphersOfStoryDestruction(chronicle, story, *storyPending, &deadline, story_send);
    if(status != CL_SUCCESS)
        return CL_ERR_OUTCOME_UNCONFIRMED;
    (chroniclePending ? chronicleDestroyed : storyDestroyed) = true;
    return CL_SUCCESS;
}

int KeeperRegistry::registerGrapherProcess(GrapherRegistrationMsg const& reg_msg)
{
    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    GrapherIdCard grapher_id_card = reg_msg.getGrapherIdCard();
    RecordingGroupId group_id = grapher_id_card.getGroupId();
    ServiceId admin_service_id = reg_msg.getAdminServiceId();

    std::lock_guard<std::mutex> lock(registryLock);
    //re-check state after ther lock is aquired
    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    //find the group that grapher belongs to in the registry
    auto group_iter = recordingGroups.find(group_id);
    if(group_iter == recordingGroups.end())
    {
        auto insert_return =
                recordingGroups.insert(std::pair<RecordingGroupId, RecordingGroup>(group_id, RecordingGroup(group_id)));
        if(false == insert_return.second)
        {
            LOG_ERROR("[ChronoProcessRegistry] keeper registration failed to find RecordingGroup {}", group_id);
            return chronolog::CL_ERR_UNKNOWN;
        }
        else
        {
            group_iter = insert_return.first;
        }
    }

    RecordingGroup& recording_group = ((*group_iter).second);

    // it is possible that the Registry still retains the record of the previous re-incarnation of the grapher process
    // check for this case and clean up the leftover record...

    std::stringstream id_string;
    id_string << grapher_id_card;
    if(recording_group.grapherProcess != nullptr)
    {
        // start delayed destruction for the lingering Adminclient to be safe...

        auto grapher_process = recording_group.grapherProcess;
        if(grapher_process->active)
        {
            // start delayed destruction for the lingering Adminclient to be safe...

            std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                    std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));

            recording_group.startDelayedGrapherExit(*grapher_process, delayedExitTime);
        }
        else
        {
            //check if any existing delayed exit grapher processes can be cleared...
            std::time_t current_time =
                    std::chrono::high_resolution_clock::to_time_t(std::chrono::high_resolution_clock::now());
            recording_group.clearDelayedExitGrapher(*grapher_process, current_time);
        }

        if(grapher_process->delayedExitGrapherClients.empty())
        {
            LOG_INFO("[ChronoProcessRegistry] registerGrapherProcess has destroyed old entry for grapher {}",
                     chl::to_string(grapher_id_card));
            grapher_process.reset();
            recording_group.grapherProcess = nullptr;
        }
        else
        {
            LOG_INFO("[ChronoProcessRegistry] registration for Grapher{} cant's proceed as previous grapherClient "
                     "isn't yet "
                     "dismantled",
                     chl::to_string(grapher_id_card));
            return chronolog::CL_ERR_UNKNOWN;
        }
    }

    //create a client of the new grapher's DataStoreAdminService listenning at adminServiceId

    std::string service_na_string;
    admin_service_id.get_service_as_string(service_na_string);

    auto collectionClient = DataStoreAdminClient::CreateDataStoreAdminClient(adminRuntime,
                                                                             service_na_string,
                                                                             admin_service_id.getProviderId());
    if(nullptr == collectionClient)
    {
        LOG_ERROR("[ChronoProcessRegistry] Register Grapher {} failed to create DataStoreAdminClient for {}: "
                  "provider_id={}",
                  chl::to_string(grapher_id_card),
                  chl::to_string(admin_service_id));
        return chronolog::CL_ERR_UNKNOWN;
    }

    //now create a new GrapherProcessEntry with the new DataAdminclient
    recording_group.grapherProcess = std::make_shared<GrapherProcessEntry>(grapher_id_card, admin_service_id);
    recording_group.grapherProcess->adminClient = collectionClient;
    recording_group.grapherProcess->active = true;

    LOG_INFO("[ChronoProcessRegistry] Register grapher {} created DataStoreAdminClient for {}",
             chl::to_string(grapher_id_card),
             chl::to_string(admin_service_id));

    LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} has a grappher and  {} keepers",
             recording_group.groupId,
             recording_group.keeperProcesses.size());

    // now that communnication with the Grapher is established and we are still holding registryLock
    // check if the group is ready for active group rotation
    if(recording_group.isActive())
    {
        add_active_group(activeGroups, &recording_group);
    }

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());
    // we still holding registryLock
    // update registryState if needed
    if(activeGroups.size() > 0)
    {
        registryState = RUNNING;
    }
    // A grapher that registers again, or registers first after a visor
    // restart, gets its group's pending destroys and then the stories its
    // group still records. A group seen for the first time is stored.
    storeGroup(group_id);
    queueHeldStarts(HeldRole::Grapher, group_id, {}, collectionClient, "grapher " + chl::to_string(grapher_id_card));
    return chronolog::CL_SUCCESS;
}
/////////////////

int KeeperRegistry::unregisterGrapherProcess(GrapherIdCard const& grapher_id_card)
{
    std::lock_guard<std::mutex> lock(registryLock);
    //check again after the lock is acquired

    auto group_iter = recordingGroups.find(grapher_id_card.getGroupId());
    if(group_iter == recordingGroups.end())
    {
        return chronolog::CL_SUCCESS;
    }

    RecordingGroup& recording_group = ((*group_iter).second);

    // we are about to unregister the grapher so the group can't perform recording duties
    // if it were an active recordingGroup before remove it from rotation
    if(recording_group.isActive())
    {
        //INNA: what do we do with any active Stories that this group were recordng? force release them and notify clients?
        // wait for the new grapher?
        remove_active_group(activeGroups, &recording_group);
        LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} is not active; activeGroups.size{}",
                 recording_group.groupId,
                 activeGroups.size());
    }

    if(recording_group.grapherProcess != nullptr && recording_group.grapherProcess->active)
    {
        // start delayed destruction for the lingering Adminclient to be safe...
        // to prevent the case of deleting the keeperAdminClient while it might be waiting for rpc response on the
        // other thread

        std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));
        LOG_INFO("[ChronoProcessRegistry] starting delayedExit for grapher {} delayedExitTime={}",
                 recording_group.grapherProcess->idCardString,
                 std::ctime(&delayedExitTime));

        recording_group.startDelayedGrapherExit(*(recording_group.grapherProcess), delayedExitTime);
    }

    // now that we are still holding registryLock
    // update registryState if needed
    LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} has no grapher and  {} keepers",
             recording_group.groupId,
             recording_group.keeperProcesses.size());

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());

    // update registryState in case this was the last active recordingGroup
    if(!is_shutting_down() && activeGroups.size() == 0)
    {
        registryState = INITIALIZED;
    }

    return chronolog::CL_SUCCESS;
}

} //namespace chronolog

namespace
{
// Deletes the pending_destroys rows a grapher reported finished, on an
// RpcRuntime worker: the stats handler runs on a ULT, and each delete takes
// the store's mutex and syncs.
// It counts as one of the held sends while it lives (`release`).
struct FinishedDestroysWork final: chl::rpc::OwnedRpcWork<int>
{
    chl::KeeperRegistry::FinishedDestroyHandler handler;
    chl::RecordingGroupId group;
    std::vector<chl::FinishedDestroy> stories;
    std::function<void()> release;
    FinishedDestroysWork(chl::KeeperRegistry::FinishedDestroyHandler h,
                         chl::RecordingGroupId g,
                         std::vector<chl::FinishedDestroy> s,
                         std::function<void()> r)
        : handler(std::move(h))
        , group(g)
        , stories(std::move(s))
        , release(std::move(r))
    {}
    ~FinishedDestroysWork() override { release(); }
    chl::rpc::RpcResult<int> run(chl::rpc::OperationContext& context) override
    {
        if(!context.tryBeginDispatch())
            return {chl::CL_ERR_DEADLINE_EXCEEDED, false, std::nullopt};
        int status = handler(group, stories, context.deadline());
        return {status, true, status};
    }
};
} // namespace

int chl::KeeperRegistry::answerGrapherStats(GrapherStatsMsg const& stats)
{
    if(is_shutting_down())
        return CL_ERR_UNKNOWN;
    RecordingGroupId const id = stats.getGrapherIdCard().getGroupId();
    std::vector<FinishedDestroy> finished;
    FinishedDestroyHandler handler;
    {
        std::lock_guard<std::mutex> lock(registryLock);
        auto group = recordingGroups.find(id);
        if(group == recordingGroups.end())
            return CL_ERR_NOT_REGISTERED;
        auto& grapher = group->second.grapherProcess;
        if(!grapher || !grapher->active || !(grapher->idCard == stats.getGrapherIdCard()))
            return CL_ERR_NOT_REGISTERED;
        grapher->lastStatsTime = std::chrono::steady_clock::now().time_since_epoch().count();
        grapher->activeStoryCount = stats.getActiveStoryCount();
        queueStopResend(HeldRole::Grapher, id, {}, grapher->adminClient, "", "grapher " + grapher->idCardString);
        for(auto const& report: stats.getFinishedDestroys())
        {
            auto row = pendingDestroys.find({report.first, id});
            if(row == pendingDestroys.end() || row->second.request != report.second || !row->second.sent ||
               row->second.sent->client != grapher->adminClient)
                continue;
            auto& sent = *row->second.sent;
            // done first: the completion stores confirmed before done, so a
            // send answered between the two loads is seen as confirmed.
            bool const done = sent.done.load(std::memory_order_acquire);
            if(sent.confirmed.load(std::memory_order_acquire))
                finished.push_back(report);
            else if(!done)
                // The grapher may have finished this send and reported it
                // before its answer was read here. The entry is taken all the
                // same, and the row is sent again once the send is answered.
                sent.reportTaken = true;
        }
        // A row whose send to this grapher failed, was given up for want of
        // a slot, or had a report taken while it was out, is sent again now,
        // once per stats interval.
        std::vector<std::pair<StoryId, RecordingGroupId>> resend;
        for(auto& [key, row]: pendingDestroys)
            if(key.second == id && needsSend(row, grapher->adminClient) &&
               std::none_of(finished.begin(),
                            finished.end(),
                            [&](auto const& report) { return report.first == key.first; }))
            {
                resend.push_back(key);
                ++row.queuedWaves;
            }
        if(!resend.empty())
        {
            std::string name = "grapher " + grapher->idCardString;
            LOG_INFO("[ChronoProcessRegistry] Sending {} pending destroys to {} again", resend.size(), name);
            queueWave(HeldWave{HeldRole::Grapher,
                               id,
                               {},
                               grapher->adminClient,
                               {},
                               std::make_shared<HeldTally>(0, name),
                               name,
                               std::chrono::steady_clock::now(),
                               std::move(resend)});
        }
        if(finished.empty())
            return CL_SUCCESS;
        handler = finishedDestroyHandler;
        if(!handler)
            return CL_ERR_UNKNOWN;
        // The deletes take a slot within the held budget, as a resend does,
        // so they never take one a client acquire needs.
        if(heldQueue->inFlight.load(std::memory_order_acquire) >= heldBudget())
            return CL_ERR_UNKNOWN;
        heldQueue->inFlight.fetch_add(1, std::memory_order_acq_rel);
    }
    auto release = [queue = heldQueue] { queue->inFlight.fetch_sub(1, std::memory_order_acq_rel); };
    // The handler runs on a ULT of the registry's engine, which has two
    // handler streams: the wait, including the one for operationMutex, is
    // kept short and well under attempt_ms, so a slow acquire holding the
    // mutex cannot hold the keepers' stats and registrations behind it. A
    // grapher answered CL_ERR_UNKNOWN reports again with its next message.
    auto budget = std::min(std::chrono::milliseconds(300),
                           std::chrono::milliseconds(std::max<uint64_t>(adminRuntime->policy.attempt_ms / 4, 1)));
    auto deadline = rpc::RpcDeadline::after(budget);
    auto token = adminRuntime->runtime.reserve(deadline);
    if(!token)
    {
        release();
        return CL_ERR_UNKNOWN;
    }
    auto result = adminRuntime->runtime
                          .submit<int>(std::move(token),
                                       std::make_shared<FinishedDestroysWork>(std::move(handler),
                                                                              id,
                                                                              std::move(finished),
                                                                              std::move(release)))
                          .wait();
    return result.reply && *result.reply == CL_SUCCESS ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

/////////////////

int chl::KeeperRegistry::registerPlayerProcess(chl::PlayerRegistrationMsg const& reg_msg)
{
    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    chl::PlayerIdCard id_card = reg_msg.getPlayerIdCard();
    chl::RecordingGroupId group_id = id_card.getGroupId();
    chl::ServiceId admin_service_id = reg_msg.getAdminServiceId();

    std::lock_guard<std::mutex> lock(registryLock);
    if(is_shutting_down())
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    //find the recording group that new player process belongs to or create one
    auto group_iter = recordingGroups.find(group_id);
    if(group_iter == recordingGroups.end())
    {
        auto insert_return = recordingGroups.insert(
                std::pair<chl::RecordingGroupId, chl::RecordingGroup>(group_id, chl::RecordingGroup(group_id)));
        if(false == insert_return.second)
        {
            LOG_ERROR("[ChronoProcessRegistry] player registration failed to find RecordingGroup {}", group_id);
            return chronolog::CL_ERR_UNKNOWN;
        }
        else
        {
            group_iter = insert_return.first;
        }
    }

    chl::RecordingGroup& recording_group = ((*group_iter).second);

    // it is possible that the Registry still retains the record of the previous re-incarnation of the player process
    // check for this case and clean up the leftover record...

    if(recording_group.playerProcess != nullptr)
    {
        // start delayed destruction for the lingering Adminclient to be safe...

        auto player_process = recording_group.playerProcess;
        if(player_process->active)
        {
            // start delayed destruction for the lingering Adminclient to be safe...

            std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                    std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));

            recording_group.startDelayedPlayerExit(*player_process, delayedExitTime);
        }
        else
        {
            //check if any existing delayed exit player processes can be cleared...
            std::time_t current_time =
                    std::chrono::high_resolution_clock::to_time_t(std::chrono::high_resolution_clock::now());
            recording_group.clearDelayedExitPlayer(*player_process, current_time);
        }

        if(player_process->delayedExitPlayerClients.empty())
        {
            LOG_INFO("[ChronoProcessRegistry] registerplayerProcess has destroyed old entry for player {}",
                     chl::to_string(id_card));
            player_process.reset();
            recording_group.playerProcess = nullptr;
        }
        else
        {
            LOG_INFO("[ChronoProcessRegistry] registration for Player{} cant's proceed as previous playerClient isn't "
                     "yet "
                     "dismantled",
                     chl::to_string(id_card));

            return chronolog::CL_ERR_UNKNOWN;
        }
    }

    //create a client of the new player's DataStoreAdminService listenning at adminServiceId
    std::string service_na_string;
    admin_service_id.get_service_as_string(service_na_string);

    LOG_DEBUG("[ChronoProcessRegistry] creating AdminClient for service_na_string {}", service_na_string);

    auto collectionClient = chl::DataStoreAdminClient::CreateDataStoreAdminClient(adminRuntime,
                                                                                  service_na_string,
                                                                                  admin_service_id.getProviderId());
    if(nullptr == collectionClient)
    {
        LOG_ERROR("[ChronoProcessRegistry] Register Player {} failed to create DataStoreAdminClient for {}",
                  chl::to_string(id_card),
                  chl::to_string(admin_service_id));
        return chronolog::CL_ERR_UNKNOWN;
    }

    //now create a new GrapherProcessEntry with the new DataAdminclient
    recording_group.playerProcess = std::make_shared<chl::PlayerProcessEntry>(id_card, admin_service_id);
    recording_group.playerProcess->adminClient = collectionClient;
    recording_group.playerProcess->active = true;

    LOG_INFO("[ChronoProcessRegistry] Register Player {} created DataStoreAdminClient for {}",
             chl::to_string(id_card),
             chl::to_string(admin_service_id));

    // now that communnication with the Player is established and we are still holding registryLock
    // check if the group is ready for active group rotation

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());
    // we still holding registryLock
    // update registryState if needed
    if(activeGroups.size() > 0)
    {
        registryState = RUNNING;
    }
    // The player gets each held story with its stored roster, without
    // waiting for a keeper of the group to register.
    queueHeldStarts(HeldRole::Player, group_id, {}, collectionClient, "player " + chl::to_string(id_card));
    return chronolog::CL_SUCCESS;
}
/////////////////

int chl::KeeperRegistry::unregisterPlayerProcess(chl::PlayerIdCard const& id_card)
{
    std::lock_guard<std::mutex> lock(registryLock);

    auto group_iter = recordingGroups.find(id_card.getGroupId());
    if(group_iter == recordingGroups.end())
    {
        return chronolog::CL_SUCCESS;
    }

    RecordingGroup& recording_group = ((*group_iter).second);

    // we are about to unregister the player so the group can't perform playback duties

    // TODO: handle the case by notifying the clients that playback service is not available...


    if(recording_group.playerProcess != nullptr && recording_group.playerProcess->active)
    {
        // start delayed destruction for the lingering Adminclient to be safe...
        // to prevent the case of deleting the AdminClient while it might be waiting for rpc response on the
        // other thread

        std::time_t delayedExitTime = std::chrono::high_resolution_clock::to_time_t(
                std::chrono::high_resolution_clock::now() + std::chrono::seconds(delayedDataAdminExitSeconds));
        LOG_INFO("[ChronoProcessRegistry] starting delayedExit for player {} delayedExitTime={}",
                 recording_group.playerProcess->idCardString,
                 std::ctime(&delayedExitTime));

        recording_group.startDelayedPlayerExit(*(recording_group.playerProcess), delayedExitTime);
    }

    // now that we are still holding registryLock
    // update registryState if needed
    LOG_INFO("[ChronoProcessRegistry] RecordingGroup {} has no chrono_player ", recording_group.groupId);

    LOG_INFO("[ChronoProcessRegistry]  has {} activeGroups; {} RecordingGroups ",
             activeGroups.size(),
             recordingGroups.size());

    // update registryState in case this was the last active recordingGroup
    if(!is_shutting_down() && activeGroups.size() == 0)
    {
        registryState = INITIALIZED;
    }

    return chronolog::CL_SUCCESS;
}

int chl::KeeperRegistry::answerPlayerStats(PlayerStatsMsg const& stats)
{
    if(is_shutting_down())
        return CL_ERR_UNKNOWN;
    std::lock_guard<std::mutex> lock(registryLock);
    auto group = recordingGroups.find(stats.getPlayerIdCard().getGroupId());
    if(group == recordingGroups.end())
        return CL_ERR_NOT_REGISTERED;
    auto& player = group->second.playerProcess;
    if(!player || !player->active || !(player->idCard == stats.getPlayerIdCard()))
        return CL_ERR_NOT_REGISTERED;
    player->lastStatsTime = std::chrono::steady_clock::now().time_since_epoch().count();
    queueStopResend(HeldRole::Player,
                    stats.getPlayerIdCard().getGroupId(),
                    {},
                    player->adminClient,
                    "",
                    "player " + player->idCardString);
    return CL_SUCCESS;
}


///////////////

bool chl::RecordingGroup::isActive() const
{
    //TODO: we might add a check for time since the last stats message received from
    // the processes listed as active

    if(grapherProcess != nullptr && grapherProcess->active && activeKeeperCount > 0)
    {
        LOG_DEBUG("[ChronoProcessRegistry RecordingGroup {} is active", groupId);
        return true;
    }
    else
    {
        LOG_DEBUG("[ChronoProcessRegistry] RecordingGroup {} is not active", groupId);
        return false;
    }
}

void chl::RecordingGroup::startDelayedGrapherExit(chl::GrapherProcessEntry& grapher_process,
                                                  std::time_t delayedExitTime)
{
    grapher_process.active = false;

    LOG_INFO("[ChronoProcessRegistry] recording_group {} starts delayedExit for {}",
             groupId,
             grapher_process.idCardString);
    if(grapher_process.adminClient != nullptr)
    {
        grapher_process.delayedExitGrapherClients.push_back(
                std::pair<std::time_t, std::shared_ptr<chl::DataStoreAdminClient>>(delayedExitTime,
                                                                                   grapher_process.adminClient));
        grapher_process.adminClient = nullptr;
    }
}

void chl::RecordingGroup::clearDelayedExitGrapher(chl::GrapherProcessEntry& grapher_process, std::time_t current_time)
{
    while(!grapher_process.delayedExitGrapherClients.empty() &&
          (current_time >= grapher_process.delayedExitGrapherClients.front().first))
    {
        LOG_INFO("[ChronoProcessRegistry] recording_Group {}, destroys delayed dataAdmindClient for {}",
                 groupId,
                 grapher_process.idCardString);
        auto dataStoreClientPair = grapher_process.delayedExitGrapherClients.front();
        if(dataStoreClientPair.second != nullptr)
        {
            dataStoreClientPair.second.reset();
        }
        grapher_process.delayedExitGrapherClients.pop_front();
    }
}

void chl::RecordingGroup::startDelayedPlayerExit(chl::PlayerProcessEntry& player_process, std::time_t delayedExitTime)
{
    player_process.active = false;

    LOG_INFO("[ChronoProcessRegistry] recording_group {} starts delayedExit for {}",
             groupId,
             player_process.idCardString);
    if(player_process.adminClient != nullptr)
    {
        player_process.delayedExitPlayerClients.push_back(
                std::pair<std::time_t, std::shared_ptr<chl::DataStoreAdminClient>>(delayedExitTime,
                                                                                   player_process.adminClient));
        player_process.adminClient = nullptr;
    }
}

void chl::RecordingGroup::clearDelayedExitPlayer(chl::PlayerProcessEntry& player_process, std::time_t current_time)
{
    while(!player_process.delayedExitPlayerClients.empty() &&
          (current_time >= player_process.delayedExitPlayerClients.front().first))
    {
        LOG_INFO("[ChronoProcessRegistry] recording_Group {}, destroys delayed dataAdmindClient for {}",
                 groupId,
                 player_process.idCardString);
        auto dataStoreClientPair = player_process.delayedExitPlayerClients.front();
        if(dataStoreClientPair.second != nullptr)
        {
            dataStoreClientPair.second.reset();
        }
        player_process.delayedExitPlayerClients.pop_front();
    }
}


void chl::RecordingGroup::startDelayedKeeperExit(chl::KeeperProcessEntry& keeper_process, std::time_t delayedExitTime)
{
    // we mark the keeperProcessEntry as inactive and set the time it would be safe to delete.
    // we delay the destruction of the keeperEntry & keeperAdminClient by 5 secs
    // to prevent the case of deleting the keeperAdminClient while it might be waiting for rpc response on the
    // other thread

    if(keeper_process.active)
        activeKeeperCount -= 1;
    keeper_process.active = false;

    LOG_INFO("[ChronoProcessRegistry] recording_group {} starts delayedExit for {}",
             groupId,
             keeper_process.idCardString);
    if(keeper_process.keeperAdminClient != nullptr)
    {
        keeper_process.delayedExitClients.push_back(
                std::pair<std::time_t, std::shared_ptr<chl::DataStoreAdminClient>>(delayedExitTime,
                                                                                   keeper_process.keeperAdminClient));
        keeper_process.keeperAdminClient = nullptr;
    }
}

void chl::RecordingGroup::clearDelayedExitKeeper(chl::KeeperProcessEntry& keeper_process, std::time_t current_time)
{
    while(!keeper_process.delayedExitClients.empty() &&
          (current_time >= keeper_process.delayedExitClients.front().first))
    {
        LOG_INFO("[ChronoProcessRegistry] recording_group {} destroys delayed dataAdminClient for {}",
                 groupId,
                 keeper_process.idCardString);
        auto dataStoreClientPair = keeper_process.delayedExitClients.front();
        if(dataStoreClientPair.second != nullptr)
        {
            dataStoreClientPair.second.reset();
        }
        keeper_process.delayedExitClients.pop_front();
    }
}
