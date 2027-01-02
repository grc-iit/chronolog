#include <signal.h>
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <unistd.h>
#include <cmd_arg_parse.h>
#include <KeeperRegistry.h>
#include <VisorClientPortal.h>
#include <ConfigurationManager.h>
#include <ChronoVisorConfiguration.h>
#include <SqliteCatalogStore.h>
#include <VisorForgetGroups.h>
#include <WalMountCheck.h>
#include <private/LifecycleStep.h>
#include <private/ServiceLifecycle.h>
#include <private/LifecyclePublisher.h>
#include <private/ManagedStopBarrier.h>
#include <private/StopRounds.h>
namespace chl = chronolog;
namespace rpc = chronolog::rpc;
using namespace std::chrono_literals;
namespace
{
volatile sig_atomic_t stop_requests = 0;
void request_stop(int)
{
    if(stop_requests < SIG_ATOMIC_MAX)
        ++stop_requests;
}
std::string address(chl::RPCProviderConf const& conf)
{
    return conf.PROTO_CONF + "://" + conf.IP + ":" + std::to_string(conf.BASE_PORT);
}
int record_sending_port(chl::VisorConfiguration const& conf, std::string const& sender)
{
    unsigned port = 0;
    auto const colon = sender.rfind(':');
    if(colon == std::string::npos)
        return chl::CL_ERR_INVALID_ARG;
    auto const decoded = std::from_chars(sender.data() + colon + 1, sender.data() + sender.size(), port);
    if(decoded.ec != std::errc{} || decoded.ptr != sender.data() + sender.size() || port == 0 || port > UINT16_MAX)
        return chl::CL_ERR_INVALID_ARG;

    // The responder owns the reply retry. Keep at least Mercury's default
    // because another service may still use it even when the visor uses 10 s.
    unsigned retryMs = 120000;
    if(char const* value = std::getenv("NA_OFI_OP_RETRY_TIMEOUT"))
    {
        unsigned parsed = 0;
        auto const end = value + std::strlen(value);
        auto result = std::from_chars(value, end, parsed);
        if(result.ec == std::errc{} && result.ptr == end)
            retryMs = std::max(retryMs, parsed);
    }
    auto const retentionSeconds =
            (uint64_t(retryMs) + std::max(conf.RPC_POLICY.control_ms, conf.RPC_POLICY.shutdown_ms) + 999) / 1000;
    auto const now =
            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch())
                    .count();
    std::string const path = conf.CATALOG_DB_PATH + ".sender-ports";
    std::map<unsigned, int64_t> recent;
    {
        std::ifstream input(path);
        unsigned previous;
        int64_t replacedAt;
        auto const cutoff = now - static_cast<int64_t>(retentionSeconds);
        while(input >> previous >> replacedAt)
            // Zero identifies the last successful bind, even after a long run.
            if(previous > 0 && previous <= UINT16_MAX && (replacedAt == 0 || replacedAt >= cutoff))
                recent[previous] = replacedAt == 0 ? now : replacedAt;
    }
    if(recent.count(port))
    {
        LOG_ERROR("[ChronoVisor] Refusing startup on recent sending port {} in {}; restart the visor", port, path);
        return chl::CL_ERR_NO_CONNECTION;
    }
    recent.emplace(port, 0);
    auto const temporary = path + "." + std::to_string(getpid()) + ".tmp";
    std::ofstream output(temporary);
    for(auto const& [savedPort, replacedAt]: recent) output << savedPort << ' ' << replacedAt << '\n';
    output.close();
    std::error_code error;
    if(output)
        std::filesystem::rename(temporary, path, error);
    if(!output || error)
    {
        std::filesystem::remove(temporary, error);
        LOG_WARNING("[ChronoVisor] Cannot update sending port history {}", path);
    }
    return chl::CL_SUCCESS;
}
// Warns about placing the SQLite catalog on a shared or network file system.
// The directory may not exist yet, so inspect its nearest existing ancestor.
void check_catalog_mount(std::string const& catalog_db_path)
{
    std::string const dir = chl::nearestExistingDirectory(catalog_db_path);
    chl::WalMountInfo info;
    int err = chl::inspectWalDirectory(dir, info);
    if(err != 0)
    {
        LOG_WARNING("[ChronoVisor] Cannot inspect the file system of catalog directory {}: {}",
                    dir,
                    std::strerror(err));
        return;
    }
    if(info.shared_or_network)
    {
        LOG_WARNING(
                "[ChronoVisor] Catalog database {} is on {}: use a local disk for the catalog's SQLite file locking "
                "and fsync",
                catalog_db_path,
                info.fs_name);
    }
}
struct VisorData
{
    chl::VisorConfiguration conf;
    std::shared_ptr<rpc::NativeProcessGeneration> generation = std::make_shared<rpc::NativeProcessGeneration>(3);
    std::array<std::unique_ptr<rpc::NativeMidRuntime>, 3> mids;
    std::shared_ptr<chl::KeeperRegistry> registry;
    std::shared_ptr<chl::SqliteCatalogStore> catalog;
    chl::VisorClientPortal portal;
    std::array<std::shared_ptr<rpc::LifecycleStep>, 3> initialized;
    std::shared_ptr<rpc::LifecycleStep> publicFile, finalPermit;
    std::atomic<bool> retirementReady{false}, cleanupComplete{false};
    bool publicSettled = false, publicProved = false, finalProved = false;
    VisorData(chl::VisorConfiguration const& conf,
              std::shared_ptr<rpc::RpcRuntime> const& actual,
              std::shared_ptr<chl::SqliteCatalogStore> const& catalog)
        : conf(conf)
        , registry(chl::KeeperRegistry::CreateOwned(conf.RPC_POLICY, actual))
        , catalog(catalog)
        , portal(catalog)
    {
        for(auto& mid: mids) mid = std::make_unique<rpc::NativeMidRuntime>(generation);
    }
};
} // namespace
int main(int argc, char** argv)
{
    setenv("NA_OFI_OP_RETRY_TIMEOUT", "10000", 0);
    setenv("FI_TCP_MAX_SAVED", "1024", 0);
    auto startupEntered = rpc::RpcDeadline::Clock::now();
    signal(SIGTERM, request_stop);
    std::vector<chl::RecordingGroupId> forgottenGroups;
    std::string forgetError;
    if(chl::takeForgetRecordingGroups(argc, argv, forgottenGroups, forgetError) != chl::CL_SUCCESS)
    {
        std::cerr << "[ChronoVisor] " << forgetError << std::endl;
        return 1;
    }
    auto config = parse_conf_path_arg(argc, argv);
    if(config.empty())
        return 1;
    chl::ConfigurationManager manager(config);
    chl::VisorConfiguration conf;
    if(conf.parseJsonConf(manager.VISOR_JSON_CONF) != chl::CL_SUCCESS)
        return 1;
    if(chl::chrono_monitor::initialize(conf.VISOR_LOG_CONF.LOGTYPE,
                                       conf.VISOR_LOG_CONF.LOGFILE,
                                       conf.VISOR_LOG_CONF.LOGLEVEL,
                                       conf.VISOR_LOG_CONF.LOGNAME,
                                       conf.VISOR_LOG_CONF.LOGFILESIZE,
                                       conf.VISOR_LOG_CONF.LOGFILENUM,
                                       conf.VISOR_LOG_CONF.FLUSHLEVEL) != 0)
        return 1;
    check_catalog_mount(conf.CATALOG_DB_PATH);
    // The catalog is opened before any service exists; its rows are loaded
    // below, before any service listens, so no request sees a partial catalog.
    auto catalog = std::make_shared<chl::SqliteCatalogStore>(conf.CATALOG_DB_PATH);
    if(catalog->open() != chl::CL_SUCCESS)
    {
        LOG_ERROR("[ChronoVisor] Cannot open the catalog database {}; exiting", conf.CATALOG_DB_PATH);
        return 1;
    }
    // Before the load, so memory is built from what is left. The refusal is
    // logged there.
    if(chl::forgetRecordingGroups(*catalog, forgottenGroups) != chl::CL_SUCCESS)
    {
        catalog->close();
        return 1;
    }
    auto publisher = rpc::LifecyclePublisher::Create(config);
    rpc::LifecycleRecord lifecycle;
    auto startup = rpc::RpcDeadline::fromStart(startupEntered, std::chrono::milliseconds(conf.RPC_POLICY.startup_ms));
    auto actual = std::make_shared<rpc::RpcRuntime>(conf.RPC_SLOTS);
    auto data = std::make_shared<VisorData>(conf, actual, catalog);
    chl::CatalogSnapshot loaded;
    data->portal.core()->leaseSecs = static_cast<uint32_t>(conf.ACQUISITION_LEASE_SECS);
    data->portal.core()->taskClaimMaxSecs = conf.TASK_CLAIM_MAX_SECS;
    int startupStatus = data->portal.LoadCatalog(loaded);
    // Checked after the load returns: a slow load is not interrupted.
    if(startupStatus == chl::CL_SUCCESS && startup.expired())
    {
        LOG_ERROR("[ChronoVisor] Loading the catalog {} took longer than startup_ms ({} ms)",
                  conf.CATALOG_DB_PATH,
                  conf.RPC_POLICY.startup_ms);
        startupStatus = chl::CL_ERR_DEADLINE_EXCEEDED;
    }
    if(startupStatus != chl::CL_SUCCESS)
    {
        LOG_ERROR("[ChronoVisor] Cannot load the catalog database {}: {}", conf.CATALOG_DB_PATH, startupStatus);
        catalog->close();
        actual->drain(rpc::RpcDeadline::after(std::chrono::milliseconds(conf.RPC_POLICY.shutdown_ms)));
        return 1;
    }
    LOG_INFO("[ChronoVisor] Loaded {} chronicles, {} stories, {} clients and {} acquisitions from the catalog {}",
             loaded.chronicles.size(),
             loaded.stories.size(),
             loaded.clients.size(),
             loaded.acquisitions.size(),
             conf.CATALOG_DB_PATH);
    data->registry->restoreUnconfirmedDestructions(loaded);
    data->registry->restoreHeldRecordings(loaded);
    data->registry->restorePendingStops(loaded);
    data->portal.core()->bindRegistry(data->registry);
    actual->retainOwner(data,
                        [data, publisher]
                        {
                            while(!data->retirementReady.load(std::memory_order_acquire) ||
                                  data->portal.core()->incomingRequests.load(std::memory_order_acquire) != 0)
                                std::this_thread::sleep_for(1ms);
                            // Finalize each MID before releasing the Thallium objects it owns.
                            // Cleanup releases the last reference after those objects are gone.
                            // The portal fence includes task claim handlers on either pool.
                            data->mids[1]->finalize();
                            data->portal.core()->releaseOwnedServices();
                            data->mids[1]->awaitApplicationReferences();
                            data->mids[1]->cleanup();
                            data->catalog->close();
                            data->mids[2]->finalize();
                            data->registry->releaseOwnedAdminDescriptors();
                            data->mids[2]->awaitApplicationReferences();
                            data->mids[2]->cleanup();
                            data->mids[0]->finalize();
                            data->registry->releaseOwnedRegistryService();
                            data->mids[0]->awaitApplicationReferences();
                            data->mids[0]->cleanup();
                            data->cleanupComplete.store(true, std::memory_order_release);
                            // Every status step ran on this C32 and settled before
                            // this callback could start. Write the final snapshot.
                            publisher->publishTerminal(rpc::LifecyclePublisher::record(
                                    rpc::ShutdownState::Stopped,
                                    chl::CL_SUCCESS,
                                    0,
                                    {},
                                    data->generation->snapshot(),
                                    data->portal.core()->incomingRequests.load(std::memory_order_acquire)));
                        });
    auto initialize = [&](unsigned index, rpc::NativeMidSpec spec, std::function<int()> setup)
    {
        int result = rpc::startLifecycleStep(*actual,
                                             startup,
                                             data->initialized[index],
                                             data,
                                             [data, index, spec = std::move(spec), setup = std::move(setup)]() mutable
                                             {
                                                 int result = data->mids[index]->initialize(std::move(spec));
                                                 return result == chl::CL_SUCCESS ? setup() : result;
                                             });
        return result == chl::CL_SUCCESS ? rpc::waitLifecycleStep(data->initialized[index], startup, &stop_requests)
                                         : result;
    };
    if(startupStatus == chl::CL_SUCCESS)
    {
        auto const& registry = conf.VISOR_KEEPER_REGISTRY_SERVICE_CONF;
        startupStatus = initialize(2,
                                   {registry.PROTO_CONF + "://" + registry.IP, MARGO_CLIENT_MODE, 1},
                                   [data] { return record_sending_port(data->conf, data->mids[2]->engine()->self()); });
    }
    if(startupStatus == chl::CL_SUCCESS)
        startupStatus = initialize(0,
                                   {address(conf.VISOR_KEEPER_REGISTRY_SERVICE_CONF), MARGO_SERVER_MODE, 2},
                                   [data]
                                   {
                                       return data->registry->InitializeOwnedRegistryService(
                                               data->mids[0]->engine(),
                                               data->mids[2]->engine(),
                                               data->conf.VISOR_KEEPER_REGISTRY_SERVICE_CONF.SERVICE_PROVIDER_ID,
                                               data->conf.DELAYED_DATA_ADMIN_EXIT_IN_SECS);
                                   });
    if(startupStatus == chl::CL_SUCCESS)
        startupStatus = initialize(1,
                                   {address(conf.VISOR_CLIENT_PORTAL_SERVICE_CONF), MARGO_SERVER_MODE, 2},
                                   [data]
                                   {
                                       return data->portal.core()->StartOwnedServices(
                                               data->conf.VISOR_CLIENT_PORTAL_SERVICE_CONF,
                                               data->registry,
                                               data->mids[1]->engine());
                                   });
    // Leases are checked once clients can renew them. The timer stops with
    // the portal's ShutdownServices, before any engine is finalized.
    if(startupStatus == chl::CL_SUCCESS)
        data->portal.core()->StartLeaseTimer();
    int exitCode = startupStatus == chl::CL_SUCCESS ? 0 : 1;
    if(startupStatus == chl::CL_SUCCESS && !stop_requests)
    {
        publisher->request(rpc::LifecyclePublisher::record(rpc::ShutdownState::Running,
                                                           chl::CL_SUCCESS,
                                                           0,
                                                           startupEntered,
                                                           data->generation->snapshot(),
                                                           0));
        while(!stop_requests)
        {
            publisher->pump(*actual, startup, data);
            std::this_thread::sleep_for(100ms);
        }
    }
    // Why the current round returned early, for the log.
    std::string incomplete;
    auto stop = [&](rpc::RpcDeadline const& deadline, std::chrono::milliseconds pollInterval)
    {
        // Ends with the deadline, so that the next round begins on time.
        auto pause = [&]
        {
            std::this_thread::sleep_for(
                    std::min(deadline.remaining(),
                             std::chrono::duration_cast<rpc::RpcDeadline::Clock::duration>(pollInterval)));
        };
        data->portal.ShutdownServices();
        data->registry->quiescePublic(); // Also closes a provider whose init is still admitted.
        auto const& sending = data->initialized[2];
        if(!data->initialized[0] && sending)
        {
            rpc::waitLifecycleStep(sending, deadline);
            if(sending->done.load(std::memory_order_acquire) && sending->begun &&
               (sending->unsafe || !data->mids[2]->engine()))
            {
                // A failed native constructor can leave an unretirable Margo
                // instance. No listener was opened, so exit with startup failed.
                std::cerr << "[ChronoVisor] Could not initialize the sending engine: " << sending->status << std::endl;
                std::_Exit(EXIT_FAILURE);
            }
        }
        for(auto const& initialized: data->initialized)
            if(initialized)
            {
                rpc::waitLifecycleStep(initialized, deadline);
                if(!initialized->done.load(std::memory_order_acquire) || initialized->unsafe)
                    return false;
            }
        // A failed startup before the registry step admitted no dependent
        // processes. It can retire without the managed stop permits.
        if(!data->initialized[0] || !data->initialized[0]->begun)
        {
            data->retirementReady.store(true, std::memory_order_release);
            return actual->drain(deadline) == chl::CL_SUCCESS && data->cleanupComplete.load(std::memory_order_acquire);
        }
        if(!data->publicProved)
        {
            if(!data->publicSettled)
            {
                if(!data->portal.core()->quiesce(deadline) || !data->registry->quiescePublic(deadline) ||
                   !rpc::allControlIdle(*actual, actual->capacity(), deadline))
                    return false;
                // Public admission stays closed. Original native/member work
                // is settled; do not reacquire all32 probes before file retries.
                data->publicSettled = true;
            }
            // No optional AdminWork follows this point. Managed Keeper TERM
            // performs its own original collector join; registry direct API
            // collection-phase semantics remain separate from this daemon stop.
            if(std::getenv("CHRONOLOG_DEPLOYMENT_ID"))
            {
                if(data->publicFile && data->publicFile->done.load(std::memory_order_acquire) &&
                   !data->publicFile->unsafe && data->publicFile->status != chl::CL_SUCCESS)
                    data->publicFile.reset();
                int result = rpc::startLifecycleStepWhenAvailable(
                        *actual,
                        deadline,
                        data->publicFile,
                        data,
                        [data, config]
                        {
                            auto const& spec = data->conf.VISOR_KEEPER_REGISTRY_SERVICE_CONF;
                            auto target = address(spec) + "@" + std::to_string(spec.SERVICE_PROVIDER_ID);
                            return rpc::ManagedStopBarrier::PublishPublicQuiesced(
                                           config,
                                           data->generation->snapshot().generation,
                                           target,
                                           {true, true, true})
                                           ? int(chl::CL_SUCCESS)
                                           : int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                        });
                if(result != chl::CL_SUCCESS)
                {
                    incomplete = "public proof admission incomplete: " + std::to_string(result);
                    return false;
                }
                int observed = rpc::waitLifecycleStep(data->publicFile, deadline);
                if(observed != chl::CL_SUCCESS)
                {
                    incomplete = "public proof publication incomplete: " + std::to_string(observed);
                    return false;
                }
            }
            data->publicProved = true;
        }
        while(!deadline.expired() && !data->registry->dependenciesUnregistered(deadline)) pause();
        if(deadline.expired())
            return false;
        if(!data->finalProved)
        {
            if(std::getenv("CHRONOLOG_DEPLOYMENT_ID"))
            {
                while(!deadline.expired())
                {
                    if(data->finalPermit && data->finalPermit->done.load(std::memory_order_acquire) &&
                       !data->finalPermit->unsafe && data->finalPermit->status != chl::CL_SUCCESS)
                        data->finalPermit.reset();
                    int result = rpc::startLifecycleStep(*actual,
                                                         deadline,
                                                         data->finalPermit,
                                                         data,
                                                         [data, config]
                                                         {
                                                             return rpc::ManagedStopBarrier::PermitVisorRetirement(
                                                                            config,
                                                                            data->generation->snapshot().generation)
                                                                            ? int(chl::CL_SUCCESS)
                                                                            : int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                                                         });
                    if(result == chl::CL_SUCCESS &&
                       rpc::waitLifecycleStep(data->finalPermit, deadline) == chl::CL_SUCCESS)
                    {
                        data->finalProved = true;
                        break;
                    }
                    if(result != chl::CL_SUCCESS && result != chl::CL_ERR_RPC_CAPACITY)
                        return false;
                    if(data->finalPermit && data->finalPermit->unsafe)
                        return false;
                    pause();
                }
            }
            else
                data->finalProved = data->registry->noRecordedDependencies(deadline);
            if(!data->finalProved)
                return false;
        }
        if(!data->retirementReady.load(std::memory_order_acquire))
        {
            if(!rpc::allControlIdle(*actual, actual->capacity(), deadline))
                return false;
            data->retirementReady.store(true, std::memory_order_release);
        }
        return actual->drain(deadline) == chl::CL_SUCCESS && data->cleanupComplete.load(std::memory_order_acquire);
    };
    rpc::StopRounds rounds;
    std::optional<rpc::RpcDeadline> previous;
    rpc::RpcDeadline::Clock::time_point signalledAt;
    uint64_t attempt = 0, lastRequest = 0;
    for(;;)
    {
        // A round that did not complete the stop is followed by another one
        // without a new signal (StopRounds.h).
        auto const now = rpc::RpcDeadline::Clock::now();
        auto const begin = rounds.next(now, stop_requests);
        if(begin == rpc::StopRounds::Begin::Wait)
        {
            // Admission of a refused status write ends with its round.
            publisher->pump(*actual, *previous, data);
            std::this_thread::sleep_for(100ms);
            continue;
        }
        bool const signalled = begin == rpc::StopRounds::Begin::Attempt;
        if(signalled)
        {
            attempt = ++lifecycle.attempts;
            signalledAt = now;
        }
        auto deadline = rpc::RpcDeadline::fromStart(now, std::chrono::milliseconds(conf.RPC_POLICY.shutdown_ms));
        previous = deadline;
        publisher->beginAttempt(attempt, signalledAt);
        lifecycle.quiesce();
        data->portal.ShutdownServices();
        data->registry->quiescePublic();
        // The record changes with the attempt, not with each of its rounds. A
        // later round asks for it again only if its last write failed.
        if(signalled || publisher->failed(lastRequest))
            lastRequest = publisher->request(rpc::LifecyclePublisher::record(
                    rpc::ShutdownState::Quiescing,
                    chl::CL_ERR_SHUTDOWN_INCOMPLETE,
                    attempt,
                    signalledAt,
                    data->generation->snapshot(),
                    data->portal.core()->incomingRequests.load(std::memory_order_acquire)));
        publisher->pump(*actual, deadline, data);
        incomplete.clear();
        // The Stopped record is written by the C32 owner cleanup callback.
        if(stop(deadline, signalled ? 10ms : 250ms) && publisher->terminalPublished())
        {
            lifecycle.stopped();
            return exitCode;
        }
        lifecycle.draining();
        auto const failed = rpc::RpcDeadline::Clock::now();
        bool const expired = deadline.expired();
        bool const log = rounds.failed(failed, expired);
        // An expired round admits no more work; it stays Draining in memory.
        if(signalled && !expired)
        {
            lastRequest = publisher->request(rpc::LifecyclePublisher::record(
                    rpc::ShutdownState::Draining,
                    chl::CL_ERR_SHUTDOWN_INCOMPLETE,
                    attempt,
                    signalledAt,
                    data->generation->snapshot(),
                    data->portal.core()->incomingRequests.load(std::memory_order_acquire),
                    std::nullopt,
                    [attempt, reason = incomplete]
                    {
                        if(!reason.empty())
                            LOG_WARNING("[ChronoVisor] {}", reason);
                        LOG_WARNING("[ChronoVisor] stop attempt {} incomplete; retaining the MIDs and original C32",
                                    attempt);
                    }));
            publisher->pump(*actual, deadline, data);
        }
        else if(log)
            LOG_WARNING("[ChronoVisor] stop attempt {} not complete after round {}, {} s after the signal; the "
                        "stop goes on by itself{}{}",
                        attempt,
                        rounds.round(),
                        std::chrono::duration_cast<std::chrono::seconds>(failed - signalledAt).count(),
                        incomplete.empty() ? "" : ": ",
                        incomplete);
    }
}
