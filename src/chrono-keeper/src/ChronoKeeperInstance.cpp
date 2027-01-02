#include <signal.h>
#include <sys/uio.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <utility>
#include <AdmissionFloorFile.h>
#include <AdmissionWindow.h>
#include <KeeperRecordingService.h>
#include <KeeperDurableWriter.h>
#include <KeeperWal.h>
#include <WalFileSink.h>
#include <WalMountCheck.h>
#include <WalRecovery.h>
#include <KeeperRegClient.h>
#include <RegistrationBackoff.h>
#include <KeeperDataStore.h>
#include <DataStoreAdminService.h>
#include <KeeperExtractionChain.h>
#include <StoryChunkExtractionModule.h>
#include <ConfigurationManager.h>
#include <ChronoKeeperConfiguration.h>
#include <cmd_arg_parse.h>
#include <private/ServiceLifecycle.h>
#include <private/LifecyclePublisher.h>
#include <private/ManagedStopBarrier.h>
#include <private/StopRounds.h>
namespace chl = chronolog;
namespace rpc = chronolog::rpc;
using namespace std::chrono_literals;

static void log_ingest_summary(char const* reason,
                               chl::KeeperIngestCounters::Snapshot const& snapshot,
                               uint64_t slot_waits,
                               chl::KeeperIngestCounters::Snapshot const* previous = nullptr)
{
    auto const selected = snapshot.summaryStories(previous);
    std::ostringstream stories;
    for(auto const& [story, counts]: selected)
    {
        stories << " StoryId=" << story << "{admitted=" << counts.admitted << " too_late=" << counts.too_late
                << " too_early=" << counts.too_early << " late_merges=" << counts.late_merges
                << " discards=" << counts.discards << '}';
    }
    auto const& totals = snapshot.totals;
    auto const& other = snapshot.other_stories;
    LOG_INFO("[ChronoKeeper] Ingest counts ({}) admitted={} too_late={} too_early={} late_merges={} discards={} "
             "affected_stories={} omitted_stories={}{} "
             "other_stories={admitted:{} too_late:{} too_early:{} late_merges:{} discards:{}} slot_waits={}",
             reason,
             totals.admitted,
             totals.too_late,
             totals.too_early,
             totals.late_merges,
             totals.discards,
             snapshot.stories.size(),
             snapshot.stories.size() - selected.size(),
             stories.str(),
             other.admitted,
             other.too_late,
             other.too_early,
             other.late_merges,
             other.discards,
             slot_waits);
}

// The file a keeper with the WAL on leaves in its WAL directory when it exits:
// "pending_events=<n> pending_bytes=<b>", the durable events the grapher had
// not confirmed. The deploy scripts read it after a stop; a missing file means
// the keeper crashed or was killed. Removed at startup.
static std::string const WAL_EXIT_SUMMARY = "exit-summary";

// Logs where the WAL directory lives and every warning about it: a shared or
// network file system, tmpfs, overlayfs, the root device, free space below the
// reserve. The keeper starts either way.
static void check_wal_mount(chl::WalConf const& wal_conf)
{
    chl::WalMountInfo info;
    int err = chl::inspectWalDirectory(wal_conf.dir, info);
    if(err != 0)
    {
        LOG_WARNING("[ChronoKeeperInstance] Cannot inspect the file system of WAL directory {}: {}",
                    wal_conf.dir,
                    std::strerror(err));
        return;
    }
    uint64_t const reserve_bytes =
            chl::walReserveBytes(info.total_bytes, wal_conf.reserve_min_bytes, wal_conf.reserve_percent);
    LOG_INFO("[ChronoKeeperInstance] WAL directory {} is on {}: {} bytes free of {}, reserve {} bytes",
             wal_conf.dir,
             info.fs_name,
             info.free_bytes,
             info.total_bytes,
             reserve_bytes);
    for(std::string const& warning: chl::walMountWarnings(info, reserve_bytes))
    {
        LOG_WARNING("[ChronoKeeperInstance] WAL directory {}: {}", wal_conf.dir, warning);
    }
}

static void log_wal_replay(std::string const& dir,
                           chl::RecoveredState const& recovered,
                           std::size_t chunks,
                           std::chrono::steady_clock::duration elapsed)
{
    std::size_t events = 0;
    for(auto const& [wal_story_id, story]: recovered.stories)
    {
        events += story.events.size();
        if(story.events.empty())
        {
            continue;
        }
        // events are keyed by (time, client id, index); the replay has moved
        // their records out, so read the times from the keys
        LOG_INFO("[ChronoKeeperInstance] WAL replay: StoryID={} {}/{} (WAL StoryID={}): {} events from {} to {}",
                 chl::recoveredStoryId(story),
                 story.has_names ? story.chronicle : std::string("<no names>"),
                 story.has_names ? story.story : std::string("<no names>"),
                 wal_story_id,
                 story.events.size(),
                 std::get<0>(story.events.begin()->first),
                 std::get<0>(story.events.rbegin()->first));
    }
    LOG_INFO("[ChronoKeeperInstance] WAL replay from {}: {} segments, {} bytes read, oldest segment {} s old, "
             "{} stories, {} events in {} chunks, took {} ms",
             dir,
             recovered.segments.size(),
             recovered.bytes_read,
             recovered.oldest_segment_age_secs,
             recovered.stories.size(),
             events,
             chunks,
             std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
}

// Opens the WAL directory, checks its mount, reads it back, starts the WAL on
// what it holds, makes it the retention store's WalObserver and hands the
// recovered events to the retention store as sealed chunks. nullptr, with the
// reason logged, when the keeper must not start.
static std::unique_ptr<chl::KeeperWal> start_keeper_wal(chl::WalConf const& wal_conf,
                                                        std::string const& keeper_endpoint,
                                                        chl::KeeperChunkRetentionStore& tail_store,
                                                        chl::KeeperDataStore& data_store,
                                                        chl::AdmissionFloorFile& floor_file,
                                                        chl::AdmissionWindow& admission)
{
    auto const started_at = std::chrono::steady_clock::now();
    auto wal = std::make_unique<chl::KeeperWal>(wal_conf, keeper_endpoint, chl::makePosixWalFileSink());

    int err = wal->fileSink().openDirectory(wal_conf.dir);
    if(err != 0)
    {
        LOG_CRITICAL("[ChronoKeeperInstance] Cannot open WAL directory {}: {}", wal_conf.dir, std::strerror(err));
        return nullptr;
    }
    check_wal_mount(wal_conf);

    chl::RecoveredState recovered;
    std::string error;
    int const recovery_status = chl::recoverWal(wal->fileSink(), wal->segmentManager(), recovered, error);
    if(wal->segmentManager().isOpen())
    {
        // This keeper holds the lock now, so a summary left by the last one is
        // stale. It goes even when recovery refuses, so a stop after a failed
        // start does not read the last clean exit's counts.
        err = wal->fileSink().remove(WAL_EXIT_SUMMARY);
        if(err == 0)
        {
            err = wal->fileSink().syncDirectory();
        }
        if(err != 0 && err != ENOENT)
        {
            LOG_WARNING("[ChronoKeeperInstance] Cannot remove {} from WAL directory {}: {}",
                        WAL_EXIT_SUMMARY,
                        wal_conf.dir,
                        std::strerror(err));
        }
    }
    if(recovery_status != chl::CL_SUCCESS)
    {
        LOG_CRITICAL("[ChronoKeeperInstance] WAL recovery failed: {}. Exiting.", error);
        return nullptr;
    }
    // A later startup failure must join the writer before the local WAL closes.
    struct StopWriterOnFailure
    {
        chl::AdmissionFloorFile* file = nullptr;
        ~StopWriterOnFailure()
        {
            if(file)
                file->stop();
        }
    } floorWriter;
    if(admission.mode() == chl::IngestWindowMode::Reject)
    {
        if(!floor_file.restore(wal->fileSink(), admission))
            return nullptr;
        data_store.setFrontierCeiling(floor_file.ceiling(chl::AdmissionFloorFile::Clock::now()));
        try
        {
            floor_file.start(wal->fileSink(), admission, wal_conf.dir);
        }
        catch(std::exception const& error)
        {
            LOG_ERROR("[ChronoKeeperInstance] Cannot start the admission floor writer: {}", error.what());
            return nullptr;
        }
        floorWriter.file = &floor_file;
    }

    // The WAL starts and becomes the observer before the replay, so an event
    // the replay cannot place is released like any other discarded event.
    if(wal->start(recovered, chl::recoveredStoryId) != chl::CL_SUCCESS)
    {
        LOG_CRITICAL("[ChronoKeeperInstance] Cannot start the WAL in {}. Exiting.", wal_conf.dir);
        return nullptr;
    }
    tail_store.setWalObserver(wal.get());
    std::size_t const chunks = data_store.replayRecoveredEvents(recovered);
    log_wal_replay(wal_conf.dir, recovered, chunks, std::chrono::steady_clock::now() - started_at);
    floorWriter.file = nullptr;
    return wal;
}

// Writes the exit summary as <name>.partial, data-syncs it, renames it into
// place and syncs the directory, so a reader finds the whole line or no file.
// 0, or the errno of the step `what` names.
static int write_wal_exit_summary(chl::WalFileSink& sink, chl::WalStats const& stats, std::string& what)
{
    std::string const line = "pending_events=" + std::to_string(stats.pending_events) +
                             " pending_bytes=" + std::to_string(stats.pending_bytes) + "\n";
    // WalSegmentManager::open removes a leftover *.partial at the next start
    std::string const partial = WAL_EXIT_SUMMARY + ".partial";
    what = "create " + partial;
    int err = sink.createZeroed(partial, 0);
    int fd = -1;
    if(err == 0)
    {
        what = "open " + partial;
        err = sink.openForWrite(partial, fd);
    }
    if(err == 0)
    {
        iovec iov{const_cast<char*>(line.data()), line.size()};
        what = "write " + partial;
        err = sink.writeAt(fd, 0, &iov, 1);
        if(err == 0)
        {
            what = "fdatasync " + partial;
            err = sink.syncData(fd);
        }
        sink.closeFile(fd);
    }
    if(err == 0)
    {
        what = "rename " + partial;
        err = sink.rename(partial, WAL_EXIT_SUMMARY);
    }
    if(err == 0)
    {
        what = "fsync the directory";
        err = sink.syncDirectory();
    }
    return err;
}

// Called once the recording service takes no more requests: commits and
// answers what is queued, stops the WAL, and leaves the exit summary.
static void stop_keeper_wal(chl::KeeperWal& wal)
{
    wal.stop();
    chl::WalStats const stats = wal.stats();
    std::string what;
    int err = write_wal_exit_summary(wal.fileSink(), stats, what);
    if(err != 0)
    {
        LOG_ERROR("[ChronoKeeperInstance] Cannot write {} in WAL directory {}: {} failed: {}",
                  WAL_EXIT_SUMMARY,
                  wal.directory(),
                  what,
                  std::strerror(err));
    }
    if(stats.pending_events > 0)
    {
        LOG_WARNING("[ChronoKeeperInstance] Exiting with {} unconfirmed durable events ({} bytes) in WAL directory {}; "
                    "a keeper started on that directory replays them",
                    stats.pending_events,
                    stats.pending_bytes,
                    wal.directory());
    }
    else
    {
        LOG_INFO("[ChronoKeeperInstance] Exiting with {} unconfirmed durable events ({} bytes) in WAL directory {}",
                 stats.pending_events,
                 stats.pending_bytes,
                 wal.directory());
    }
}

namespace
{
volatile sig_atomic_t stop_requests = 0;
void request_stop(int)
{
    if(stop_requests < SIG_ATOMIC_MAX)
        ++stop_requests;
}
uint64_t nanosecondsOf(int secs)
{
    return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::seconds(secs)).count());
}
struct KeeperData
{
    chl::KeeperConfiguration conf;
    chl::KeeperIdCard id;
    chl::ServiceId admin;
    // The keeper's one admission window, shared by all stories. KeeperData is
    // each RPC owner's dependencies, which its cleanup releases only after the
    // providers and Margo's handler fence, so the window outlives every
    // record_event handler and the ticket it holds. Declared before the data
    // store and the durable writer so it also outlives them.
    chl::AdmissionWindow admission;
    // The WAL for durable writes, when WAL.enabled. Declared before the
    // retention store, which keeps a pointer to it as its WalObserver.
    std::unique_ptr<chl::KeeperWal> wal;
    chl::AdmissionFloorFile admissionFloorFile;
    chl::StoryChunkExtractionModule<chl::ChronoKeeperExtractionChain> extraction;
    chl::KeeperChunkRetentionStore retained;
    chl::IngestionQueue ingestion;
    chl::KeeperDataStore store;
    std::unique_ptr<chl::KeeperDurableWriter> durableWriter;
    std::unique_ptr<chl::KeeperRegistryClient> registry;
    bool started = false, extractionReady = false, unregistered = false;
    std::array<std::shared_ptr<rpc::LifecycleStep>, 4> initialized;
    std::shared_ptr<rpc::LifecycleStep> walStart, start, stopCollection, durable, stopExtraction, walStop,
            publisherPermit;
    KeeperData(chl::KeeperConfiguration const& c, chl::AdmissionFloorFile::Clock::time_point started_at)
        : conf(c)
        , id(c.RECORDING_GROUP,
             chl::ServiceId(c.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF.PROTO_CONF,
                            c.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF.IP,
                            c.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF.BASE_PORT,
                            c.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF.SERVICE_PROVIDER_ID))
        , admin(c.DATA_STORE_ADMIN_SERVICE_CONF.PROTO_CONF,
                c.DATA_STORE_ADMIN_SERVICE_CONF.IP,
                c.DATA_STORE_ADMIN_SERVICE_CONF.BASE_PORT,
                c.DATA_STORE_ADMIN_SERVICE_CONF.SERVICE_PROVIDER_ID)
        , admission(c.DATA_STORE_CONF.ingest_window_mode,
                    nanosecondsOf(c.DATA_STORE_CONF.ingest_late_bound_secs),
                    nanosecondsOf(c.DATA_STORE_CONF.ingest_early_bound_secs))
        , admissionFloorFile(c.WAL_CONF.enabled,
                             started_at + std::chrono::seconds(c.DATA_STORE_CONF.ingest_late_bound_secs))
        , extraction(c.EXTRACTION_MODULE_CONF.extraction_stream_count)
        , retained(extraction.getExtractionQueue(),
                   c.DATA_STORE_CONF.tail_capacity,
                   c.DATA_STORE_CONF.retention_cap_mb,
                   c.DATA_STORE_CONF.live_tail_read,
                   std::chrono::seconds(c.DATA_STORE_CONF.archive_visibility_delay_secs))
        , store(ingestion,
                extraction.getExtractionQueue(),
                retained,
                c.DATA_STORE_CONF.max_story_chunk_size,
                c.DATA_STORE_CONF.story_chunk_duration_secs,
                c.DATA_STORE_CONF.acceptance_window_secs,
                c.DATA_STORE_CONF.inactive_story_delay_secs,
                c.DATA_STORE_CONF.watermark_resend_timeout_secs,
                &admission)
    {
        store.setFrontierCeiling(0);
    }
};
std::string address(chl::RPCProviderConf const& conf)
{
    return conf.PROTO_CONF + "://" + conf.IP + ":" + std::to_string(conf.BASE_PORT);
}
} // namespace
int main(int argc, char** argv)
{
    setenv("NA_OFI_OP_RETRY_TIMEOUT", "10000", 0);
    setenv("FI_TCP_MAX_SAVED", "1024", 0);
    auto startupEntered = rpc::RpcDeadline::Clock::now();
    signal(SIGTERM, request_stop);
    std::string config = parse_conf_path_arg(argc, argv);
    if(config.empty())
        return 1;
    chl::ConfigurationManager manager(config);
    chl::KeeperConfiguration conf;
    if(conf.parseJsonConf(manager.KEEPER_JSON_CONF) != chl::CL_SUCCESS)
        return 1;
    if(chl::chrono_monitor::initialize(conf.LOG_CONF.LOGTYPE,
                                       conf.LOG_CONF.LOGFILE,
                                       conf.LOG_CONF.LOGLEVEL,
                                       conf.LOG_CONF.LOGNAME,
                                       conf.LOG_CONF.LOGFILESIZE,
                                       conf.LOG_CONF.LOGFILENUM,
                                       conf.LOG_CONF.FLUSHLEVEL) != 0)
        return 1;
    std::optional<int64_t> testClockOffset;
    if(!chl::configureKeeperTestClockOffset(testClockOffset))
    {
        LOG_ERROR("[ChronoKeeperInstance] {} must be a signed integer in seconds", chl::KEEPER_TEST_CLOCK_OFFSET_ENV);
        return 1;
    }
    if(testClockOffset)
        LOG_WARNING("[ChronoKeeperInstance] {} is set. Shifting the keeper ingest clock by {} s.",
                    chl::KEEPER_TEST_CLOCK_OFFSET_ENV,
                    *testClockOffset);
    auto publisher = rpc::LifecyclePublisher::Create(config);
    rpc::LifecycleRecord lifecycle;
    auto startup = rpc::RpcDeadline::fromStart(startupEntered, std::chrono::milliseconds(conf.RPC_POLICY.startup_ms));
    auto data = std::make_shared<KeeperData>(conf, startupEntered);
    LOG_INFO("[ChronoKeeperInstance] Ingest window: mode {}, late bound {} s, early bound {} s, admission floor {}",
             chl::getIngestWindowModeString(conf.DATA_STORE_CONF.ingest_window_mode),
             conf.DATA_STORE_CONF.ingest_late_bound_secs,
             conf.DATA_STORE_CONF.ingest_early_bound_secs,
             data->admission.floor());
    if(data->admission.mode() == chl::IngestWindowMode::Reject)
        LOG_INFO("[ChronoKeeperInstance] Keeper chunk sealing follows the admission floor. "
                 "acceptance_window_secs is unused for sealing.");
    auto generation = std::make_shared<rpc::NativeProcessGeneration>(4);
    auto sending = std::make_shared<rpc::NativeMidRuntime>(generation);
    std::vector<std::shared_ptr<rpc::RpcRuntime>> runtimes;
    std::vector<std::shared_ptr<rpc::RpcBulkOwner>> owners;
    for(int i = 0; i < 3; ++i)
    {
        auto runtime = std::make_shared<rpc::RpcRuntime>();
        auto owner = rpc::RpcBulkOwner::Prepare(runtime,
                                                conf.RPC_POLICY,
                                                i == 0,
                                                std::make_unique<rpc::NativeMidRuntime>(generation));
        owner->dependencies = data;
        runtimes.push_back(std::move(runtime));
        owners.push_back(std::move(owner));
    }
    {
        // retireServices drains the recording runtime last, so this callback
        // runs after all MIDs are finalized and every status step on the
        // admin runtime has settled.
        std::weak_ptr<KeeperData> weak = data;
        owners[2]->afterCleanup = [publisher, generation, weak]
        {
            std::size_t handles = 0;
            if(auto alive = weak.lock())
                handles = alive->store.nativeHandleCount() + alive->extraction.nativeHandleCount();
            publisher->publishTerminal(rpc::LifecyclePublisher::record(rpc::ShutdownState::Stopped,
                                                                       chl::CL_SUCCESS,
                                                                       0,
                                                                       {},
                                                                       generation->snapshot(),
                                                                       handles));
        };
    }
    int startupStatus = rpc::initializeService(
            owners[0],
            *runtimes[0],
            {conf.EXTRACTION_MODULE_CONF.extraction_protocol, MARGO_CLIENT_MODE, 1},
            startup,
            data->initialized[0],
            data,
            [data, owner = owners[0]]
            {
                auto& chain = data->extraction.getExtractionChain();
                chain.activate(data->id.getRecordingServiceId(),
                               owner->engine.get(),
                               data->conf.EXTRACTION_MODULE_CONF);
                chain.set_watermark_reporter(data->admin);
                chain.attachRetentionStore(&data->retained);
                int result = data->extraction.initialize(data->conf.EXTRACTION_MODULE_CONF.extraction_stream_count);
                data->extractionReady = result == chl::CL_SUCCESS;
                return result;
            },
            &stop_requests);
    if(startupStatus == chl::CL_SUCCESS && conf.WAL_CONF.enabled)
    {
        // Recover the WAL before data collection starts, any service takes a
        // request or the keeper registers: the recovered events become sealed
        // chunks that extraction ships once it starts, and their WAL records
        // stay pending until the grapher confirms them. It needs Argobots, so
        // it runs after the first native instance is up. Recovery reads at
        // most WAL.max_bytes and counts against startup_ms.
        startupStatus = rpc::startLifecycleStep(*runtimes[0],
                                                startup,
                                                data->walStart,
                                                data,
                                                [data]
                                                {
                                                    std::string endpoint;
                                                    data->id.getRecordingServiceId().get_service_as_string(endpoint);
                                                    data->wal = start_keeper_wal(data->conf.WAL_CONF,
                                                                                 endpoint,
                                                                                 data->retained,
                                                                                 data->store,
                                                                                 data->admissionFloorFile,
                                                                                 data->admission);
                                                    return data->wal ? int(chl::CL_SUCCESS) : int(chl::CL_ERR_UNKNOWN);
                                                });
        if(startupStatus == chl::CL_SUCCESS)
            startupStatus = rpc::waitLifecycleStep(data->walStart, startup, &stop_requests);
    }
    if(startupStatus == chl::CL_SUCCESS)
    {
        data->store.setFrontierCeiling(data->admissionFloorFile.ceiling(chl::AdmissionFloorFile::Clock::now()));
        startupStatus = rpc::startLifecycleStep(*runtimes[0],
                                                startup,
                                                data->start,
                                                data,
                                                [data]
                                                {
                                                    data->started =
                                                            true; // Includes partial native startup if creation throws.
                                                    data->store.startDataCollection(3);
                                                    data->extraction.startExtraction();
                                                    return chl::CL_SUCCESS;
                                                });
        if(startupStatus == chl::CL_SUCCESS)
            startupStatus = rpc::waitLifecycleStep(data->start, startup, &stop_requests);
    }
    if(startupStatus == chl::CL_SUCCESS)
        startupStatus = rpc::initializeService(
                owners[1],
                *runtimes[1],
                {address(conf.DATA_STORE_ADMIN_SERVICE_CONF), MARGO_SERVER_MODE, 1},
                startup,
                data->initialized[1],
                data,
                [data, owner = owners[1]]
                {
                    return chl::DataStoreAdminService::CreateDataStoreAdminService(
                                   owner,
                                   data->conf.DATA_STORE_ADMIN_SERVICE_CONF.SERVICE_PROVIDER_ID,
                                   data->store)
                                   ? chl::CL_SUCCESS
                                   : chl::CL_ERR_UNKNOWN;
                },
                &stop_requests);
    // Start the sender before the final listener so a stop during that
    // listener's startup can still prove retirement of every engine.
    if(startupStatus == chl::CL_SUCCESS)
        startupStatus = rpc::initializeRegistrySender(owners[1],
                                                      *runtimes[1],
                                                      sending,
                                                      conf.DATA_STORE_ADMIN_SERVICE_CONF.PROTO_CONF + "://" +
                                                              conf.DATA_STORE_ADMIN_SERVICE_CONF.IP,
                                                      startup,
                                                      data->initialized[3],
                                                      &stop_requests);
    if(startupStatus == chl::CL_SUCCESS)
        startupStatus = rpc::initializeService(
                owners[2],
                *runtimes[2],
                {address(conf.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF),
                 MARGO_SERVER_MODE,
                 conf.KEEPER_RECORDING_SERVICE_CONF.INGESTION_THREAD_COUNT},
                startup,
                data->initialized[2],
                data,
                [data, owner = owners[2]]
                {
                    // The keeper side of record_event_durable. With no WAL it
                    // answers every durable write CL_ERR_DURABILITY_UNAVAILABLE
                    // and ingests nothing. It checks the same admission window
                    // as record_event.
                    data->durableWriter =
                            std::make_unique<chl::KeeperDurableWriter>(data->wal.get(),
                                                                       data->ingestion,
                                                                       data->retained,
                                                                       data->store,
                                                                       data->admission,
                                                                       data->conf.WAL_CONF.durableCapBytes());
                    return chl::KeeperRecordingService::CreateKeeperRecordingService(
                                   owner,
                                   data->conf.KEEPER_RECORDING_SERVICE_CONF.RPC_CONF.SERVICE_PROVIDER_ID,
                                   data->ingestion,
                                   data->retained,
                                   data->admission,
                                   [writer = data->durableWriter.get()](chl::ChronicleName const& chronicle,
                                                                        chl::StoryName const& story,
                                                                        chl::LogEvent const& event)
                                   { return writer->write(chronicle, story, event); },
                                   {},
                                   [store = &data->store](chl::StoryId story) { return store->sealedFrontier(story); })
                                   ? chl::CL_SUCCESS
                                   : chl::CL_ERR_UNKNOWN;
                },
                &stop_requests);
    if(startupStatus == chl::CL_SUCCESS)
    {
        data->registry.reset(chl::KeeperRegistryClient::CreateKeeperRegistryClient(
                owners[1],
                address(conf.VISOR_REGISTRY_SERVICE_CONF),
                conf.VISOR_REGISTRY_SERVICE_CONF.SERVICE_PROVIDER_ID,
                startup,
                sending->engine()));
        startupStatus = data->registry ? chl::CL_ERR_UNKNOWN : chl::CL_ERR_SHUTDOWN_INCOMPLETE;
        while(data->registry && !startup.expired() && !stop_requests)
        {
            startupStatus = data->registry->send_register_msg(chl::KeeperRegistrationMsg(data->id, data->admin),
                                                              startup,
                                                              &stop_requests);
            if(startupStatus == chl::CL_SUCCESS)
                break;
            std::this_thread::sleep_for(1ms);
        }
        if(startupStatus != chl::CL_SUCCESS)
            LOG_ERROR("[ChronoKeeper] Registration with ChronoVisor did not succeed: status {}", startupStatus);
    }
    int exitCode = startupStatus == chl::CL_SUCCESS ? 0 : 1;
    if(startupStatus == chl::CL_SUCCESS && !stop_requests)
    {
        publisher->request(rpc::LifecyclePublisher::record(rpc::ShutdownState::Running,
                                                           chl::CL_SUCCESS,
                                                           0,
                                                           startupEntered,
                                                           generation->snapshot(),
                                                           data->store.nativeHandleCount() +
                                                                   data->extraction.nativeHandleCount()));
        // Stats every 10 s; registers again with a visor that no longer knows
        // this keeper, keeping its pipelines. Ends with the managed stop.
        chl::RegistrationMonitor registration(chl::RegistrationMonitor::Clock::now());
        auto nextStats = rpc::RpcDeadline::Clock::now();
        auto nextIngestSummary = nextStats + 1min;
        chl::KeeperIngestCounters::Snapshot lastIngestSummary;
        uint64_t lastSlotWaits = 0;
        while(!stop_requests)
        {
            publisher->pump(*runtimes[1], startup, data);
            chl::pumpRegistration(registration,
                                  *data->registry,
                                  chl::KeeperStatsMsg(data->id),
                                  chl::KeeperRegistrationMsg(data->id, data->admin),
                                  "ChronoKeeper");
            if(rpc::RpcDeadline::Clock::now() >= nextStats)
            {
                if(data->wal)
                {
                    chl::WalStats const stats = data->wal->stats();
                    LOG_INFO("[KeeperWal] stats groups={} events={} bytes={} max_events_per_group={} "
                             "pending_events={} pending_bytes={} segments={}",
                             stats.groups,
                             stats.events,
                             stats.bytes,
                             stats.max_events_per_group,
                             stats.pending_events,
                             stats.pending_bytes,
                             stats.segments);
                }
                nextStats = rpc::RpcDeadline::Clock::now() + 10s;
            }
            auto const now = rpc::RpcDeadline::Clock::now();
            data->store.setFrontierCeiling(data->admissionFloorFile.ceiling(now));
            if(now >= nextIngestSummary)
            {
                auto snapshot = data->ingestion.ingestCounters().snapshot();
                auto const slot_waits = data->admission.counts().slot_waits;
                if(!(snapshot.totals == lastIngestSummary.totals) || slot_waits != lastSlotWaits)
                {
                    log_ingest_summary("periodic", snapshot, slot_waits, &lastIngestSummary);
                    lastIngestSummary = std::move(snapshot);
                    lastSlotWaits = slot_waits;
                }
                nextIngestSummary = now + 1min;
            }
            std::this_thread::sleep_for(100ms);
        }
    }
    // Once the deployment record said that a controller stops this keeper, it
    // needs the controller's permit, also when a later look at the record fails.
    bool managedStop = false;
    auto stop = [&](rpc::RpcDeadline const& deadline, std::chrono::milliseconds permitInterval)
    {
        owners[1]->quiesce();
        owners[2]->quiesce(); // Also closes providers whose construction is still running.
        // A timed-out constructor is still the same admitted action. Do not
        // touch borrowed fields or admit replacement construction until it settles.
        for(auto const& initialized: data->initialized)
            if(initialized)
            {
                rpc::waitLifecycleStep(initialized, deadline);
                if(!initialized->done.load(std::memory_order_acquire) || initialized->unsafe)
                    return false;
            }
        for(auto const& step: {data->walStart, data->start})
            if(step)
            {
                rpc::waitLifecycleStep(step, deadline);
                if(!step->done.load(std::memory_order_acquire) || step->unsafe)
                    return false;
            }
        while(!owners[1]->publicIdle() || !owners[2]->publicIdle())
        {
            if(deadline.expired())
                return false;
            std::this_thread::sleep_for(1ms);
        }
        auto phase = [&](std::shared_ptr<rpc::LifecycleStep>& record, std::function<int()> action)
        {
            while(!deadline.expired())
            {
                int admitted = rpc::startLifecycleStep(*runtimes[1], deadline, record, data, action);
                if(admitted == chl::CL_SUCCESS)
                    return rpc::waitLifecycleStep(record, deadline) == chl::CL_SUCCESS;
                if(admitted != chl::CL_ERR_RPC_CAPACITY)
                    return false;
                std::this_thread::sleep_for(1ms);
            }
            return false;
        };
        if(data->started && !phase(data->stopCollection,
                                   [data]
                                   {
                                       data->store.shutdownDataCollection();
                                       return chl::CL_SUCCESS;
                                   }))
            return false;
        if(!phase(data->durable,
                  [data]
                  {
                      // The wait runs on its worker across the rounds of the
                      // stop, so a slow grapher gets the whole
                      // shutdown_confirm_timeout_secs, counted from here, however
                      // short shutdown_ms is. A grapher that has not confirmed by
                      // then is taken as gone: the stop goes on, the WAL exit
                      // summary lists the events it did not confirm, and with the
                      // WAL off they are lost.
                      int const confirmSecs = data->conf.DATA_STORE_CONF.shutdown_confirm_timeout_secs;
                      if(!data->retained.waitUntilDurable(
                                 std::chrono::seconds(confirmSecs),
                                 10ms,
                                 std::chrono::seconds(data->conf.DATA_STORE_CONF.watermark_resend_timeout_secs)))
                          LOG_WARNING("[ChronoKeeperInstance] The grapher did not confirm every chunk written within "
                                      "shutdown_confirm_timeout_secs={}",
                                      confirmSecs);
                      return chl::CL_SUCCESS;
                  }))
            return false;
        if(data->extractionReady && !phase(data->stopExtraction,
                                           [data]
                                           {
                                               data->extraction.shutdownExtraction();
                                               return chl::CL_SUCCESS;
                                           }))
            return false;
        // Every durable handler has answered (public entries are idle),
        // extraction is joined, and the grapher has confirmed each chunk or
        // the confirmation wait expired. Join the floor writer before closing
        // the WAL directory. Commit and answer what is queued, leave the exit
        // summary with the events the grapher did not confirm, and free the
        // WAL while Argobots is still up. A restart replays those events.
        if(data->walStart && !phase(data->walStop,
                                    [data]
                                    {
                                        if(data->wal)
                                        {
                                            data->admissionFloorFile.stop();
                                            stop_keeper_wal(*data->wal);
                                            data->retained.setWalObserver(nullptr);
                                            data->wal.reset();
                                        }
                                        return chl::CL_SUCCESS;
                                    }))
            return false;
        // Safe data is not sufficient if an original outgoing call is unknown.
        // Release only known snapshots, then prove all existing C2 slots idle.
        if(!data->unregistered)
        {
            owners[0]->retirementReady = true;
            if(!owners[0]->consumeKnownOutcomes(deadline) || !rpc::allControlIdle(*runtimes[0], 2, deadline) ||
               !rpc::allControlIdle(*runtimes[1], 2, deadline))
                return false;
            // The same irreversible drain stays ready across caller attempts.
            // Public entries are closed/idle, collectors and extractors joined,
            // all retained data is archive-confirmed and outgoing work settled.
            // Keep the actual admin MID until every managed publisher has
            // parked its original target sends and native cleanup.
            // Only a stop the deployment controller runs completes the
            // barrier. A keeper sent SIGTERM directly (a test, an operator,
            // a node agent) stops on its own, as v3.4.0 did: its data is
            // already confirmed or in its WAL's exit summary, and a grapher
            // still sending it reports gets a bounded failure.
            if(!managedStop)
            {
                auto const requested = rpc::ManagedStopBarrier::StopRequested(config);
                if(!requested)
                    return false; // The record cannot be read now; the next round asks again.
                managedStop = *requested;
            }
            if(managedStop)
            {
                if(!rpc::allControlIdle(*runtimes[2], 2, deadline))
                    return false;
                auto native = generation->snapshot();
                if(data->publisherPermit && data->publisherPermit->done.load(std::memory_order_acquire) &&
                   !data->publisherPermit->unsafe && data->publisherPermit->status != chl::CL_SUCCESS)
                    data->publisherPermit.reset(); // Only a completed local proof observation is retried.
                if(!phase(data->publisherPermit,
                          [data, config, native, deadline, permitInterval]
                          {
                              std::string target;
                              data->admin.get_service_as_string(target);
                              target += "@" + std::to_string(data->admin.getProviderId());
                              if(!rpc::ManagedStopBarrier::PublishReady(config,
                                                                        data->conf.RECORDING_GROUP,
                                                                        native.generation,
                                                                        target,
                                                                        {true, true, true, true, true}))
                                  return int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                              while(!deadline.expired() && !rpc::ManagedStopBarrier::Permit(config,
                                                                                            data->conf.RECORDING_GROUP,
                                                                                            native.generation))
                                  // No longer than the deadline, so that this step has
                                  // ended when the next round begins one.
                                  std::this_thread::sleep_for(
                                          std::min(deadline.remaining(),
                                                   std::chrono::duration_cast<rpc::RpcDeadline::Clock::duration>(
                                                           permitInterval)));
                              return deadline.expired() ? int(chl::CL_ERR_SHUTDOWN_INCOMPLETE) : int(chl::CL_SUCCESS);
                          }))
                    return false;
            }
            while(data->registry && !deadline.expired())
            {
                int result = data->registry->send_unregister_msg(data->id, deadline);
                if(result == chl::CL_SUCCESS)
                    break;
                if(result == chl::CL_ERR_OUTCOME_UNCONFIRMED)
                    return false;
                std::this_thread::sleep_for(1ms);
            }
            if(deadline.expired())
                return false;
            data->unregistered = true;
            // Main is the registry client's only user. Its stats loop ended
            // with the stop request. The admin runtime will drop the session
            // before retiring the sending MID.
            data->registry.reset();
        }
        return rpc::retireServices(owners, runtimes, deadline);
    };
    // How many steps a round left running when its deadline passed, for the
    // log. Each keeps running on its worker; the wait for the grapher to confirm
    // every chunk often outlasts one round (shutdown_ms), since the grapher's
    // merged chunks close on their own longer window.
    auto unsettledSteps = [&]
    {
        std::size_t steps = 0;
        for(auto const& step: data->initialized) steps += step && !step->done.load(std::memory_order_acquire);
        for(auto const* step: {&data->walStart,
                               &data->start,
                               &data->stopCollection,
                               &data->durable,
                               &data->stopExtraction,
                               &data->walStop,
                               &data->publisherPermit})
            steps += *step && !(*step)->done.load(std::memory_order_acquire);
        return steps;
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
            // A status write refused for capacity may still be admitted, but
            // only before the deadline of the round.
            publisher->pump(*runtimes[1], *previous, data);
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
        // Close public admission before any status write is requested. The
        // write itself runs on an admin worker under this round's deadline.
        owners[1]->quiesce();
        owners[2]->quiesce();
        // The record changes with the attempt, not with each of its rounds. A
        // later round asks for it again only if its last write failed.
        if(signalled || publisher->failed(lastRequest))
            lastRequest = publisher->request(rpc::LifecyclePublisher::record(
                    rpc::ShutdownState::Quiescing,
                    chl::CL_ERR_SHUTDOWN_INCOMPLETE,
                    attempt,
                    signalledAt,
                    generation->snapshot(),
                    data->store.nativeHandleCount() + data->extraction.nativeHandleCount()));
        publisher->pump(*runtimes[1], deadline, data);
        // The Stopped record is written by the recording owner's cleanup
        // callback; a drained runtime alone does not prove it is in place.
        if(stop(deadline, signalled ? 10ms : 250ms) && publisher->terminalPublished())
        {
            lifecycle.stopped();
            data->ingestion.shutDown();
            log_ingest_summary("exit",
                               data->ingestion.ingestCounters().snapshot(),
                               data->admission.counts().slot_waits);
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
                    generation->snapshot(),
                    data->store.nativeHandleCount() + data->extraction.nativeHandleCount(),
                    std::nullopt,
                    [attempt] {
                        LOG_WARNING("[ChronoKeeper] stop attempt {} incomplete; retaining data and native owners",
                                    attempt);
                    }));
            publisher->pump(*runtimes[1], deadline, data);
        }
        else if(log)
            LOG_WARNING("[ChronoKeeper] stop attempt {} not complete after round {}, {} s after the signal, with {} "
                        "step(s) still running; the stop goes on by itself",
                        attempt,
                        rounds.round(),
                        std::chrono::duration_cast<std::chrono::seconds>(failed - signalledAt).count(),
                        unsettledSteps());
    }
}
