#include <signal.h>
#include <cstdint>
#include <cstdlib>
#include <PlayerRegClient.h>
#include <RegistrationBackoff.h>
#include <PlayerStoreAdminService.h>
#include <PlaybackService.h>
#include <PlaybackRpcOwner.h>
#include <StoryChunkConsumerService.h>
#include <ArchiveReadingAgent.h>
#include <ChronoPlayerConfiguration.h>
#include <ConfigurationManager.h>
#include <cmd_arg_parse.h>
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
std::string address(chl::RPCProviderConf const& c)
{
    return c.PROTO_CONF + "://" + c.IP + ":" + std::to_string(c.BASE_PORT);
}
chl::ServiceId service(chl::RPCProviderConf const& c)
{
    return chl::ServiceId(c.PROTO_CONF, c.IP, c.BASE_PORT, c.SERVICE_PROVIDER_ID);
}
struct PlayerData
{
    chl::PlayerConfiguration conf;
    chl::PlayerIdCard id;
    chl::ServiceId admin;
    chl::StoryChunkIngestionQueue ingestion;
    chl::PlayerDataStore store;
    chl::ArchiveReadingRequestQueue requests;
    chl::ArchiveReadingAgent reader;
    std::unique_ptr<chl::PlayerRegistryClient> registry;
    bool started = false, unregistered = false;
    std::atomic<bool> queryProved{false};
    std::shared_ptr<rpc::LifecycleStep> queryPoll, ingestionPermit;
    std::shared_ptr<rpc::LifecycleStep> playback, recording, administration, registrySender, stopStore, stopReader;
    explicit PlayerData(chl::PlayerConfiguration const& c)
        : conf(c)
        , id(c.RECORDING_GROUP, service(c.PLAYBACK_SERVICE_CONF.RPC_CONF))
        , admin(service(c.DATA_STORE_ADMIN_SERVICE_CONF))
        , store(ingestion,
                c.DATA_STORE_CONF.max_story_chunk_size,
                c.DATA_STORE_CONF.story_chunk_duration_secs,
                c.DATA_STORE_CONF.acceptance_window_secs,
                c.DATA_STORE_CONF.inactive_story_delay_secs)
        , reader(requests, c.READER_CONF.story_files_dir)
    {}
};
} // namespace
int main(int argc, char** argv)
{
    setenv("NA_OFI_OP_RETRY_TIMEOUT", "10000", 0);
    setenv("FI_TCP_MAX_SAVED", "1024", 0);
    auto entered = rpc::RpcDeadline::Clock::now();
    signal(SIGTERM, request_stop);
    auto config = parse_conf_path_arg(argc, argv);
    if(config.empty())
        return 1;
    chl::ConfigurationManager manager(config);
    chl::PlayerConfiguration conf;
    if(conf.parseJsonConf(manager.PLAYER_JSON_CONF) != chl::CL_SUCCESS)
        return 1;
    if(chl::chrono_monitor::initialize(conf.LOG_CONF.LOGTYPE,
                                       conf.LOG_CONF.LOGFILE,
                                       conf.LOG_CONF.LOGLEVEL,
                                       conf.LOG_CONF.LOGNAME,
                                       conf.LOG_CONF.LOGFILESIZE,
                                       conf.LOG_CONF.LOGFILENUM,
                                       conf.LOG_CONF.FLUSHLEVEL) != 0)
        return 1;
    auto publisher = rpc::LifecyclePublisher::Create(config);
    rpc::LifecycleRecord lifecycle;
    auto deadline = rpc::RpcDeadline::fromStart(entered, std::chrono::milliseconds(conf.RPC_POLICY.startup_ms));
    auto data = std::make_shared<PlayerData>(conf);
    auto generation = std::make_shared<rpc::NativeProcessGeneration>(4);
    auto sending = std::make_shared<rpc::NativeMidRuntime>(generation);
    auto playbackRuntime = std::make_shared<rpc::RpcRuntime>(6);
    auto recordingRuntime = std::make_shared<rpc::RpcRuntime>();
    auto adminRuntime = std::make_shared<rpc::RpcRuntime>();
    auto playback = chl::PlaybackRpcOwner::Prepare(playbackRuntime,
                                                   conf.RPC_POLICY,
                                                   std::make_unique<rpc::NativeMidRuntime>(generation));
    auto recording = rpc::RpcBulkOwner::Prepare(recordingRuntime,
                                                conf.RPC_POLICY,
                                                false,
                                                std::make_unique<rpc::NativeMidRuntime>(generation));
    auto administration = rpc::RpcBulkOwner::Prepare(adminRuntime,
                                                     conf.RPC_POLICY,
                                                     false,
                                                     std::make_unique<rpc::NativeMidRuntime>(generation));
    playback->dependencies = data;
    recording->dependencies = data;
    administration->dependencies = data;
    int startup = rpc::startLifecycleStep(*playbackRuntime,
                                          deadline,
                                          data->playback,
                                          data,
                                          [data, playback]() -> int
                                          {
                                              auto const& conf = data->conf;
                                              int status = playback->initialize(
                                                      {address(conf.PLAYBACK_SERVICE_CONF.RPC_CONF),
                                                       MARGO_SERVER_MODE,
                                                       conf.PLAYBACK_SERVICE_CONF.INGESTION_THREAD_COUNT});
                                              if(status != chl::CL_SUCCESS)
                                                  return status;
                                              data->started = true;
                                              data->store.startDataCollection(3);
                                              data->reader.startArchiveReading(1);
                                              return chl::PlaybackService::CreatePlaybackService(
                                                             playback,
                                                             conf.PLAYBACK_SERVICE_CONF.RPC_CONF.SERVICE_PROVIDER_ID,
                                                             data->store,
                                                             data->requests)
                                                             ? chl::CL_SUCCESS
                                                             : chl::CL_ERR_UNKNOWN;
                                          });
    if(startup == chl::CL_SUCCESS)
        startup = rpc::waitLifecycleStep(data->playback, deadline, &stop_requests);
    if(startup == chl::CL_SUCCESS)
        startup = rpc::initializeService(
                recording,
                *recordingRuntime,
                {address(conf.RECORDING_SERVICE_CONF.RPC_CONF),
                 MARGO_SERVER_MODE,
                 conf.RECORDING_SERVICE_CONF.INGESTION_THREAD_COUNT},
                deadline,
                data->recording,
                data,
                [data, recording]
                {
                    recording->incoming.pieceBytes = data->conf.RECORDING_SERVICE_CONF.TRANSFER_PIECE_BYTES;
                    return chl::StoryChunkConsumerService::CreateChunkConsumerService(
                                   recording,
                                   data->conf.RECORDING_SERVICE_CONF.RPC_CONF.SERVICE_PROVIDER_ID,
                                   data->ingestion)
                                   ? chl::CL_SUCCESS
                                   : chl::CL_ERR_UNKNOWN;
                },
                &stop_requests);
    if(startup == chl::CL_SUCCESS)
        startup = rpc::initializeService(
                administration,
                *adminRuntime,
                {address(conf.DATA_STORE_ADMIN_SERVICE_CONF), MARGO_SERVER_MODE, 1},
                deadline,
                data->administration,
                data,
                [data, administration]
                {
                    return chl::PlayerStoreAdminService::CreatePlayerStoreAdminService(
                                   administration,
                                   data->conf.DATA_STORE_ADMIN_SERVICE_CONF.SERVICE_PROVIDER_ID,
                                   data->store)
                                   ? chl::CL_SUCCESS
                                   : chl::CL_ERR_UNKNOWN;
                },
                &stop_requests);
    if(startup == chl::CL_SUCCESS)
        startup = rpc::initializeRegistrySender(administration,
                                                *adminRuntime,
                                                sending,
                                                conf.DATA_STORE_ADMIN_SERVICE_CONF.PROTO_CONF + "://" +
                                                        conf.DATA_STORE_ADMIN_SERVICE_CONF.IP,
                                                deadline,
                                                data->registrySender,
                                                &stop_requests);
    if(startup == chl::CL_SUCCESS)
    {
        data->registry.reset(
                chl::PlayerRegistryClient::CreateRegistryClient(administration,
                                                                address(conf.VISOR_REGISTRY_SERVICE_CONF),
                                                                conf.VISOR_REGISTRY_SERVICE_CONF.SERVICE_PROVIDER_ID,
                                                                deadline,
                                                                sending->engine()));
        startup = data->registry ? chl::CL_ERR_UNKNOWN : chl::CL_ERR_SHUTDOWN_INCOMPLETE;
        while(data->registry && !deadline.expired() && !stop_requests)
        {
            startup = data->registry->send_register_msg(chl::PlayerRegistrationMsg(data->id, data->admin),
                                                        deadline,
                                                        &stop_requests);
            if(startup == chl::CL_SUCCESS)
                break;
            std::this_thread::sleep_for(1ms);
        }
    }
    auto pollQueries = [&]
    {
        if(!std::getenv("CHRONOLOG_DEPLOYMENT_ID") || data->queryProved.load(std::memory_order_acquire))
            return;
        auto local = rpc::RpcDeadline::after(std::chrono::milliseconds(conf.RPC_POLICY.attempt_ms));
        if(data->queryPoll && data->queryPoll->done.load(std::memory_order_acquire) && !data->queryPoll->unsafe)
            data->queryPoll.reset(); // Only a completed local observation is retried.
        rpc::startLifecycleStep(
                *adminRuntime,
                local,
                data->queryPoll,
                data,
                [data, playback, generation, config, local]
                {
                    auto native = generation->snapshot();
                    if(!rpc::ManagedStopBarrier::QueriesRequested(config,
                                                                  data->conf.RECORDING_GROUP,
                                                                  native.generation) ||
                       !playback->quiesceQueries(local))
                        return int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                    auto target = address(data->conf.PLAYBACK_SERVICE_CONF.RPC_CONF) + "@" +
                                  std::to_string(data->conf.PLAYBACK_SERVICE_CONF.RPC_CONF.SERVICE_PROVIDER_ID);
                    if(!rpc::ManagedStopBarrier::PublishQueriesQuiesced(
                               config,
                               data->conf.RECORDING_GROUP,
                               native.generation,
                               target,
                               {playback->closing(), playback->queriesSettled.load(), true}))
                        return int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                    data->queryProved.store(true, std::memory_order_release);
                    return int(chl::CL_SUCCESS);
                });
    };
    bool const startupSucceeded = startup == chl::CL_SUCCESS && !stop_requests;
    rpc::LifecycleStatus::Startup const startupProof{startupSucceeded, !startupSucceeded && stop_requests != 0};
    int exitCode = startupSucceeded ? 0 : 1;
    {
        // The playback runtime is drained last, after retireServices, so this
        // callback runs after all MIDs are finalized and every status step on
        // the admin runtime has settled. Installed before that runtime closes.
        std::weak_ptr<PlayerData> weak = data;
        playback->afterCleanup = [publisher, generation, weak, startupProof]
        {
            std::size_t handles = 0;
            if(auto alive = weak.lock())
                handles = alive->store.nativeHandleCount() + alive->reader.nativeHandleCount();
            publisher->publishTerminal(rpc::LifecyclePublisher::record(rpc::ShutdownState::Stopped,
                                                                       chl::CL_SUCCESS,
                                                                       0,
                                                                       {},
                                                                       generation->snapshot(),
                                                                       handles,
                                                                       startupProof));
        };
    }
    if(startupSucceeded)
    {
        publisher->request(
                rpc::LifecyclePublisher::record(rpc::ShutdownState::Running,
                                                chl::CL_SUCCESS,
                                                0,
                                                entered,
                                                generation->snapshot(),
                                                data->store.nativeHandleCount() + data->reader.nativeHandleCount(),
                                                startupProof));
        // Stats every 10 s; registers again with a visor that no longer knows
        // this player. Ends with the managed stop.
        chl::RegistrationMonitor registration(chl::RegistrationMonitor::Clock::now());
        while(!stop_requests)
        {
            publisher->pump(*adminRuntime, deadline, data);
            pollQueries();
            chl::pumpRegistration(registration,
                                  *data->registry,
                                  chl::PlayerStatsMsg(data->id),
                                  chl::PlayerRegistrationMsg(data->id, data->admin),
                                  "ChronoPlayer");
            std::this_thread::sleep_for(100ms);
        }
    }
    auto stop = [&](rpc::RpcDeadline const& stopDeadline)
    {
        playback->quiesce();
        for(auto const& init: {data->playback, data->recording, data->administration, data->registrySender})
            if(init)
            {
                rpc::waitLifecycleStep(init, stopDeadline);
                if(!init->done.load(std::memory_order_acquire) || init->unsafe)
                    return false;
            }
        // Keep readers/stores alive while an admitted coordinator or copied
        // response still needs them. Native unknown stays in its original C6.
        if(!data->unregistered && !playback->quiesceQueries(stopDeadline))
            return false;
        if(!data->unregistered)
        {
            if(data->ingestionPermit && data->ingestionPermit->done.load(std::memory_order_acquire) &&
               !data->ingestionPermit->unsafe && data->ingestionPermit->status != chl::CL_SUCCESS)
                data->ingestionPermit.reset(); // Only a completed local observation is retried.
            int admitted = rpc::startLifecycleStepWhenAvailable(
                    *adminRuntime,
                    stopDeadline,
                    data->ingestionPermit,
                    data,
                    [data, config, generation]
                    {
                        return rpc::ManagedStopBarrier::PermitPlayerIngestionStop(config,
                                                                                  data->conf.RECORDING_GROUP,
                                                                                  generation->snapshot().generation)
                                       ? int(chl::CL_SUCCESS)
                                       : int(chl::CL_ERR_SHUTDOWN_INCOMPLETE);
                    });
            if(admitted != chl::CL_SUCCESS ||
               rpc::waitLifecycleStep(data->ingestionPermit, stopDeadline) != chl::CL_SUCCESS)
                return false;
        }
        recording->quiesce();
        administration->quiesce();
        while(!playback->entriesIdle() || !administration->publicIdle() || recording->incoming.used())
        {
            if(stopDeadline.expired())
                return false;
            std::this_thread::sleep_for(1ms);
        }
        auto phase = [&](std::shared_ptr<rpc::LifecycleStep>& step, std::function<int()> action)
        {
            while(!stopDeadline.expired())
            {
                int status = rpc::startLifecycleStep(*adminRuntime, stopDeadline, step, data, action);
                if(status == chl::CL_SUCCESS)
                    return rpc::waitLifecycleStep(step, stopDeadline) == chl::CL_SUCCESS;
                if(status != chl::CL_ERR_RPC_CAPACITY)
                    return false;
                std::this_thread::sleep_for(1ms);
            }
            return false;
        };
        if(data->started && (!phase(data->stopReader,
                                    [data]
                                    {
                                        data->reader.shutdownArchiveReading();
                                        return chl::CL_SUCCESS;
                                    }) ||
                             !phase(data->stopStore,
                                    [data]
                                    {
                                        data->store.shutdownDataCollection();
                                        return chl::CL_SUCCESS;
                                    })))
            return false;
        if(!data->unregistered)
        {
            if(!rpc::allControlIdle(*recordingRuntime, 2, stopDeadline) ||
               !rpc::allControlIdle(*adminRuntime, 2, stopDeadline))
                return false;
            while(data->registry && !stopDeadline.expired())
            {
                int result = data->registry->send_unregister_msg(data->id, stopDeadline);
                if(result == chl::CL_SUCCESS)
                    break;
                if(result == chl::CL_ERR_OUTCOME_UNCONFIRMED)
                    return false;
                std::this_thread::sleep_for(1ms);
            }
            if(stopDeadline.expired())
                return false;
            data->unregistered = true;
            // The admin runtime drops the registry session before it
            // retires the sending engine.
            data->registry.reset();
        }
        playback->retirementReady = true;
        if(!rpc::retireServices({recording, administration}, {recordingRuntime, adminRuntime}, stopDeadline))
            return false;
        return playbackRuntime->drain(stopDeadline) == chl::CL_SUCCESS;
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
            publisher->pump(*adminRuntime, *previous, data);
            pollQueries();
            std::this_thread::sleep_for(100ms);
            continue;
        }
        bool const signalled = begin == rpc::StopRounds::Begin::Attempt;
        if(signalled)
        {
            attempt = ++lifecycle.attempts;
            signalledAt = now;
        }
        auto stopDeadline = rpc::RpcDeadline::fromStart(now, std::chrono::milliseconds(conf.RPC_POLICY.shutdown_ms));
        previous = stopDeadline;
        publisher->beginAttempt(attempt, signalledAt);
        lifecycle.quiesce();
        // Close query admission before any status write is requested. Recording
        // stays open: dual-endpoint extractors still need it.
        playback->quiesce();
        // The record changes with the attempt, not with each of its rounds. A
        // later round asks for it again only if its last write failed.
        if(signalled || publisher->failed(lastRequest))
            lastRequest = publisher->request(
                    rpc::LifecyclePublisher::record(rpc::ShutdownState::Quiescing,
                                                    chl::CL_ERR_SHUTDOWN_INCOMPLETE,
                                                    attempt,
                                                    signalledAt,
                                                    generation->snapshot(),
                                                    data->store.nativeHandleCount() + data->reader.nativeHandleCount(),
                                                    startupProof));
        publisher->pump(*adminRuntime, stopDeadline, data);
        // The Stopped record is written by the playback owner's cleanup callback.
        if(stop(stopDeadline) && publisher->terminalPublished())
        {
            lifecycle.stopped();
            return exitCode;
        }
        lifecycle.draining();
        auto const failed = rpc::RpcDeadline::Clock::now();
        bool const expired = stopDeadline.expired();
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
                    data->store.nativeHandleCount() + data->reader.nativeHandleCount(),
                    startupProof,
                    [attempt] {
                        LOG_WARNING("[ChronoPlayer] stop attempt {} incomplete; retaining native work and data",
                                    attempt);
                    }));
            publisher->pump(*adminRuntime, stopDeadline, data);
        }
        else if(log)
            LOG_WARNING("[ChronoPlayer] stop attempt {} not complete after round {}, {} s after the signal; the "
                        "stop goes on by itself",
                        attempt,
                        rounds.round(),
                        std::chrono::duration_cast<std::chrono::seconds>(failed - signalledAt).count());
    }
}
