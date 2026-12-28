#include <private/NativeThreadLabel.h>
#include <unistd.h>
#include <algorithm>
#include <map>
#include <mutex>
#include <chrono>
#include <string>
#include <cstdint>
#include <limits>
#include <memory>
#include <deque>
#include <tuple>
#include <unordered_set>
#include <thallium.hpp>

#include <chronolog_errcode.h>
#include <KeeperDataStore.h>
#include <StoryIdOf.h>
#include <chrono_monitor.h>

namespace chl = chronolog;
namespace tl = thallium;

uint64_t chronolog::KeeperDataStore::wallTimeNs() const { return clock ? clock() : keeperWallTimeNs(); }

uint64_t chronolog::KeeperDataStore::retirementCutoff(uint64_t stop_time) const
{
    auto const early = admissionWindow ? admissionWindow->earlyBound() : 0;
    return stop_time + std::min(early, std::numeric_limits<uint64_t>::max() - stop_time);
}

uint64_t chronolog::KeeperDataStore::sealBound(StoryId story_id)
{
    if(!usesAdmissionWindow())
        return 0;

    // A check the scan misses reads the raised floor, or has already published
    // its enqueue. The pending read below accounts for the enqueued event.
    const auto floor = admissionWindow->raiseToClock();
    const auto registered = admissionWindow->lowestRegistered();
    const auto observed = std::min(floor, registered);
    auto previous = registrationFrontier.load();
    // A registration can publish a stale initial floor sample after the scan
    // and still check against the raised floor. Keep the earlier guarantee.
    while(previous < observed && !registrationFrontier.compare_exchange_weak(previous, observed)) {}

    const auto pending = theIngestionQueue.oldestPendingTime(story_id);
    return std::min(std::max(previous, observed), pending);
}

chronolog::SealedFrontier chronolog::KeeperDataStore::sealedFrontier(StoryId story_id)
{
    if(!usesAdmissionWindow())
        return {0, FrontierState::MODE_OFF};

    std::lock_guard frontierLock(frontierMutex);
    const auto ceiling = frontierCeiling.load();
    if(ceiling == 0)
        return {0, FrontierState::RESTART_GATE};

    auto pipeline = theMapOfStoryPipelines.find(story_id);
    const auto frontier =
            pipeline != theMapOfStoryPipelines.end() ? pipeline->second->TimelineStart() : sealBound(story_id);
    auto highWater = sealedFrontierHighWater.find(story_id);
    if(highWater == sealedFrontierHighWater.end())
        return {std::min(frontier, ceiling), FrontierState::CLAIM};

    const auto result = std::min(std::max(frontier, highWater->second), ceiling);
    highWater->second = std::max(highWater->second, result);
    return {result, FrontierState::CLAIM};
}

void chronolog::KeeperDataStore::setFrontierCeiling(uint64_t ceiling) { frontierCeiling.store(ceiling); }

////////////////////////

int chronolog::KeeperDataStore::startStoryRecording(std::string const& chronicle,
                                                    std::string const& story,
                                                    chronolog::StoryId const& story_id,
                                                    uint64_t start_time,
                                                    uint32_t time_chunk_duration,
                                                    uint32_t access_window)
{
    LOG_INFO("[KeeperDataStore] Start recording story: Chronicle={}, Story={}, StoryID={}", chronicle, story, story_id);

    // Get dataStoreMutex, check for story_id_presense & add new KeeperStoryPipeline if needed
    std::lock_guard storeLock(dataStoreMutex);
    // The id is in use again, so a drop this keeper was told about earlier
    // belongs to a story that no longer exists -- story ids are a hash of the
    // chronicle and story name, so a recreated story reuses the id.
    theTailStore.clearDroppedStory(story_id);
    auto pipeline_iter = theMapOfStoryPipelines.find(story_id);
    if(pipeline_iter != theMapOfStoryPipelines.end())
    {
        LOG_INFO("[KeeperDataStore] Story already being recorded. StoryID: {}", story_id);
        //check it the pipeline was put on the waitingForExit list by the previous acquisition
        // and remove it from there
        auto waiting_iter = pipelinesWaitingForExit.find(story_id);
        if(waiting_iter != pipelinesWaitingForExit.end())
        {
            pipelinesWaitingForExit.erase(waiting_iter);
        }
        startedByDurableWrite.erase(story_id);

        return chronolog::CL_SUCCESS;
    }

    return (addStoryPipeline(chronicle, story, story_id, start_time) != nullptr) ? chronolog::CL_SUCCESS
                                                                                 : chronolog::CL_ERR_UNKNOWN;
}

////////////////////////

chronolog::KeeperStoryPipeline* chronolog::KeeperDataStore::addStoryPipeline(std::string const& chronicle,
                                                                             std::string const& story,
                                                                             chronolog::StoryId const& story_id,
                                                                             uint64_t start_time)
{
    std::lock_guard frontierLock(frontierMutex);
    // Check for a duplicate before constructing a pipeline. Its constructor
    // registers the active tail source for this story.
    auto [entry, inserted] = theMapOfStoryPipelines.try_emplace(story_id, nullptr);
    if(!inserted)
    {
        LOG_ERROR("[KeeperDataStore] Cannot add a second KeeperStoryPipeline for StoryID: {}.", story_id);
        return nullptr;
    }

    auto highWater = sealedFrontierHighWater.end();
    bool insertedHighWater = false;
    std::unique_ptr<chl::KeeperStoryPipeline> pipeline;
    try
    {
        const auto mode = usesAdmissionWindow() ? IngestWindowMode::Reject : IngestWindowMode::Off;
        uint64_t initialFrontier = 0;
        if(mode == IngestWindowMode::Reject)
        {
            // Preserve claims made before this pipeline existed, even if its
            // timeline starts earlier.
            initialFrontier = sealBound(story_id);
            std::tie(highWater, insertedHighWater) = sealedFrontierHighWater.try_emplace(story_id, initialFrontier);
            // A check that publishes after the scan uses at least this floor.
            // A released ticket already queued its event for the orphan read.
            const auto floor = admissionWindow->floor();
            const auto registered = admissionWindow->lowestRegistered();
            const auto oldestOrphan = theIngestionQueue.oldestOrphanTime(story_id);
            start_time = std::min({start_time, floor, registered, oldestOrphan});
        }

        pipeline = std::make_unique<chl::KeeperStoryPipeline>(
                theExtractionQueue,
                theTailStore,
                chronicle,
                story,
                story_id,
                start_time,
                story_chunk_duration_secs,
                acceptance_window_secs,
                mode,
                [this] { return wallTimeNs(); },
                &theIngestionQueue.ingestCounters());
        theIngestionQueue.addStoryIngestionHandle(story_id, pipeline->getActiveIngestionHandle());
        if(highWater != sealedFrontierHighWater.end())
            highWater->second = std::max(highWater->second, initialFrontier);
    }
    catch(...)
    {
        theMapOfStoryPipelines.erase(entry);
        if(insertedHighWater)
            sealedFrontierHighWater.erase(highWater);
        throw;
    }
    entry->second = pipeline.release();
    LOG_INFO("[KeeperDataStore] New KeeperStoryPipeline created successfully. StoryID: {}", story_id);
    return entry->second;
}

////////////////////////

int chronolog::KeeperDataStore::ensureStoryPipeline(std::string const& chronicle,
                                                    std::string const& story,
                                                    chronolog::StoryId const& story_id)
{
    // No clearDroppedStory here: only a start_story_recording from the visor
    // says the id belongs to a new story. A durable write may come from a
    // client that has not learnt of a destroy yet.
    std::lock_guard storeLock(dataStoreMutex);
    if(theMapOfStoryPipelines.find(story_id) != theMapOfStoryPipelines.end())
    {
        return chronolog::CL_SUCCESS;
    }
    // After shutdownDataCollection the collection threads may have exited:
    // nothing would collect, seal or retire a new pipeline.
    if(!acceptingPipelines)
    {
        LOG_WARNING("[KeeperDataStore] Durable write for Chronicle={}, Story={}, StoryID={} refused: data collection "
                    "is shutting down",
                    chronicle,
                    story,
                    story_id);
        return chronolog::CL_ERR_UNKNOWN;
    }

    LOG_INFO("[KeeperDataStore] Durable write starts a pipeline for a story not recorded here: Chronicle={}, "
             "Story={}, StoryID={}",
             chronicle,
             story,
             story_id);
    uint64_t const current_time = wallTimeNs();
    KeeperStoryPipeline* pipeline = addStoryPipeline(chronicle, story, story_id, current_time);
    if(pipeline == nullptr)
    {
        return chronolog::CL_ERR_UNKNOWN;
    }
    // Nothing on this keeper will stop the story, so it waits for exit as a
    // stopped story's pipeline does: it retires an acceptance window from now
    // unless a start_story_recording takes it off the list first. A later
    // durable write for the retired story starts a new one.
    pipelinesWaitingForExit[story_id] = {pipeline,
                                         current_time + pipeline->getAcceptanceWindow(),
                                         retirementCutoff(current_time)};
    startedByDurableWrite.insert(story_id);
    return chronolog::CL_SUCCESS;
}

////////////////////////

int chronolog::KeeperDataStore::stopStoryRecording(chronolog::StoryId const& story_id)
{
    uint64_t const stop_time = usesAdmissionWindow() ? wallTimeNs() : 0;
    LOG_DEBUG("[KeeperDataStore] Initiating stop recording for StoryID={}", story_id);
    // we do not yet disengage the KeeperStoryPipeline from the IngestionQueue right away
    // but put it on the WaitingForExit list to be finalized, persisted to disk , and
    // removed from memory at exit_time = now+acceptance_window...
    // unless there's a new story acquisition request comes before that moment
    std::lock_guard storeLock(dataStoreMutex);
    auto pipeline_iter = theMapOfStoryPipelines.find(story_id);
    if(pipeline_iter != theMapOfStoryPipelines.end())
    {
        auto* pipeline = pipeline_iter->second;
        uint64_t const exit_time = wallTimeNs() + pipeline->getAcceptanceWindow();
        pipelinesWaitingForExit[story_id] = {pipeline, exit_time, retirementCutoff(stop_time)};
        // the visor stopped it: it decays as any stopped story's
        startedByDurableWrite.erase(story_id);
        LOG_INFO(
                "[KeeperDataStore] Added KeeperStoryPipeline to waiting list for finalization. StoryID={}, ExitTime={}",
                story_id,
                exit_time);
    }
    else
    {
        LOG_WARNING("[KeeperDataStore] Attempted to stop recording for non-existent StoryID={}", story_id);
    }
    return chronolog::CL_SUCCESS;
}

////////////////////////

void chronolog::KeeperDataStore::collectIngestedEvents()
{
    theIngestionQueue.drainOrphanEvents();
    std::lock_guard storeLock(dataStoreMutex);
    LOG_DEBUG("[KeeperDataStore] Initiating collection of ingested events. Current state={}, Active "
              "KeeperStoryPipelines={}, "
              "PipelinesWaitingForExit={}, ThreadID={}",
              state.load(),
              theMapOfStoryPipelines.size(),
              pipelinesWaitingForExit.size(),
              chronolog::rpc::nativeThreadLabel());
    for(auto pipeline_iter = theMapOfStoryPipelines.begin(); pipeline_iter != theMapOfStoryPipelines.end();
        ++pipeline_iter)
    {
        //INNA: this can be delegated to different threads handling individual storylines...
        (*pipeline_iter).second->collectIngestedEvents();
    }
}

////////////////////////
void chronolog::KeeperDataStore::extractDecayedStoryChunks()
{
    bool const use_bound = usesAdmissionWindow();
    uint64_t const current_time = use_bound ? 0 : wallTimeNs();
    // Raise the floor on every pass, in both modes and with no story
    // recorded, so off counts the same refusals reject makes after an idle
    // period and a backward clock step.
    if(admissionWindow != nullptr)
        admissionWindow->raiseToClock();
    std::lock_guard storeLock(dataStoreMutex);
    LOG_DEBUG("[KeeperDataStore] Initiating extraction of decayed story chunks. Current state={}, Active "
              "KeeperStoryPipelines={}, PipelinesWaitingForExit={}, ThreadID={}",
              state.load(),
              theMapOfStoryPipelines.size(),
              pipelinesWaitingForExit.size(),
              chronolog::rpc::nativeThreadLabel());

    for(auto const& [story_id, pipeline]: theMapOfStoryPipelines)
    {
        if(use_bound)
            pipeline->sealStoryChunksThrough(sealBound(story_id));
        else
            pipeline->extractDecayedStoryChunks(current_time);
    }
}
////////////////////////

void chronolog::KeeperDataStore::retireDecayedPipelines()
{
    {
        std::lock_guard storeLock(dataStoreMutex);
        LOG_DEBUG("[KeeperDataStore] Initiating retirement of decayed pipelines. Current state={}, Active "
                  "KeeperStoryPipelines={}, PipelinesWaitingForExit={}, ThreadID={}",
                  state.load(),
                  theMapOfStoryPipelines.size(),
                  pipelinesWaitingForExit.size(),
                  chronolog::rpc::nativeThreadLabel());

        uint64_t const current_time = wallTimeNs();
        bool const use_bound = usesAdmissionWindow();
        for(auto pipeline_iter = pipelinesWaitingForExit.begin(); pipeline_iter != pipelinesWaitingForExit.end();)
        {
            auto& waiting = pipeline_iter->second;
            if(current_time < waiting.exitTime)
            {
                ++pipeline_iter;
                continue;
            }

            auto* pipeline = waiting.pipeline;
            auto const story_id = pipeline_iter->first;
            if(acceptingPipelines && startedByDurableWrite.count(story_id) != 0)
            {
                // The client may still hold this story, so each merge extends
                // the exit delay and starts a new wait for the keepalive to lapse.
                auto const kept_until = pipeline->lastEventArrival() + pipeline->getAcceptanceWindow();
                if(kept_until > waiting.exitTime)
                {
                    waiting.exitTime = kept_until;
                    waiting.durableLapseRecorded = false;
                    if(current_time < waiting.exitTime)
                    {
                        ++pipeline_iter;
                        continue;
                    }
                }
                if(use_bound && !waiting.durableLapseRecorded)
                {
                    // This is the stop time for admissions since the last merge.
                    // Save it once so the bound can catch up on later passes.
                    waiting.sealThrough = std::max(waiting.sealThrough, retirementCutoff(current_time));
                    waiting.durableLapseRecorded = true;
                    ++pipeline_iter;
                    continue;
                }
            }

            // Pre-stop admissions can be stamped as late as stop time plus
            // the early bound. A backward clock step can put one beyond that
            // cutoff. If it arrives after retirement, orphan rescue archives it.
            // The daemon drains recording RPCs before closing collection.
            if(acceptingPipelines && use_bound && sealBound(story_id) <= waiting.sealThrough)
            {
                ++pipeline_iter;
                continue;
            }

            startedByDurableWrite.erase(story_id);
            retiredStoryNames[story_id] = std::make_pair(pipeline->getChronicleName(), pipeline->getStoryName());
            pipeline_iter = pipelinesWaitingForExit.erase(pipeline_iter);
            {
                std::lock_guard frontierLock(frontierMutex);
                theMapOfStoryPipelines.erase(story_id);
                theIngestionQueue.removeIngestionHandle(story_id);
                pipeline->finalize();
                delete pipeline;
            }
            theTailStore.releaseStoryTail(story_id);
        }
    }

    // Rescue any events stranded in the ingestion orphan queue for stories that
    // were just retired (or retired earlier) and seal them for archival before
    // they are lost. Invoked here so a direct retireDecayedPipelines() call --
    // including the per-tick one -- always performs the rescue.
    sealOrphanedEvents();

    LOG_DEBUG("[KeeperDataStore] Completed retirement of decayed pipelines. ThreadID={}",
              chronolog::rpc::nativeThreadLabel());
}

void chronolog::KeeperDataStore::sealOrphanedEvents()
{
    // Late events that arrived after their story's pipeline was retired can no
    // longer be re-homed into a live ingestion handle (drainOrphanEvents only
    // re-homes to existing handles). Rather than let them languish in the
    // orphan queue and be dropped at shutdown, seal them into a recovery
    // StoryChunk -- using the story's retained names -- and hand it to the
    // extraction queue for archival.
    std::unordered_set<chl::StoryId> orphan_story_ids = theIngestionQueue.orphanStoryIds();
    if(orphan_story_ids.empty())
    {
        return;
    }

    struct OrphanRescueGuard
    {
        IngestionQueue& queue;
        ~OrphanRescueGuard() { queue.finishOrphanRescue(); }
    };

    std::lock_guard storeLock(dataStoreMutex);
    for(chl::StoryId const& story_id: orphan_story_ids)
    {
        // Active stories: the tick's drainOrphanEvents re-homes their events
        // into the live handle, so leave those alone.
        if(theMapOfStoryPipelines.find(story_id) != theMapOfStoryPipelines.end())
        {
            continue;
        }
        // Stories never acquired on this keeper: keep buffering (an acquisition
        // may still be in flight) and we have no names to seal them with anyway.
        auto name_iter = retiredStoryNames.find(story_id);
        if(name_iter == retiredStoryNames.end())
        {
            continue;
        }

        OrphanRescueGuard rescueGuard{theIngestionQueue};
        std::deque<chl::LogEvent> orphans = theIngestionQueue.extractOrphansForStory(story_id, /*keep_pending=*/true);
        if(orphans.empty())
        {
            continue;
        }

        uint64_t min_time = orphans.front().time();
        uint64_t max_time = orphans.front().time();
        for(auto const& orphan_event: orphans)
        {
            min_time = std::min(min_time, orphan_event.time());
            max_time = std::max(max_time, orphan_event.time());
        }
        // StoryChunk end_time is exclusive; +1 so the latest event fits.
        auto recovery_chunk = std::make_unique<chl::StoryChunk>(name_iter->second.first,
                                                                name_iter->second.second,
                                                                story_id,
                                                                min_time,
                                                                max_time + 1,
                                                                orphans.size());
        for(auto const& orphan_event: orphans)
            if(!recovery_chunk->insertEvent(orphan_event))
                theIngestionQueue.ingestCounters().recordDiscard(story_id);

        if(!recovery_chunk->empty())
        {
            LOG_WARNING("[KeeperDataStore] Sealed {} late orphaned event(s) for retired story {} into a recovery "
                        "chunk for archival.",
                        recovery_chunk->getEventCount(),
                        story_id);
            // through the retention store (which stashes it to the extraction
            // queue itself) so the recovery data gets the same durability
            // gating as a regular sealed chunk
            theTailStore.ingestSealedChunk(story_id, recovery_chunk.release());
            // the story is retired: nothing reads its tail, and without the
            // release the recovery chunk would never be freed
            theTailStore.releaseStoryTail(story_id);
        }
    }
}

////////////////////////

chronolog::StoryId chronolog::recoveredStoryId(chronolog::RecoveredStory const& story)
{
    return story.has_names ? chl::storyIdOf(story.chronicle, story.story) : story.wal_story_id;
}

std::size_t chronolog::KeeperDataStore::replayRecoveredEvents(chronolog::RecoveredState& recovered)
{
    uint64_t const chunk_duration = uint64_t{std::max<uint32_t>(story_chunk_duration_secs, 1)} * 1000000000ULL;
    std::size_t chunks_handed_over = 0;
    for(auto& [wal_story_id, story]: recovered.stories)
    {
        if(story.events.empty())
        {
            continue;
        }
        if(!story.has_names)
        {
            // only a bug writes an E record before its story's N record; the
            // WAL keeps the events, but no name means no archive to ship to
            LOG_WARNING("[KeeperDataStore] WAL replay: StoryID={} has {} recovered event(s) but no names; not "
                        "shipping them",
                        wal_story_id,
                        story.events.size());
            continue;
        }

        chl::StoryId const story_id = recoveredStoryId(story);
        chl::StoryChunk* chunk = nullptr;
        auto hand_over = [&]()
        {
            if(chunk->empty())
            {
                delete chunk;
            }
            else
            {
                theTailStore.ingestSealedChunk(story_id, chunk);
                ++chunks_handed_over;
            }
            chunk = nullptr;
        };
        // events are ordered by time first, so each chunk is complete once an
        // event falls past its end
        for(auto& [sequence, recovered_event]: story.events)
        {
            if(chunk != nullptr && recovered_event.time() >= chunk->getEndTime())
            {
                hand_over();
            }
            if(chunk == nullptr)
            {
                uint64_t const start_time = recovered_event.time() - (recovered_event.time() % chunk_duration);
                chunk = new chl::StoryChunk(story.chronicle,
                                            story.story,
                                            story_id,
                                            start_time,
                                            start_time + chunk_duration);
            }
            // moved, not copied, so startup does not hold every pending payload
            // twice; a refused event is left in place for the warning
            recovered_event.storyId = story_id;
            if(chunk->insertEvent(std::move(recovered_event)) == 0)
            {
                // a durable write never logs an empty record, so this is a bug too
                LOG_WARNING("[KeeperDataStore] WAL replay: StoryID={} event {}:{}:{} could not be placed; dropping "
                            "it",
                            story_id,
                            recovered_event.time(),
                            recovered_event.getClientId(),
                            recovered_event.index());
                theIngestionQueue.ingestCounters().recordDiscard(story_id);
                theTailStore.eventDiscarded(story_id, sequence);
            }
        }
        if(chunk != nullptr)
        {
            hand_over();
        }
        // no pipeline reads these chunks' tail, and without the release they
        // would never be freed (as in sealOrphanedEvents)
        theTailStore.releaseStoryTail(story_id);
    }
    return chunks_handed_over;
}

////////////////////////

void chronolog::KeeperDataStore::applyWatermarkReport(chronolog::StoryId const& story_id, uint64_t w)
{
    theTailStore.confirmPersisted(story_id, w);
}

void chronolog::KeeperDataStore::applyWatermarkReport(chronolog::StoryId const& story_id,
                                                      chronolog::StoryWatermarkReport const& report)
{
    theTailStore.applyReport(story_id, report);
}

////////////////////////

void chronolog::KeeperDataStore::dataCollectionTask()
{
    //run dataCollectionTask as long as the state == RUNNING
    // or there're still events left to collect and
    // storyPipelines left to retire...
    tl::xstream es = tl::xstream::self();
    LOG_DEBUG("[KeeperDataStore] Initiating DataCollectionTask. ESrank={}, ThreadID={}",
              es.get_rank(),
              chronolog::rpc::nativeThreadLabel());

    for(;;)
    {
        if(is_shutting_down())
        {
            std::lock_guard storeLock(dataStoreMutex);
            if(theMapOfStoryPipelines.empty() && theIngestionQueue.is_empty())
                break;
        }
        LOG_DEBUG("[KeeperDataStore] Running DataCollection iteration. ESrank={}, ThreadID={}",
                  es.get_rank(),
                  chronolog::rpc::nativeThreadLabel());
        for(int i = 0; i < 1; ++i)
        {
            collectIngestedEvents();
            sleep(1);
        }
        extractDecayedStoryChunks();
        retireDecayedPipelines();
        // re-send retained chunks whose ack or covering watermark never
        // arrived (transient grapher outage); the store's mutex makes the
        // call safe and idempotent across the data-collection ULTs
        theTailStore.requeueStalled(std::chrono::seconds(watermark_resend_timeout_secs));
        // free durable chunks the archive visibility delay kept past the
        // report that made them durable
        theTailStore.freeDurableChunks();
    }
    LOG_DEBUG("[KeeperDataStore] Exiting DataCollectionTask thread {}", chronolog::rpc::nativeThreadLabel());
}

////////////////////////
void chronolog::KeeperDataStore::startDataCollection(int stream_count)
{
    std::lock_guard storeLock(dataStoreStateMutex);
    if(is_running() || is_shutting_down())
    {
        LOG_INFO("[KeeperDataStore] Data collection is already running or shutting down. Ignoring request.");
        return;
    }

    LOG_INFO("[KeeperDataStore] Starting data collection. StreamCount={}, ThreadID={}",
             stream_count,
             chronolog::rpc::nativeThreadLabel());
    state = RUNNING;

    for(int i = 0; i < stream_count; ++i)
    {
        tl::managed<tl::xstream> es = tl::xstream::create();
        dataStoreStreams.push_back(std::move(es));
        nativeHandles_.fetch_add(1, std::memory_order_release);
    }

    for(int i = 0; i < 2 * stream_count; ++i)
    {
        tl::managed<tl::thread> th =
                dataStoreStreams[i % (dataStoreStreams.size())]->make_thread([p = this]() { p->dataCollectionTask(); });
        dataStoreThreads.push_back(std::move(th));
        nativeHandles_.fetch_add(1, std::memory_order_release);
    }
    LOG_INFO("[KeeperDataStore] Data collection started successfully. Stream count={}, ThreadID={}",
             stream_count,
             chronolog::rpc::nativeThreadLabel());
}
//////////////////////////////

void chronolog::KeeperDataStore::shutdownDataCollection()
{
    collectionJoin.finish(
            [this]
            {
                {
                    // Closed before the state changes: a collection thread exits only
                    // once it sees SHUTTING_DOWN and no pipeline left, so a pipeline that
                    // ensureStoryPipeline added before this keeps the threads running
                    // until it retires, and none is added after.
                    std::lock_guard storeLock(dataStoreMutex);
                    LOG_INFO("[KeeperDataStore] Initiating shutdown of DataCollection. CurrentState={}, Active "
                             "KeeperStoryPipelines={}, PipelinesWaitingForExit={}",
                             state.load(),
                             theMapOfStoryPipelines.size(),
                             pipelinesWaitingForExit.size());
                    acceptingPipelines = false;
                    uint64_t const current_time = wallTimeNs();
                    for(auto const& [story_id, pipeline]: theMapOfStoryPipelines)
                    {
                        pipelinesWaitingForExit.try_emplace(
                                story_id,
                                WaitingForExit{pipeline, current_time + pipeline->getAcceptanceWindow(), 0});
                    }
                }
                // switch the state to shuttingDown
                {
                    std::lock_guard stateLock(dataStoreStateMutex);
                    state = SHUTTING_DOWN;
                }

                // Join threads & execution streams after publishing state under a short lock
                // and just wait until all the events are collected and
                // all the storyPipelines decay and retire
                for(auto& th: dataStoreThreads) { th->join(); }
                auto dataStoreThreadsCount = dataStoreThreads.size();
                dataStoreThreads.clear();
                nativeHandles_.fetch_sub(dataStoreThreadsCount, std::memory_order_release);
                LOG_INFO("[KeeperDataStore] All data collection threads have been joined.");

                for(auto& es: dataStoreStreams) { es->join(); }
                auto dataStoreStreamsCount = dataStoreStreams.size();
                dataStoreStreams.clear();
                nativeHandles_.fetch_sub(dataStoreStreamsCount, std::memory_order_release);
                LOG_INFO("[KeeperDataStore] All data collection streams have been joined.");
                LOG_INFO("[KeeperDataStore] DataCollection shutdown completed.");
            });
}

///////////////////////

//
chronolog::KeeperDataStore::~KeeperDataStore()
{
    LOG_INFO("[KeeperDataStore] Destructor called. Initiating shutdown.");
    shutdownDataCollection();
}
