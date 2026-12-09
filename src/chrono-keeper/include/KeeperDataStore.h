#ifndef KEEPER_DATA_STORE_H
#define KEEPER_DATA_STORE_H

#include <algorithm>
#include <atomic>
#include <limits>
#include <vector>
#include <list>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <cstdint>

#include <thallium.hpp>
#include <LifecycleRecord.h>

#include <AdmissionWindow.h>
#include <ChunkReceipt.h>
#include <HotRangeResponse.h>
#include <StoryChunk.h>
#include "IngestionQueue.h"
#include "KeeperStoryPipeline.h"
#include "StoryChunkExtractionQueue.h"
#include "WalRecoveredState.h"


namespace chronolog
{

// The id a story recovered from the WAL is recorded and released under: the
// id computed from its names, the way the visor assigns it, so a WAL written by
// a build that computed ids differently still joins the live story; the id the
// WAL recorded when it has no names.
StoryId recoveredStoryId(RecoveredStory const&);


class KeeperDataStore
{

    enum DataStoreState
    {
        UNKNOWN = 0,
        RUNNING = 1,      //  active stories
        SHUTTING_DOWN = 2 // Shutting down services
    };


public:
    KeeperDataStore(IngestionQueue& ingestion_queue,
                    StoryChunkExtractionQueue& extraction_queue,
                    KeeperChunkRetentionStore& tail_store,
                    uint32_t max_chunk_size = 4096,
                    uint32_t story_chunk_duration_secs = 30,
                    uint32_t acceptance_window_secs = 60,
                    uint32_t inactive_pipeline_delay_secs = 300,
                    uint32_t watermark_resend_timeout_secs = 300,
                    AdmissionWindow* admission_window = nullptr,
                    AdmissionWindow::Clock clock_source = {})
        : state(UNKNOWN)
        , theIngestionQueue(ingestion_queue)
        , theExtractionQueue(extraction_queue)
        , theTailStore(tail_store)
        , admissionWindow(admission_window)
        , clock(std::move(clock_source))
        , story_chunk_size(max_chunk_size)
        , story_chunk_duration_secs(story_chunk_duration_secs)
        , acceptance_window_secs(acceptance_window_secs)
        , inactive_pipeline_delay_secs(inactive_pipeline_delay_secs)
        , watermark_resend_timeout_secs(watermark_resend_timeout_secs)
    {}

    ~KeeperDataStore();
    std::size_t nativeHandleCount() const noexcept { return nativeHandles_.load(std::memory_order_acquire); }

    bool is_running() const { return (RUNNING == state); }

    bool is_shutting_down() const { return (SHUTTING_DOWN == state); }

    int startStoryRecording(ChronicleName const&,
                            StoryName const&,
                            StoryId const&,
                            uint64_t start_time,
                            uint32_t time_chunk_ranularity = 30,
                            uint32_t access_window = 60);

    // A durable write for a story this keeper has no pipeline for (it
    // restarted while a client held the story, and the visor's start has not
    // reached it yet): starts one with the keeper's own durations and now as
    // its start time, and lets it decay as a stopped story's pipeline does
    // unless a start_story_recording keeps it. Unlike startStoryRecording it
    // leaves the retention store's drop mark for the id in place, so a stale
    // writer cannot undo a destroy. While events keep reaching such a
    // pipeline, retirement moves its exit an acceptance window past the last
    // of them, so a client still writing to the story (whose visor start never
    // reached this keeper) does not lose the pipeline and its tail every
    // window. A pipeline that exists is left as it is.
    // Takes dataStoreMutex, so KeeperDurableWriter calls it only for a story
    // with no ingestion handle. Once data collection has started shutting
    // down it adds nothing and returns CL_ERR_UNKNOWN.
    int ensureStoryPipeline(ChronicleName const&, StoryName const&, StoryId const&);

    int stopStoryRecording(StoryId const&);

    void collectIngestedEvents();

    // Zero means no bound with the window unset or Off. When sealing a
    // pipeline, hold dataStoreMutex to keep its handle attached.
    uint64_t sealBound(StoryId story_id);

    // Sample before fetching retained chunks. Never call while holding tailMutex.
    // The state says which case gave the value: MODE_OFF without a window or
    // under Off, RESTART_GATE while the ceiling is 0 (both with value 0), and
    // CLAIM otherwise, also when the computed frontier is 0 (a clock at most
    // the late bound past the epoch), which claims nothing.
    SealedFrontier sealedFrontier(StoryId story_id);
    void setFrontierCeiling(uint64_t ceiling); // 0: no claim (restart gate closed)

    void extractDecayedStoryChunks();

    void retireDecayedPipelines();

    // Seal late/orphaned events for already-retired stories into recovery
    // StoryChunks handed to the extraction queue, so they are archived instead
    // of stranded in the ingestion orphan queue and dropped at shutdown.
    void sealOrphanedEvents();

    // At startup, before the keeper takes requests: hand the events WAL
    // recovery read back to the retention store as sealed chunks aligned to
    // story_chunk_duration_secs, under recoveredStoryId, and release their
    // stories' tails as sealOrphanedEvents does. A story without names is
    // logged and not shipped. Returns the number of chunks handed over. The
    // records of the events placed are moved into their chunks, not copied:
    // afterwards `recovered` keeps its stories, identities and timestamps, but
    // those events' records are empty.
    std::size_t replayRecoveredEvents(RecoveredState&);

    // Grapher watermark report: everything below w for the story is durable;
    // forwards to the retention store's confirmPersisted.
    void applyWatermarkReport(StoryId const&, uint64_t w);

    // Grapher report for one story: its watermark and the receipts it has not
    // written yet (see ChunkReceipt.h); forwards to the retention store.
    void applyWatermarkReport(StoryId const&, StoryWatermarkReport const& report);

    void startDataCollection(int stream_count);

    void shutdownDataCollection();

    void dataCollectionTask();

private:
    KeeperDataStore(KeeperDataStore const&) = delete;

    KeeperDataStore& operator=(KeeperDataStore const&) = delete;

    // Creates the story's pipeline and engages it with the ingestion queue.
    // Caller holds dataStoreMutex. Returns nullptr if the story already has a
    // pipeline.
    KeeperStoryPipeline* addStoryPipeline(ChronicleName const&, StoryName const&, StoryId const&, uint64_t start_time);

    bool usesAdmissionWindow() const
    {
        return admissionWindow != nullptr && admissionWindow->mode() == IngestWindowMode::Reject;
    }
    uint64_t wallTimeNs() const;
    uint64_t retirementCutoff(uint64_t stop_time) const;

    std::atomic<std::size_t> nativeHandles_{0};
    std::atomic<DataStoreState> state;
    rpc::JoinRecord collectionJoin;
    std::mutex dataStoreStateMutex;
    IngestionQueue& theIngestionQueue;
    StoryChunkExtractionQueue& theExtractionQueue;
    KeeperChunkRetentionStore& theTailStore;
    AdmissionWindow* const admissionWindow; // The owner keeps the window alive through collection.
    AdmissionWindow::Clock const clock;
    std::atomic<uint64_t> registrationFrontier{0};
    std::atomic<uint64_t> frontierCeiling{std::numeric_limits<uint64_t>::max()};

    uint32_t story_chunk_size;
    uint32_t story_chunk_duration_secs;
    uint32_t acceptance_window_secs;
    uint32_t inactive_pipeline_delay_secs;
    uint32_t watermark_resend_timeout_secs;

    std::vector<thallium::managed<thallium::xstream>> dataStoreStreams;
    std::vector<thallium::managed<thallium::thread>> dataStoreThreads;

    std::mutex dataStoreMutex;
    // Pipeline map writes take dataStoreMutex then frontierMutex. Readers
    // need either lock. Frontier RPCs take only frontierMutex, then either
    // the pipeline's sequencingMutex or the queue's orphan and handle locks.
    // sealedFrontier holds frontierMutex while TimelineStart waits for that
    // story's sequencingMutex. On separate RPC streams, a fetch can queue
    // behind a fetch waiting for another story's merge. The sequencing lock
    // covers only that story's merge in the collection pass.
    // Pipeline handoff may take tailMutex after sequencingMutex. No caller
    // may take frontierMutex while holding a pipeline or retention lock.
    // Hold frontierMutex across detaching and finalizing one pipeline, so
    // the RPC cannot use sealBound before the remaining chunks are retained.
    std::mutex frontierMutex;
    // false once shutdownDataCollection starts: ensureStoryPipeline then adds
    // no pipeline (guarded by dataStoreMutex)
    bool acceptingPipelines = true;
    std::unordered_map<StoryId, KeeperStoryPipeline*> theMapOfStoryPipelines;
    struct WaitingForExit
    {
        KeeperStoryPipeline* pipeline;
        uint64_t exitTime;
        uint64_t sealThrough;
        bool durableLapseRecorded = false;
    };
    std::unordered_map<StoryId, WaitingForExit> pipelinesWaitingForExit;
    // Pipelines ensureStoryPipeline started and no start_story_recording has
    // taken over: retirement keeps one while events keep reaching it, since a
    // client may still hold the story (guarded by dataStoreMutex).
    std::unordered_set<StoryId> startedByDurableWrite;
    // Names of stories that have been retired, retained so that late/orphaned
    // events (which carry only a storyId) can still be sealed into a correctly
    // named recovery chunk. Grows with the number of distinct retired stories;
    // a bounded cache is a possible future refinement.
    std::unordered_map<StoryId, std::pair<ChronicleName, StoryName>> retiredStoryNames;
    // Guarded by frontierMutex. Created with a pipeline and kept after
    // retirement and destroy because the same names reuse the same story id.
    std::unordered_map<StoryId, uint64_t> sealedFrontierHighWater;
};

} // namespace chronolog
#endif
