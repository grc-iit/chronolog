#ifndef GRAPHER_DATA_STORE_H
#define GRAPHER_DATA_STORE_H

#include <GrapherStatsMsg.h>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <list>
#include <map>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <thallium.hpp>
#include <LifecycleRecord.h>

#include <HDF5FileChunkExtractor.h>
#include <StoryPipeline.h>
#include <StoryChunkExtractionQueue.h>

#include "ChunkIngestionQueue.h"


namespace chronolog
{

class ChronoGrapherExtractionChain;
class StoryWatermarkRegistry;
class WatermarkReportPublisher;


class GrapherDataStore
{

    enum DataStoreState
    {
        UNKNOWN = 0,
        RUNNING = 1,      //  active stories
        SHUTTING_DOWN = 2 // Shutting down services
    };


public:
    GrapherDataStore(ChunkIngestionQueue& ingestion_queue,
                     StoryChunkExtractionQueue& extraction_queue,
                     uint32_t max_chunk_size = 4096,
                     uint32_t story_chunk_duration_secs = 60,
                     uint32_t acceptance_window_secs = 180,
                     uint32_t inactive_pipeline_delay_secs = 300,
                     ChronoGrapherExtractionChain* extraction_chain = nullptr,
                     StoryWatermarkRegistry* watermark_registry = nullptr)
        : state(UNKNOWN)
        , theIngestionQueue(ingestion_queue)
        , theExtractionQueue(extraction_queue)
        , story_chunk_size(max_chunk_size)
        , story_chunk_duration_secs(story_chunk_duration_secs)
        , acceptance_window_secs(acceptance_window_secs)
        , inactive_pipeline_delay_secs(inactive_pipeline_delay_secs)
        , theExtractionChain(extraction_chain)
        , theWatermarkRegistry(watermark_registry)
        , destroyWorkerShouldExit(false)
    {}

    ~GrapherDataStore();
    std::size_t nativeHandleCount() const noexcept { return nativeHandles_.load(std::memory_order_acquire); }

    bool is_running() const { return (RUNNING == state); }

    bool is_shutting_down() const { return (SHUTTING_DOWN == state); }

    // is_adoption distinguishes an on-demand pipeline created by
    // adoptOrphanChunks (recovery) from a real visor-driven registration. An
    // adoption call is refused (returns an error, creates nothing) if the story
    // or its chronicle has been destroyed; a real registration instead clears
    // any such tombstone, since the story/chronicle is alive again.
    // out_was_active (when non-null) is set true iff a genuinely-active pipeline
    // already existed for the story (present in the map and NOT scheduled for
    // exit) -- i.e. the call reused a live acquisition rather than creating a
    // new pipeline or rescuing one from the waiting list. adoptOrphanChunks uses
    // this so it does not schedule a live acquisition's pipeline for retirement.
    int startStoryRecording(ChronicleName const&,
                            StoryName const&,
                            StoryId const&,
                            uint64_t start_time,
                            bool is_adoption = false,
                            bool* out_was_active = nullptr);

    int stopStoryRecording(StoryId const&);

    // Async destroy of a single story. Atomically unhooks the live pipeline,
    // drains in-flight chunks, finalizes the timeline, and enqueues a destroy
    // task for the dedicated worker thread which (a) stashes the remaining
    // chunks for the extraction chain to persist, (b) waits until extraction
    // has drained them, and (c) deletes the matching HDF5 files via the
    // injected ChronoGrapherExtractionChain reference. The RPC returns as
    // soon as the task is enqueued; ordering between persistence and deletion
    // is enforced inside the Grapher.
    int destroyStory(StoryId const&,
                     ChronicleName const& chronicle,
                     StoryName const& story,
                     std::string const& destroyRequest = {});

    // Async destroy of every story in a chronicle. Same ordering contract as
    // destroyStory: the worker waits for extraction to drain all enqueued
    // chunks before deleting any HDF5 files.
    int destroyChronicle(ChronicleName const& chronicle);

    // The stories whose destroy the worker has finished, for the visor: the
    // manifest DELETE records are synced and the files removed. A destroy
    // whose deletion failed is not listed. A chronicle destroy lists the
    // stories it had a pipeline for. upTo marks what the list covers, for
    // acknowledgeFinishedDestroys.
    struct FinishedDestroys
    {
        std::vector<FinishedDestroy> stories;
        uint64_t upTo = 0;
    };
    FinishedDestroys finishedDestroys() const;

    // Forgets the destroys a finishedDestroys() call returned with upTo, once
    // the visor took them. A story destroyed again and finished after that
    // call stays listed.
    void acknowledgeFinishedDestroys(uint64_t upTo);

    void collectIngestedEvents();

    void extractDecayedStoryChunks();

    void retireDecayedPipelines();

    // Recover chunks that arrived for a story with no registered pipeline
    // (retired past its inactive window, or a registration that never reached
    // this grapher) by creating a pipeline on-demand from each chunk's own
    // chronicle/story identity, so they are archived instead of orphaned.
    void adoptOrphanChunks();

    void startDataCollection(int stream_count);

    void shutdownDataCollection();

    void dataCollectionTask();

    // The publisher pushes dirty watermarks to contributing keepers; the
    // data-collection loop drives it (rate-limited inside the publisher).
    // Attached after the publisher exists (it needs the admin engine, which
    // is created after this store) and before startDataCollection.
    void attachWatermarkPublisher(WatermarkReportPublisher* publisher) { theWatermarkPublisher = publisher; }

private:
    GrapherDataStore(GrapherDataStore const&) = delete;

    GrapherDataStore& operator=(GrapherDataStore const&) = delete;

    // Work submitted to the destroy worker. Carries either a single story or
    // a whole chronicle's worth of pipelines that have already been unhooked
    // from the live maps and drained into remainingChunks.
    struct DestroyTask
    {
        enum class Kind
        {
            Story,
            Chronicle
        };

        Kind kind;
        std::string destroyRequest;
        ChronicleName chronicleName;
        StoryName storyName; // only meaningful for Kind::Story
        // which files the deletion covers, fixed when the destroy arrives: the
        // story can be created again before the worker gets to it
        HDF5FileChunkExtractor::DestroyScope scope;
        std::vector<StoryPipeline*> pipelines;
        std::vector<StoryChunk*> remainingChunks;
        // the stories reported to the visor once the destroy has finished
        std::vector<StoryId> storyIds;
    };

    void destroyWorkerTask();
    void enqueueDestroyTask(DestroyTask&& task);
    // true once the extraction queue is idle, false when the worker is told
    // to exit first
    bool drainExtractionQueueOrTimeout();
    void destroyFinished(std::vector<StoryId> const& story_ids, std::string const& request);

    std::atomic<std::size_t> nativeHandles_{0};
    std::atomic<DataStoreState> state;
    rpc::JoinRecord collectionJoin;
    std::mutex dataStoreStateMutex;
    ChunkIngestionQueue& theIngestionQueue;
    StoryChunkExtractionQueue& theExtractionQueue;

    uint32_t story_chunk_size;
    uint32_t story_chunk_duration_secs;
    uint32_t acceptance_window_secs;
    uint32_t inactive_pipeline_delay_secs;
    ChronoGrapherExtractionChain* theExtractionChain;
    StoryWatermarkRegistry* theWatermarkRegistry;
    WatermarkReportPublisher* theWatermarkPublisher = nullptr;

    std::vector<thallium::managed<thallium::xstream>> dataStoreStreams;
    std::vector<thallium::managed<thallium::thread>> dataStoreThreads;

    std::mutex dataStoreMutex;
    std::unordered_map<StoryId, StoryPipeline*> theMapOfStoryPipelines;
    std::unordered_map<StoryId, std::pair<StoryPipeline*, uint64_t>> pipelinesWaitingForExit;
    // Story-ids / chronicles that have been destroyed. adoptOrphanChunks consults
    // these under dataStoreMutex and discards (rather than resurrects) orphan
    // chunks for a destroyed entity, so recovery never re-creates HDF5 files after
    // DestroyStory/DestroyChronicle has deleted them. Cleared when a story/chronicle
    // is legitimately (re)registered by the visor. Grows with the number of distinct
    // destroyed entities; a bounded cache is a possible future refinement.
    std::unordered_set<StoryId> destroyedStories;
    std::unordered_set<ChronicleName> destroyedChronicles;

    // Destroy worker: a dedicated std::thread (not an Argobots xstream) so
    // it can block on the extraction-queue drain without starving the data
    // collection ULTs. Tasks are enqueued by destroyStory / destroyChronicle
    // under destroyMutex; the worker pops them one at a time.
    std::thread destroyWorkerThread;
    std::mutex destroyMutex;
    std::condition_variable destroyCv;
    std::deque<DestroyTask> destroyQueue;
    std::atomic<bool> destroyWorkerShouldExit;

    // Finished destroys not yet taken by the visor, each with the sequence
    // number of its latest finish (see acknowledgeFinishedDestroys).
    mutable std::mutex finishedDestroysMutex;
    std::map<FinishedDestroy, uint64_t> finishedDestroyList;
    uint64_t finishedDestroySequence = 0;
};

} // namespace chronolog
#endif
