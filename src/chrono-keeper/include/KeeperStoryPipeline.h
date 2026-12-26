#ifndef KEEPER_STORY_PIPELINE_H
#define KEEPER_STORY_PIPELINE_H

#include <atomic>
#include <chrono>
#include <deque>
#include <list>
#include <map>
#include <mutex>
#include <iostream>
#include <string>
#include <cstdint>

#include <chronolog_types.h>
#include <StoryChunk.h>

#include "AdmissionWindow.h"
#include "ActiveTailSource.h"
#include "StoryChunkExtractionQueue.h"
#include "KeeperChunkRetentionStore.h"

namespace chronolog
{


class StoryIngestionHandle;
class KeeperIngestCounters;

// Implements ActiveTailSource so the KeeperChunkRetentionStore can serve the most-recent
// events straight from this pipeline's active (unsealed) timeline when
// live_tail_read is enabled.
class KeeperStoryPipeline: public ActiveTailSource
{

public:
    KeeperStoryPipeline(StoryChunkExtractionQueue&,
                        KeeperChunkRetentionStore&,
                        std::string const& chronicle_name,
                        std::string const& story_name,
                        StoryId const& story_id,
                        uint64_t start_time,
                        uint32_t chunk_granularity = 15, // seconds
                        uint32_t acceptance_window = 30, // seconds
                        IngestWindowMode ingest_mode = IngestWindowMode::Off,
                        AdmissionWindow::Clock arrival_clock = {},
                        KeeperIngestCounters* ingest_counters = nullptr);

    KeeperStoryPipeline(KeeperStoryPipeline const&) = delete;

    KeeperStoryPipeline& operator=(KeeperStoryPipeline const&) = delete;

    ~KeeperStoryPipeline();


    StoryIngestionHandle* getActiveIngestionHandle();

    void collectIngestedEvents();

    void mergeEvents(std::deque<LogEvent>&);

    void extractDecayedStoryChunks(uint64_t);

    void sealStoryChunksThrough(uint64_t bound);

    StoryId const& getStoryId() const { return storyId; }

    ChronicleName const& getChronicleName() const { return chronicleName; }

    StoryName const& getStoryName() const { return storyName; }

    uint64_t getAcceptanceWindow() const { return acceptanceWindow; }

    // Time of the last merge in Unix nanoseconds, or 0 before the first merge.
    uint64_t lastEventArrival() const { return lastArrival.load(); }

    uint64_t TimelineStart() const;

    uint64_t TimelineEnd() const
    {
        return (*storyTimelineMap.rbegin()).second->getEndTime();
    } // The timeline holds chunks until finalization.

    // ActiveTailSource: read the active (unsealed) timeline.
    // These walk storyTimelineMap under sequencingMutex, so they are
    // safe against the background ingestion-merge and decay operations.
    std::vector<EventSequence> activeTailSequences(std::size_t n) override;

    bool findActiveEvent(EventSequence const& seq, LogEvent& out) override;

    std::vector<LogEvent>
    activeRange(uint64_t start, uint64_t end, std::size_t max, EventPredicate const& predicate) override;

    bool activeRangeSlice(uint64_t start,
                          uint64_t end,
                          std::size_t max,
                          ActiveRangeScan& scan,
                          EventPredicate const& predicate) override;

private:
    friend class KeeperDataStore;
    friend struct KeeperStoryPipelineTestAccess;

    bool scanActiveRangeSlice(uint64_t start,
                              uint64_t end,
                              std::size_t max,
                              ActiveRangeScan& scan,
                              EventPredicate const& predicate,
                              std::chrono::milliseconds slice_time);

    template <bool filtered, std::size_t slice_events>
    bool scanActiveRange(uint64_t start,
                         uint64_t end,
                         std::size_t max,
                         ActiveRangeScan& scan,
                         EventPredicate const& predicate,
                         std::chrono::milliseconds slice_time = kFilteredRangeSliceTime);

    // Caller holds sequencingMutex, or is constructing the pipeline.
    uint64_t timelineStartLocked() const { return storyTimelineMap.begin()->first; }
    // Caller holds sequencingMutex. Erases the head chunk, keeps at least two
    // chunks in the timeline, and hands the chunk to the retention store
    // before the caller releases the lock: TimelineStart() takes the lock, so
    // a sealed frontier read from the next chunk's start never claims a chunk
    // that a fetch of the retention store cannot see yet.
    void sealHeadChunkLocked();
    void discardEvent(LogEvent const& event, bool late_merge = false);

    StoryChunkExtractionQueue& theExtractionQueue;
    KeeperChunkRetentionStore& theTailStore;
    StoryId storyId;
    ChronicleName chronicleName;
    StoryName storyName;
    //uint64_t timelineEnd;
    uint64_t chunkGranularity;
    uint64_t acceptanceWindow;
    uint64_t revisionTime; //time of the most recent merge
    IngestWindowMode const ingestMode;
    AdmissionWindow::Clock const arrivalClock;
    std::atomic<uint64_t> lastArrival{0};
    KeeperIngestCounters* const ingestCounters;

    // mutex used to protect the IngestionQueue from concurrent access
    // by RecordingService threads
    std::mutex ingestionMutex;
    // two ingestion queues so that they can take turns playing
    // active/passive ingestion duty
    //
    std::deque<LogEvent> eventQueue1;
    std::deque<LogEvent> eventQueue2;

    StoryIngestionHandle* activeIngestionHandle;

    // mutex used to protect Story sequencing operations
    // from concurrent access by the DataStore Sequencing threads
    mutable std::mutex sequencingMutex;

    // map of storyChunks ordered by StoryChunck.startTime
    std::map<chrono_time, StoryChunk*> storyTimelineMap;

    std::map<uint64_t, StoryChunk*>::iterator prependStoryChunk();

    std::map<uint64_t, StoryChunk*>::iterator appendStoryChunk();

    // Called after the data store detaches the pipeline from ingestion and
    // frontier sampling. Also used by the destructor for standalone pipelines.
    void finalize() noexcept;
};

} // namespace chronolog
#endif
