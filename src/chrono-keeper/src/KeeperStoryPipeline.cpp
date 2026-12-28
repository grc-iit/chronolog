#include <algorithm>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <cstdint>
#include <chrono>
#include <ctime>
#include <memory>
#include <tuple>

#include <StoryChunk.h>
#include <KeeperStoryPipeline.h>
#include <KeeperIngestCounters.h>
#include <StoryIngestionHandle.h>
#include <StoryChunkExtractionQueue.h>
#include <chrono_monitor.h>

//#define TRACE_CHUNKING
#define TRACE_CHUNK_EXTRACTION

namespace chl = chronolog;

////////////////////////

chronolog::KeeperStoryPipeline::KeeperStoryPipeline(StoryChunkExtractionQueue& extractionQueue,
                                                    KeeperChunkRetentionStore& tail_store,
                                                    std::string const& chronicle_name,
                                                    std::string const& story_name,
                                                    chronolog::StoryId const& story_id,
                                                    uint64_t story_start_time,
                                                    uint32_t chunk_granularity,
                                                    uint32_t acceptance_window,
                                                    IngestWindowMode ingest_mode,
                                                    AdmissionWindow::Clock arrival_clock,
                                                    KeeperIngestCounters* ingest_counters)
    : theExtractionQueue(extractionQueue)
    , theTailStore(tail_store)
    , storyId(story_id)
    , chronicleName(chronicle_name)
    , storyName(story_name)
    , chunkGranularity(chunk_granularity)
    , acceptanceWindow(acceptance_window)
    , ingestMode(ingest_mode)
    , arrivalClock(std::move(arrival_clock))
    , ingestCounters(ingest_counters)
    , activeIngestionHandle(nullptr)
{
    activeIngestionHandle = new chl::StoryIngestionHandle(ingestionMutex, &eventQueue1, &eventQueue2);

    //pre-initialize the pipeline map with the StoryChunks of chunkGranulary
    // with the total timelength of at least 2 chunks (merging logic assumes at least 2 chunks in the active pipeline)

    chunkGranularity *= 1000000000; // seconds =>nanoseconds
    acceptanceWindow *= 1000000000; // seconds =>nanoseconds

    //adjust the timeline start to the closest prior boundary of chunkGranularity
    story_start_time -= (story_start_time % chunkGranularity);

    for(int i = 0; i < 3; ++i)
    {
        StoryChunk* new_chunk = new chronolog::StoryChunk(chronicleName,
                                                          storyName,
                                                          storyId,
                                                          (story_start_time + chunkGranularity * i),
                                                          (story_start_time + chunkGranularity * (i + 1)));
        storyTimelineMap.insert(std::pair<uint64_t, chronolog::StoryChunk*>(new_chunk->getStartTime(), new_chunk));
    }

    auto timeline_start_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{}
                                // epoch_time_point{};
                                + std::chrono::nanoseconds(timelineStartLocked());
    std::time_t time_t_story_start = std::chrono::high_resolution_clock::to_time_t(timeline_start_point);
    auto timeline_end_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{} +
                              std::chrono::nanoseconds(TimelineEnd());
    std::time_t time_t_story_end = std::chrono::high_resolution_clock::to_time_t(timeline_end_point);
    LOG_INFO("[KeeperStoryPipeline] Initialized KeeperStoryPipeline StoryID={}, {}-{} timeline {}-{} Start {} End {} "
             "ChunkGranularity={} seconds, AcceptanceWindow={} seconds",
             storyId,
             chronicleName,
             storyName,
             timelineStartLocked(),
             TimelineEnd(),
             std::ctime(&time_t_story_start),
             std::ctime(&time_t_story_end),
             chunkGranularity / 1000000000,
             acceptanceWindow / 1000000000);

    // Expose this pipeline's active timeline to the tail store so live_tail_read
    // queries can serve the unsealed window. No-op on the read path when the knob
    // is disabled.
    theTailStore.registerActiveSource(storyId, this);
}
///////////////////////

chl::StoryIngestionHandle* chl::KeeperStoryPipeline::getActiveIngestionHandle() { return activeIngestionHandle; }

///////////////////////
chronolog::KeeperStoryPipeline::~KeeperStoryPipeline()
{
    LOG_DEBUG("[KeeperStoryPipeline] Destructor called for StoryID={}", storyId);
    finalize();
}
///////////////////////

void chronolog::KeeperStoryPipeline::finalize() noexcept
{
    if(activeIngestionHandle == nullptr)
    {
        return;
    }

    // The data store has detached the handle from IngestionQueue.
    mergeEvents(activeIngestionHandle->getPassiveDeque());
    mergeEvents(activeIngestionHandle->getActiveDeque());
    delete activeIngestionHandle;
    activeIngestionHandle = nullptr;
    LOG_INFO("[KeeperStoryPipeline] Finalized ingestion handle for storyId: {}", storyId);

    //extract any remianing non-empty StoryChunks regardless of decay_time
    // an active pipeline is guaranteed to have at least 2 chunks at any moment...
    {
        std::lock_guard<std::mutex> lock(sequencingMutex);
        while(!storyTimelineMap.empty())
        {
            StoryChunk* extractedChunk = nullptr;

            extractedChunk = (*storyTimelineMap.begin()).second;
            storyTimelineMap.erase(storyTimelineMap.begin());

#ifdef TRACE_CHUNK_EXTRACTION
            LOG_TRACE("[KeeperStoryPipeline] Finalized chunk for StoryID={}. Is empty: {}",
                      storyId,
                      (extractedChunk->empty() ? "Yes" : "No"));
#endif
            if(extractedChunk->empty())
            { // no need to carry an empty chunk any further...
                delete extractedChunk;
            }
            else
            {
                // through the retention store (which stashes to the extraction
                // queue itself) so finalized chunks get the same durability
                // gating as regular sealed ones
                theTailStore.ingestSealedChunk(storyId, extractedChunk);
            }
        }
    }

    // Keep the source registered until retention holds the final chunks.
    // Release sequencingMutex before unregistering: readers hold
    // activeSourcesMutex while they take sequencingMutex. Unregister waits
    // for those readers before the pipeline can be destroyed.
    theTailStore.unregisterActiveSource(storyId, this);
}

/////////////////////

std::map<uint64_t, chronolog::StoryChunk*>::iterator chronolog::KeeperStoryPipeline::prependStoryChunk()
{
    // prepend a storyChunk at the begining of  storyTimeline and return the iterator to the new node
#ifdef TRACE_CHUNKING
    std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds> epoch_time_point{};
    auto chunk_start_point = epoch_time_point + std::chrono::nanoseconds(timelineStartLocked() - chunkGranularity);
    std::time_t time_t_chunk_start = std::chrono::high_resolution_clock::to_time_t(chunk_start_point);
    auto chunk_end_point = epoch_time_point + std::chrono::nanoseconds(timelineStartLocked());
    std::time_t time_t_chunk_end = std::chrono::high_resolution_clock::to_time_t(chunk_end_point);
    LOG_TRACE("[KeeperStoryPipeline] Prepending new chunk for StoryID={} timeline {}-{} prepend_chunk {}-{}",
              storyId,
              timelineStartLocked(),
              TimelineEnd(),
              std::ctime(&time_t_chunk_start),
              std::ctime(&time_t_chunk_end));
#endif
    auto result = storyTimelineMap.insert(std::pair<uint64_t, chronolog::StoryChunk*>(
            timelineStartLocked() - chunkGranularity,
            new chronolog::StoryChunk(chronicleName,
                                      storyName,
                                      storyId,
                                      timelineStartLocked() - chunkGranularity,
                                      timelineStartLocked())));
    if(!result.second)
    {
        return storyTimelineMap.end();
    }
    else
    {
        return result.first;
    }
}
/////////////////////////////

std::map<uint64_t, chronolog::StoryChunk*>::iterator chronolog::KeeperStoryPipeline::appendStoryChunk()
{
    // append the next storyChunk at the end of storyTimeline and return the iterator to the new node
#ifdef TRACE_CHUNKING
    std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds> epoch_time_point{};
    auto chunk_start_point = epoch_time_point + std::chrono::nanoseconds(TimelineEnd());
    std::time_t time_t_chunk_start = std::chrono::high_resolution_clock::to_time_t(chunk_start_point);
    auto chunk_end_point = epoch_time_point + std::chrono::nanoseconds(TimelineEnd() + chunkGranularity);
    std::time_t time_t_chunk_end = std::chrono::high_resolution_clock::to_time_t(chunk_end_point);
    LOG_TRACE("[KeeperStoryPipeline] Appending new chunk for StoryID={} timeline {}-{} new_chunk {}-{}",
              storyId,
              timelineStartLocked(),
              TimelineEnd(),
              time_t_chunk_start,
              time_t_chunk_end);
#endif
    auto result = storyTimelineMap.insert(
            std::pair<uint64_t, chronolog::StoryChunk*>(TimelineEnd(),
                                                        new chronolog::StoryChunk(chronicleName,
                                                                                  storyName,
                                                                                  storyId,
                                                                                  TimelineEnd(),
                                                                                  TimelineEnd() + chunkGranularity)));
    if(!result.second)
    {
        return storyTimelineMap.end();
    }
    else
    {
        return result.first;
    }
}
//////////////////////

void chronolog::KeeperStoryPipeline::collectIngestedEvents()
{
    activeIngestionHandle->swapActiveDeque();
    if(!activeIngestionHandle->getPassiveDeque().empty())
    {
        mergeEvents(activeIngestionHandle->getPassiveDeque());
        activeIngestionHandle->finishPassiveMerge();
    }
    LOG_TRACE("[KeeperStoryPipeline] Collected ingested events for StoryID={}", storyId);
}

//////////////////////
// ActiveTailSource: read the active (unsealed) timeline.
// These reads hold sequencingMutex, mutually exclusive with the background
// merge/decay/finalize operations that mutate storyTimelineMap and the chunks.
//
// Note: these do NOT drain the ingestion deque (collectIngestedEvents swaps and
// pops it without a lock, so it is unsafe to trigger from a read thread). Events
// still in the ≤1s ingestion backlog therefore become visible only after the
// next background collection tick merges them into the open chunk.

std::vector<chronolog::EventSequence> chronolog::KeeperStoryPipeline::activeTailSequences(std::size_t n)
{
    std::vector<EventSequence> collected; // newest-first, capped at n
    if(n == 0)
    {
        return collected;
    }
    std::lock_guard<std::mutex> lock(sequencingMutex);
    // Walk chunks newest -> oldest, and within each chunk events newest -> oldest,
    // until we have n sequences.
    for(auto chunk_it = storyTimelineMap.rbegin(); chunk_it != storyTimelineMap.rend() && collected.size() < n;
        ++chunk_it)
    {
        StoryChunk* chunk = chunk_it->second;
        if(chunk == nullptr || chunk->empty())
        {
            continue;
        }
        auto ev_begin = chunk->begin();
        auto ev_it = chunk->end();
        while(ev_it != ev_begin && collected.size() < n)
        {
            --ev_it;
            collected.push_back(ev_it->first);
        }
    }
    std::reverse(collected.begin(), collected.end()); // -> ascending
    return collected;
}

bool chronolog::KeeperStoryPipeline::findActiveEvent(chronolog::EventSequence const& seq, chronolog::LogEvent& out)
{
    uint64_t event_time = std::get<0>(seq); // EventSequence = (chrono_time, clientId, index)
    std::lock_guard<std::mutex> lock(sequencingMutex);
    // storyTimelineMap is keyed by chunk startTime; the chunk covering event_time
    // is the last one whose start <= event_time, i.e. the predecessor of the first
    // chunk with start > event_time.
    auto chunk_it = storyTimelineMap.upper_bound(event_time);
    if(chunk_it == storyTimelineMap.begin())
    {
        return false;
    }
    --chunk_it;
    StoryChunk* chunk = chunk_it->second;
    if(chunk == nullptr)
    {
        return false;
    }
    LogEvent const* event = chunk->findEvent(seq);
    if(event == nullptr)
    {
        return false;
    }
    out = *event; // copy payload out under lock
    return true;
}

uint64_t chronolog::KeeperStoryPipeline::TimelineStart() const
{
    std::lock_guard lock(sequencingMutex);
    return timelineStartLocked();
}

std::vector<chronolog::LogEvent> chronolog::KeeperStoryPipeline::activeRange(uint64_t start,
                                                                             uint64_t end,
                                                                             std::size_t max,
                                                                             EventPredicate const& predicate)
{
    ActiveRangeScan scan;
    if(predicate.empty())
    {
        scanActiveRange<false, 0>(start, end, max, scan, predicate);
    }
    else
    {
        scanActiveRange<true, 0>(start, end, max, scan, predicate);
    }
    return std::move(scan.events);
}

bool chronolog::KeeperStoryPipeline::activeRangeSlice(uint64_t start,
                                                      uint64_t end,
                                                      std::size_t max,
                                                      ActiveRangeScan& scan,
                                                      EventPredicate const& predicate)
{
    return scanActiveRangeSlice(start, end, max, scan, predicate, kFilteredRangeSliceTime);
}

bool chronolog::KeeperStoryPipeline::scanActiveRangeSlice(uint64_t start,
                                                          uint64_t end,
                                                          std::size_t max,
                                                          ActiveRangeScan& scan,
                                                          EventPredicate const& predicate,
                                                          std::chrono::milliseconds slice_time)
{
    return scanActiveRange<true, kFilteredRangeSliceEvents>(start, end, max, scan, predicate, slice_time);
}

template <bool filtered, std::size_t slice_events>
bool chronolog::KeeperStoryPipeline::scanActiveRange(uint64_t start,
                                                     uint64_t end,
                                                     std::size_t max,
                                                     ActiveRangeScan& scan,
                                                     EventPredicate const& predicate,
                                                     std::chrono::milliseconds slice_time)
{
    if(start >= end || scan.events.size() >= max)
    {
        return true;
    }
    std::lock_guard<std::mutex> lock(sequencingMutex);
    if constexpr(slice_events > 0)
    {
        if(scan.budget.expired())
        {
            scan.expired_before_slice = true;
            return true;
        }
    }
    uint64_t seek_time = start;
    if constexpr(slice_events > 0)
    {
        if(scan.after)
        {
            seek_time = std::get<0>(*scan.after);
        }
    }
    auto chunk = storyTimelineMap.upper_bound(seek_time);
    if(chunk != storyTimelineMap.begin())
    {
        --chunk;
    }
    [[maybe_unused]] FilteredRangeSliceClock slice_clock;
    if constexpr(slice_events > 0)
    {
        slice_clock.deadline = std::chrono::steady_clock::now() + slice_time;
    }
    [[maybe_unused]] std::size_t visited = 0;
    [[maybe_unused]] EventSequence const* last = nullptr;
    for(; chunk != storyTimelineMap.end() && chunk->first < end && scan.events.size() < max; ++chunk)
    {
        if(chunk->second == nullptr)
        {
            continue;
        }
        auto const& entries = *chunk->second;
        auto event = slice_events > 0 && scan.after && chunk->first <= seek_time ? entries.upper_bound(*scan.after)
                                                                                 : entries.lower_bound(seek_time);
        for(; event != entries.end() && event->second.time() < end && scan.events.size() < max; ++event)
        {
            if constexpr(slice_events > 0)
            {
                if(visited == slice_events || slice_clock.expired(visited))
                {
                    scan.after = *last;
                    return false;
                }
                ++visited;
                last = &event->first;
            }
            if constexpr(filtered)
            {
                if(!predicate.matches(event->first, event->second.fieldsBlock))
                {
                    continue;
                }
            }
            scan.events.push_back(event->second);
        }
    }
    return true;
}

void chronolog::KeeperStoryPipeline::extractDecayedStoryChunks(uint64_t current_time)
{
#ifdef TRACE_CHUNK_EXTRACTION
    {
        std::lock_guard lock(sequencingMutex);
        auto current_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{} +
                             std::chrono::nanoseconds(current_time);
        std::time_t time_t_current_time = std::chrono::high_resolution_clock::to_time_t(current_point);
        uint64_t head_chunk_end_time = storyTimelineMap.begin()->second->getEndTime();
        auto decay_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{} +
                           std::chrono::nanoseconds(head_chunk_end_time + acceptanceWindow);
        std::time_t time_t_decay = std::chrono::high_resolution_clock::to_time_t(decay_point);
        LOG_TRACE(
                "[KeeperStoryPipeline] StoryID: {} - Current time: {} - Timeline size: {} - Head chunk decay time: {}",
                storyId,
                std::ctime(&time_t_current_time),
                storyTimelineMap.size(),
                std::ctime(&time_t_decay));
    }
#endif

    for(;;)
    {
        std::lock_guard lock(sequencingMutex);
        auto const* head = storyTimelineMap.begin()->second;
        if(current_time < acceptanceWindow + head->getEndTime())
            break;

#ifdef TRACE_CHUNK_EXTRACTION
        LOG_TRACE("[KeeperStoryPipeline] StoryID: {} - Extracted chunk with start time {} is empty: {}",
                  storyId,
                  head->getStartTime(),
                  head->empty() ? "Yes" : "No");
#endif
        sealHeadChunkLocked();
    }
#ifdef TRACE_CHUNK_EXTRACTION
    LOG_TRACE("[KeeperStoryPipeline] Extracting decayed chunks for StoryID={}. Queue size: {}",
              storyId,
              theExtractionQueue.size());
#endif
}

void chronolog::KeeperStoryPipeline::sealStoryChunksThrough(uint64_t bound)
{
    for(;;)
    {
        std::lock_guard lock(sequencingMutex);
        if(storyTimelineMap.begin()->second->getEndTime() > bound)
            return;
        sealHeadChunkLocked();
    }
}

void chronolog::KeeperStoryPipeline::sealHeadChunkLocked()
{
    auto head = storyTimelineMap.begin();
    auto* chunk = head->second;
    storyTimelineMap.erase(head);
    if(storyTimelineMap.size() < 2)
        appendStoryChunk();
    theTailStore.ingestSealedChunk(storyId, chunk);
}

////////////////////

void chronolog::KeeperStoryPipeline::discardEvent(LogEvent const& event, bool late_merge)
{
    if(ingestCounters)
    {
        if(late_merge)
            ingestCounters->recordLateMergeDiscard(storyId);
        else
            ingestCounters->recordDiscard(storyId);
    }
    theTailStore.eventDiscarded(storyId, {event.time(), event.getClientId(), event.index()});
}

void chronolog::KeeperStoryPipeline::mergeEvents(chronolog::EventDeque& event_deque)
{
    if(event_deque.empty())
    {
        return;
    }

    std::lock_guard<std::mutex> lock(sequencingMutex);
    lastArrival.store(arrivalClock ? arrivalClock() : keeperWallTimeNs());
    chl::LogEvent event;
    // the last chunk is most likely the one that would get the events, so we'd start with the last
    // chunk and do the lookup only if it's not the one
    // NOTE: we should never have less than 2 chunks in the active storyTimelineMap !!!
    std::map<uint64_t, chronolog::StoryChunk*>::iterator chunk_to_merge_iter = --storyTimelineMap.end();
    while(!event_deque.empty())
    {
        event = event_deque.front();
        LOG_DEBUG("[KeeperStoryPipeline] StoryID: {} [Start: {}, End: {}]: Merging event time: {}",
                  storyId,
                  timelineStartLocked(),
                  TimelineEnd(),
                  event.time());
        if(timelineStartLocked() <= event.time() && event.time() < TimelineEnd())
        {
            // we expect the events in the deque to be mostly monotonous
            // so we'd try the most recently used chunk first and only look for the new chunk
            // if the event does not belong to the recently used chunk
            if(!(*chunk_to_merge_iter).second->insertEvent(event))
            {
                // find the new chunk_to_merge the event into : we are lookingt for
                // the chunk preceeding the first chunk with the startTime > event.time()
                chunk_to_merge_iter = storyTimelineMap.lower_bound(event.time());
                // in a rare case when the event.time() is exactly on the chunk.StartTime boundary merge into it right away,
                //  otherwise merge into the preceeding chunk
                if(chunk_to_merge_iter == storyTimelineMap.end() ||
                   (*chunk_to_merge_iter).second->getStartTime() > event.time())
                {
                    chunk_to_merge_iter--;
                }

                if(!(*chunk_to_merge_iter).second->insertEvent(event))
                {
                    LOG_ERROR("[KeeperStoryPipeline] StoryID: {} - Discarded event with timestamp: {}",
                              storyId,
                              event.time());
                    discardEvent(event);
                }
            }
        }
        else if(event.time() >= TimelineEnd())
        { //extend timeline forward
            while(event.time() >= TimelineEnd())
            {
                chunk_to_merge_iter = appendStoryChunk();
                if(chunk_to_merge_iter == storyTimelineMap.end())
                {
                    break;
                }
            }
            if(chunk_to_merge_iter == storyTimelineMap.end() || !(*chunk_to_merge_iter).second->insertEvent(event))
            {
                LOG_ERROR("[KeeperStoryPipeline] StoryID: {} - Discarding event with timestamp: {}",
                          storyId,
                          event.time());
                discardEvent(event);
            }
        }
        else if(ingestMode == IngestWindowMode::Reject)
        {
            LOG_ERROR("[KeeperStoryPipeline] StoryID={} late_merge: discarding event {} before timeline start {}",
                      storyId,
                      event.time(),
                      timelineStartLocked());
            discardEvent(event, /*late_merge=*/true);
        }
        else
        {
            // a case of seriously delayed event that arrives at the ChronoKeeper after the StoryChunk it belongs to has already been extracted from the KeeperStoryPipeline
            // we need (1) to extend the pipeline into the past by prepending the story chunks and (2) to increase the acceptance window so that we don't have to keep prepending story chunks for the slow client - chrono_keeper connection case...
            LOG_DEBUG("[KeeperStoryPipeline] StoryId {} timeline {}-{} : delayed event {} - need to prepend chunks ",
                      storyId,
                      timelineStartLocked(),
                      TimelineEnd(),
                      event.time());

            //we also increase the acceptance window for the slow story environment so that we do not have to keep prepending StoryChunks
            // and deal with auxiliary files if recording of this particular Story turns to be slow...
            acceptanceWindow = (timelineStartLocked() - event.time()) + 3000; //current delay + 3 microseconds buffer

            LOG_INFO("[KeeperStoryPipeline] StoryId {} timeline {}-{} : increased acceptanceWindow to {} seconds",
                     storyId,
                     timelineStartLocked(),
                     TimelineEnd(),
                     acceptanceWindow / 1000000000);

            while(event.time() < timelineStartLocked())
            {
                chunk_to_merge_iter = chl::KeeperStoryPipeline::prependStoryChunk();
                if(chunk_to_merge_iter == storyTimelineMap.end())
                {
                    break;
                }
            }
            if(chunk_to_merge_iter == storyTimelineMap.end() || !(*chunk_to_merge_iter).second->insertEvent(event))
            {
                LOG_ERROR("[KeeperStoryPipeline] StoryID: {} - Discarding event with timestamp: {}",
                          storyId,
                          event.time());
                discardEvent(event);
            }
        }
        event_deque.pop_front();
    }
}

//////////////////////
