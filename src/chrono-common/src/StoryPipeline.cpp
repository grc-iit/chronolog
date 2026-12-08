#include <atomic>
#include <chrono>
#include <ctime>
#include <deque>
#include <map>
#include <mutex>
#include <utility>

#include <chrono_monitor.h>
#include <StoryChunk.h>
#include <StoryPipeline.h>
#include <StoryChunkIngestionHandle.h>
#include <StoryChunkExtractionQueue.h>
#include <ReceiptTracker.h>

//#define TRACE_CHUNKING
//#define TRACE_CHUNK_EXTRACTION
//#define TRACE_MERGING 1

namespace chl = chronolog;

////////////////////////

namespace
{
std::atomic<uint64_t> latestIncarnation{0};
}

uint64_t chronolog::StoryPipeline::currentIncarnation() { return latestIncarnation.load(); }

chronolog::StoryPipeline::StoryPipeline(chronolog::ChronicleName const& chronicle_name,
                                        chronolog::StoryName const& story_name,
                                        chronolog::StoryId const& story_id,
                                        uint64_t story_start_time,
                                        uint32_t chunk_granularity,
                                        uint32_t acceptance_window)
    : incarnation(++latestIncarnation)
    , storyId(story_id)
    , chronicleName(chronicle_name)
    , storyName(story_name)
    , chunkGranularity(chunk_granularity)
    , acceptanceWindow(acceptance_window)
    , activeIngestionHandle(nullptr)
{
    activeIngestionHandle = new chl::StoryChunkIngestionHandle(ingestionMutex, &chunkQueue1, &chunkQueue2);

    //pre-initialize the pipeline map with the StoryChunks of chunkGranulary
    // (merging logic assumes at least 2 chunks in the active pipeline)

    chunkGranularity *= 1000000000; // seconds =>nanoseconds
    acceptanceWindow *= 1000000000; // seconds =>nanoseconds

    //adjust the timeline start to the closest previous boundary of chunkGranularity
    story_start_time -= (story_start_time % chunkGranularity);

    for(int i = 0; i < 3; ++i)
    {
        StoryChunk* new_chunk = new chronolog::StoryChunk(chronicleName,
                                                          storyName,
                                                          storyId,
                                                          (story_start_time + chunkGranularity * i),
                                                          (story_start_time + chunkGranularity * (i + 1)));
        new_chunk->setIncarnation(incarnation);
        storyTimelineMap.insert(std::pair<uint64_t, chronolog::StoryChunk*>(new_chunk->getStartTime(), new_chunk));
    }

    auto timeline_start_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{}
                                // epoch_time_point{};
                                + std::chrono::nanoseconds(TimelineStart());
    std::time_t time_t_story_start = std::chrono::high_resolution_clock::to_time_t(timeline_start_point);
    auto timeline_end_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{} +
                              std::chrono::nanoseconds(TimelineEnd());
    std::time_t time_t_story_end = std::chrono::high_resolution_clock::to_time_t(timeline_end_point);
    LOG_INFO("[StoryPipeline] Initialized StoryPipleine StoryID={}, {}-{} timeline {}-{} Start {} End {} "
             "ChunkGranularity={} seconds, AcceptanceWindow={} seconds",
             storyId,
             chronicleName,
             storyName,
             TimelineStart(),
             TimelineEnd(),
             std::ctime(&time_t_story_start),
             std::ctime(&time_t_story_end),
             chunkGranularity / 1000000000,
             acceptanceWindow / 1000000000);
}
///////////////////////

chl::StoryChunkIngestionHandle* chl::StoryPipeline::getActiveIngestionHandle() { return activeIngestionHandle; }

///////////////////////
chronolog::StoryPipeline::~StoryPipeline()
{
    LOG_DEBUG("[StoryPipeline] Destructor called for StoryId {}", storyId);

    // finalize() frees the ingestion handle on the normal path, after the
    // owner removed it from the ingestion queue. A pipeline destroyed without
    // finalize() (only the unit tests do this) still owns the handle and the
    // chunks queued in it; every owner unhooks the handle before deleting a
    // pipeline, so nothing else refers to it here.
    if(activeIngestionHandle != nullptr)
    {
        for(auto* deque: {&activeIngestionHandle->getPassiveDeque(), &activeIngestionHandle->getActiveDeque()})
        {
            while(!deque->empty())
            {
                delete deque->front();
                deque->pop_front();
            }
        }
        delete activeIngestionHandle;
        activeIngestionHandle = nullptr;
    }

    //extract & destroy any remaining non-empty StoryChunks
    {
        std::lock_guard<std::mutex> lock(sequencingMutex);
        while(!storyTimelineMap.empty())
        {
            StoryChunk* extractedChunk = nullptr;

            extractedChunk = (*storyTimelineMap.begin()).second;
            storyTimelineMap.erase(storyTimelineMap.begin());

            LOG_TRACE("[StoryPipeline] destroying chunk for StoryId {} startTime {} eventCount {}",
                      storyId,
                      extractedChunk->getStartTime(),
                      extractedChunk->getEventCount());

            delete extractedChunk;
        }
    }
}
///////////////////////

// caller takes ownerhisp of the extracted StoryChunks
void chronolog::StoryPipeline::finalize(std::vector<chl::StoryChunk*>& extracted_chunks)
{
    if(activeIngestionHandle != nullptr)
    {
        while(!activeIngestionHandle->getPassiveDeque().empty())
        {
            StoryChunk* next_chunk = activeIngestionHandle->getPassiveDeque().front();
            activeIngestionHandle->getPassiveDeque().pop_front();
            mergeEvents(*next_chunk);
            delete next_chunk;
        }
        while(!activeIngestionHandle->getActiveDeque().empty())
        {
            StoryChunk* next_chunk = activeIngestionHandle->getActiveDeque().front();
            activeIngestionHandle->getActiveDeque().pop_front();
            mergeEvents(*next_chunk);
            delete next_chunk;
        }
        delete activeIngestionHandle;
        // Added explicitly to avoid segfault in case of double free during manual calls to finalize
        activeIngestionHandle = nullptr;
        LOG_INFO("[StoryPipeline] Finalized ingestion handle for storyId {}", storyId);
    }

    //extract any remianing non-empty StoryChunks regardless of decay_time
    // an active pipeline is guaranteed to have at least 2 chunks at any moment...
    {
        std::lock_guard<std::mutex> lock(sequencingMutex);
        while(!storyTimelineMap.empty())
        {
            StoryChunk* extractedChunk = nullptr;

            extractedChunk = (*storyTimelineMap.begin()).second;
            storyTimelineMap.erase(storyTimelineMap.begin());

            LOG_DEBUG("[StoryPipeline] Finalized chunk for StoryId {} startTime {} eventCount {}",
                      storyId,
                      extractedChunk->getStartTime(),
                      extractedChunk->getEventCount());

            // empty windows travel too — see extractDecayedStoryChunks
            extracted_chunks.push_back(extractedChunk);
        }
    }
}


/////////////////////

std::map<uint64_t, chronolog::StoryChunk*>::iterator chronolog::StoryPipeline::prependStoryChunk()
{
    // prepend a storyChunk at the begining of  storyTimeline and return the iterator to the new node
#ifdef TRACE_CHUNKING
    std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds> epoch_time_point{};
    auto chunk_start_point = epoch_time_point + std::chrono::nanoseconds(TimelineStart());
    std::time_t time_t_chunk_start = std::chrono::high_resolution_clock::to_time_t(chunk_start_point);
    auto chunk_end_point = epoch_time_point + std::chrono::nanoseconds(TimelineStart() - chunkGranularity);
    std::time_t time_t_chunk_end = std::chrono::high_resolution_clock::to_time_t(chunk_end_point);
    LOG_TRACE("[StoryPipeline] Prepending new chunk for StoryId {} timeline {}-{} ",
              storyId,
              TimelineStart(),
              TimelineEnd());
#endif
    StoryChunk* new_chunk = new chronolog::StoryChunk(chronicleName,
                                                      storyName,
                                                      storyId,
                                                      TimelineStart() - chunkGranularity,
                                                      TimelineStart());
    new_chunk->setIncarnation(incarnation);

    auto result =
            storyTimelineMap.insert(std::pair<uint64_t, chronolog::StoryChunk*>(new_chunk->getStartTime(), new_chunk));

    if(!result.second)
    {
        delete new_chunk;
        return storyTimelineMap.end();
    }
    else
    {
        return result.first;
    }
}
/////////////////////////////

std::map<uint64_t, chronolog::StoryChunk*>::iterator chronolog::StoryPipeline::appendStoryChunk()
{
    // append the next storyChunk at the end of storyTimeline and return the iterator to the new node
#ifdef TRACE_CHUNKING
    std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds> epoch_time_point{};
    auto chunk_start_point = epoch_time_point + std::chrono::nanoseconds(TimelineEnd());
    std::time_t time_t_chunk_start = std::chrono::high_resolution_clock::to_time_t(chunk_start_point);
    auto chunk_end_point = epoch_time_point + std::chrono::nanoseconds(TimelineEnd() + chunkGranularity);
    std::time_t time_t_chunk_end = std::chrono::high_resolution_clock::to_time_t(chunk_end_point);
    LOG_TRACE("[StoryPipeline] Appending new chunk for StoryId {}  timeline {}-{}",
              storyId,
              TimelineStart(),
              TimelineEnd());

#endif

    chl::StoryChunk* new_chunk = new chronolog::StoryChunk(chronicleName,
                                                           storyName,
                                                           storyId,
                                                           TimelineEnd(),
                                                           TimelineEnd() + chunkGranularity);
    new_chunk->setIncarnation(incarnation);
    auto result = storyTimelineMap.insert(std::pair<uint64_t, chronolog::StoryChunk*>(TimelineEnd(), new_chunk));

    if(!result.second)
    {
        delete new_chunk;
        return storyTimelineMap.end();
    }
    else
    {
        return result.first;
    }
}
//////////////////////

void chronolog::StoryPipeline::collectIngestedEvents()
{
    activeIngestionHandle->swapActiveDeque();
    StoryChunk* next_chunk = nullptr;
    while(!activeIngestionHandle->getPassiveDeque().empty())
    {
        next_chunk = activeIngestionHandle->getPassiveDeque().front();
        activeIngestionHandle->getPassiveDeque().pop_front();
        if(next_chunk != nullptr)
        {
            mergeEvents(*next_chunk);
            delete next_chunk;
        }
    }
}

// caller takes ownerhisp of the extracted StoryChunks
void chronolog::StoryPipeline::extractDecayedStoryChunks(uint64_t current_time,
                                                         std::vector<chl::StoryChunk*>& extracted_chunks)
{
#ifdef TRACE_CHUNK_EXTRACTION
    auto current_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{}
                         // epoch_time_point{};
                         + std::chrono::nanoseconds(current_time);
    std::time_t time_t_current_time = std::chrono::high_resolution_clock::to_time_t(current_point);
    uint64_t head_chunk_end_time = (*storyTimelineMap.begin()).second->getEndTime();
    auto decay_point = std::chrono::time_point<std::chrono::system_clock, std::chrono::nanoseconds>{}
                       // epoch_time_point{};
                       + std::chrono::nanoseconds(head_chunk_end_time + acceptanceWindow);
    std::time_t time_t_decay = std::chrono::high_resolution_clock::to_time_t(decay_point);
    LOG_TRACE("[StoryPipeline] StoryId: {} - Current time: {} - TimelineMap-size: {} - Head chunk decay time: {}",
              storyId,
              std::ctime(&time_t_current_time),
              storyTimelineMap.size(),
              std::ctime(&time_t_decay));
#endif

    while(current_time >= acceptanceWindow + (*storyTimelineMap.begin()).second->getEndTime())
    {
        StoryChunk* extractedChunk = nullptr;

        {
            // lock the TimelineMap & check that the decayed storychunk is still there
            // with the loop's own test: a stricter one here would leave a
            // chunk ending exactly current_time - acceptanceWindow in place
            // and the loop would never end
            std::lock_guard<std::mutex> lock(sequencingMutex);
            if(current_time >= acceptanceWindow + (*storyTimelineMap.begin()).second->getEndTime())
            {
                extractedChunk = (*storyTimelineMap.begin()).second;
                storyTimelineMap.erase(storyTimelineMap.begin());
                if(storyTimelineMap.size() < 2)
                //keep at least 2 chunks in the map of active pipeline as merging relies on it ...
                {
                    appendStoryChunk();
                }
            }
        }

        if(extractedChunk != nullptr)
        {
            LOG_TRACE("[StoryPipeline] StoryId: {} - Extracted chunk {}-{} eventCount {}",
                      storyId,
                      extractedChunk->getStartTime(),
                      extractedChunk->getEndTime(),
                      extractedChunk->getEventCount());

            // Empty windows travel too: an idle gap in a live story must still
            // count as persisted (vacuously — there is nothing to write) or
            // the persisted-watermark prefix would hold at the gap forever and
            // the keepers would never free the chunks above it. The HDF5
            // extractor advances the watermark for an empty chunk without
            // writing a file; other consumers just discard them.
            extracted_chunks.push_back(extractedChunk);
        }
    }

    LOG_TRACE("[StoryPipeline] Extracted {} decayed chunks for StoryId {}", extracted_chunks.size(), storyId);
}

//////////////////////
// Put the receipts other_chunk carries on holder when any of other_chunk's
// events falls in holder's range, and report each new hold. Called before the
// events move, so an event the holder already has still counts: a re-sent
// chunk's receipt has to wait for the same write as the first copy's.
void chronolog::StoryPipeline::holdReceipts(chronolog::StoryChunk& holder, chronolog::StoryChunk const& other_chunk)
{
    if(theReceiptTracker == nullptr || other_chunk.carriedReceipts().empty())
    {
        return;
    }
    auto first_in_range = other_chunk.lower_bound(holder.getStartTime());
    if(first_in_range == other_chunk.end() || first_in_range->second.time() >= holder.getEndTime())
    {
        return;
    }
    for(uint64_t receipt: other_chunk.carriedReceipts())
    {
        if(holder.carryReceipt(receipt))
        {
            theReceiptTracker->holdReceipt(storyId, receipt);
        }
    }
}

//////////////////////
// Merge the StoryChunk obtained from external source into the StoryPipeline
// Note that the granularity of the StoryChunk being merged may be
// different from that of the StoryPipeline
//
void chronolog::StoryPipeline::mergeEvents(chronolog::StoryChunk& other_chunk)
{
    // we make no assumptions about the startTime or the granularity of the other_chunk

    if(other_chunk.empty())
    {
        return;
    }

    std::lock_guard<std::mutex> lock(sequencingMutex);

    // set when some of other_chunk's events find no place and are dropped: the
    // receipts it carries must then never settle
    bool discarded = false;

    LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} eventCount {} 1stEventTime {}",
              storyId,
              TimelineStart(),
              TimelineEnd(),
              other_chunk.getStartTime(),
              other_chunk.getEndTime(),
              other_chunk.getEventCount(),
              other_chunk.firstEventTime());

    // locate the storyChunk in the existing StoryPipeline with the time Key not less than
    // other_chunk.startTime, and start merging
    // or extend the StoryPipeline in time so that the other chunk can be merged in

    std::map<uint64_t, chronolog::StoryChunk*>::iterator chunk_to_merge_iter;

    if(other_chunk.firstEventTime() < TimelineStart())
    {
        // it's unlikely but possible that we get some delayed events and need to prepend some chunks
        // extending the timeline back into the past
        LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} 1stEventTime {} - need to "
                  "prepend chunks ",
                  storyId,
                  TimelineStart(),
                  TimelineEnd(),
                  other_chunk.getStartTime(),
                  other_chunk.getEndTime(),
                  other_chunk.firstEventTime());

        //we also increase the acceptance window for the slow story environment so that we do not have to keep prepending StoryChunks
        // and deal with auxiliary files if recording of this particular Story turns to be slow...
        acceptanceWindow =
                (TimelineStart() - other_chunk.firstEventTime()) + 3000; //current delay + 3 microseconds buffer

        LOG_INFO("[StoryPipeline] StoryId {} timeline {}-{} : increasing acceptanceWindow to {} seconds",
                 storyId,
                 TimelineStart(),
                 TimelineEnd(),
                 acceptanceWindow / 1000000000);

        // firstEventTime() of an empty chunk is 0, so stop once salvaging or
        // discarding has drained the chunk or the loop never ends
        while(!other_chunk.empty() && other_chunk.firstEventTime() < TimelineStart())
        {
            chunk_to_merge_iter = chl::StoryPipeline::prependStoryChunk();
            if(chunk_to_merge_iter == storyTimelineMap.end())
            {
                uint64_t const salvage_end = TimelineStart();
                if(theExtractionQueue != nullptr)
                {
                    // The timeline cannot be extended into the past, but the
                    // events must not be lost: wrap them into a fresh chunk and
                    // stash it straight to the extraction queue so it persists
                    // as a rotated file. Watermark-exempt — it is one keeper's
                    // salvaged events, not a merged timeline window, so its
                    // interval must not advance W.
                    auto* salvage_chunk =
                            new StoryChunk(chronicleName, storyName, storyId, other_chunk.getStartTime(), salvage_end);
                    salvage_chunk->setWatermarkExempt(true);
                    salvage_chunk->setIncarnation(incarnation);
                    holdReceipts(*salvage_chunk, other_chunk);
                    salvage_chunk->mergeEvents(other_chunk);
                    if(!other_chunk.empty() && other_chunk.firstEventTime() < salvage_end)
                    {
                        // events the salvage chunk could not absorb (e.g. an
                        // empty record in a deserialized chunk) must still be
                        // dropped or the enclosing loop never progresses
                        LOG_ERROR("[StoryPipeline] StoryId {} timeline {}-{} : discarding events between timestamps "
                                  "{} and {} that could not be salvaged",
                                  storyId,
                                  TimelineStart(),
                                  TimelineEnd(),
                                  other_chunk.firstEventTime(),
                                  salvage_end);
                        discarded = true;
                        other_chunk.eraseEvents(other_chunk.firstEventTime(), salvage_end);
                    }
                    if(salvage_chunk->empty())
                    {
                        delete salvage_chunk;
                    }
                    else
                    {
                        LOG_WARNING("[StoryPipeline] StoryId {} timeline {}-{} : prepend failed; salvaging {} "
                                    "un-mergeable events between timestamps {} and {} straight to extraction",
                                    storyId,
                                    TimelineStart(),
                                    TimelineEnd(),
                                    salvage_chunk->getEventCount(),
                                    salvage_chunk->getStartTime(),
                                    salvage_end);
                        theExtractionQueue->stashStoryChunk(salvage_chunk);
                    }
                }
                else
                {
                    // no escape hatch attached: discard, as before
                    LOG_ERROR("[StoryPipeline] StoryId {} timeline {}-{} : Merging operation discards events between "
                              "timestamps: {} and {}",
                              storyId,
                              TimelineStart(),
                              TimelineEnd(),
                              other_chunk.getStartTime(),
                              salvage_end);
                    discarded = true;
                    other_chunk.eraseEvents(other_chunk.firstEventTime(), salvage_end);
                }
                chunk_to_merge_iter = storyTimelineMap.begin();
            }
        }
    }
    else if((other_chunk.firstEventTime() >= TimelineStart()) && (other_chunk.firstEventTime() < TimelineEnd()))
    {
        // we are looking for the lower_bound StoryChunk that is the chunk with the StartTime equal or greater than other_chunk-getStartTime()

        chunk_to_merge_iter = storyTimelineMap.lower_bound(other_chunk.firstEventTime());

        if(chunk_to_merge_iter == storyTimelineMap.end())
        {
            // the last chunk is the one to merge into because we know that other_chunk.firstEventTime() is within TimelineStart/End boundaries
            chunk_to_merge_iter--;
            LOG_DEBUG(
                    "[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} into the last chunk {}-{}",
                    storyId,
                    TimelineStart(),
                    TimelineEnd(),
                    other_chunk.getStartTime(),
                    other_chunk.getEndTime(),
                    (*chunk_to_merge_iter).second->getStartTime(),
                    (*chunk_to_merge_iter).second->getEndTime());
        }
        else if(other_chunk.firstEventTime() == (*chunk_to_merge_iter).second->getStartTime())
        {
            // we start merging with chunk_to_merge_iter

            LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} starts with chunk {} - "
                      "exact lower_bound",
                      storyId,
                      TimelineStart(),
                      TimelineEnd(),
                      other_chunk.getStartTime(),
                      other_chunk.getEndTime(),
                      (*chunk_to_merge_iter).second->getStartTime());
        }
        else if(other_chunk.firstEventTime() < (*chunk_to_merge_iter).second->getStartTime())
        {
            // we are looking for the chunk preceeding the lower bound chunk

            if(chunk_to_merge_iter != storyTimelineMap.begin())
            {
                chunk_to_merge_iter--;
                LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} starts with chunk "
                          "{} preceeeds lower_bound",
                          storyId,
                          TimelineStart(),
                          TimelineEnd(),
                          other_chunk.getStartTime(),
                          other_chunk.getEndTime(),
                          (*chunk_to_merge_iter).second->getStartTime());
            }
            else
            {
                LOG_ERROR("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} - attempt to "
                          "decrement map.begin",
                          storyId,
                          TimelineStart(),
                          TimelineEnd(),
                          other_chunk.getStartTime(),
                          other_chunk.getEndTime());
            }
        }
    }
    else //case other_chunk.getFirstEventTime() > TimelineEnd()
    {
        chunk_to_merge_iter = storyTimelineMap.end();
    }


    // if we found a valid StoryChunk in the pipeline to merge into start merging...
    // iterate through the storyTimelineMap draining the other_chunk events
    while(chunk_to_merge_iter != storyTimelineMap.end() && !other_chunk.empty() &&
          (other_chunk.firstEventTime() < TimelineEnd()))
    {
        LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} into chunk {}-{}",
                  storyId,
                  TimelineStart(),
                  TimelineEnd(),
                  other_chunk.getStartTime(),
                  other_chunk.getEndTime(),
                  (*chunk_to_merge_iter).second->getStartTime(),
                  (*chunk_to_merge_iter).second->getEndTime());
        holdReceipts(*(*chunk_to_merge_iter).second, other_chunk);
        (*chunk_to_merge_iter).second->mergeEvents(other_chunk);
        chunk_to_merge_iter++;
    }

    // if there are still records in the other_chunk with the timestamps beyond the current timeline End
    // we extend the timeline forward by appending new chunks

    while(!other_chunk.empty() && (other_chunk.getEndTime() >= TimelineEnd()))
    {
        LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging StoryChunk {}-{} events {} - appending chunks",
                  storyId,
                  TimelineStart(),
                  TimelineEnd(),
                  other_chunk.getStartTime(),
                  other_chunk.getEndTime(),
                  other_chunk.getEventCount());
        chunk_to_merge_iter = appendStoryChunk();
        if(chunk_to_merge_iter == storyTimelineMap.end())
        {
            break;
        }
        else if(other_chunk.firstEventTime() < TimelineEnd())
        {
            LOG_DEBUG("[StoryPipeline] StoryId {} timeline {}-{} : Merging in StoryChunk {}-{} into chunk {}-{}",
                      storyId,
                      TimelineStart(),
                      TimelineEnd(),
                      other_chunk.getStartTime(),
                      other_chunk.getEndTime(),
                      (*chunk_to_merge_iter).second->getStartTime(),
                      (*chunk_to_merge_iter).second->getEndTime());
            holdReceipts(*(*chunk_to_merge_iter).second, other_chunk);
            (*chunk_to_merge_iter).second->mergeEvents(other_chunk);
        }
    }


    if(!other_chunk.empty())
    {
        // if merging fails we have no choice but to discard the events we can't merge !!
        LOG_ERROR("[StoryPipeline] StoryId {} timeline {}-{} : Merge operation discards {} events in chunk {}-{}",
                  storyId,
                  TimelineStart(),
                  TimelineEnd(),
                  other_chunk.getEventCount(),
                  other_chunk.getStartTime(),
                  other_chunk.getEndTime());
#ifdef TRACE_MERGING
        LOG_ERROR("[StoryPipeline] StoryId {} timeline {}-{} : Merge operation discards {} events in chunk {}",
                  storyId,
                  TimelineStart(),
                  TimelineEnd(),
                  other_chunk.getEventCount(),
                  other_chunk.to_string());
#endif
        discarded = true;
        other_chunk.eraseEvents(other_chunk.getStartTime(), other_chunk.getEndTime());
    }

    if(theReceiptTracker != nullptr && !discarded)
    {
        for(uint64_t receipt: other_chunk.carriedReceipts()) { theReceiptTracker->receiptMerged(storyId, receipt); }
    }

    return;
}

/////
//copy all events falling into range [start_time,end_time) into vector<Event>

std::vector<chl::Event>& chronolog::StoryPipeline::copyToEventSeries(std::vector<chl::Event>& event_series,
                                                                     uint64_t start_time,
                                                                     uint64_t end_time)
{
    std::lock_guard<std::mutex> lock(sequencingMutex);

    for(auto& chunk_iter: storyTimelineMap)
    {
        chunk_iter.second->copyToEventSeries(event_series, start_time, end_time);
    }
    return event_series;
}
