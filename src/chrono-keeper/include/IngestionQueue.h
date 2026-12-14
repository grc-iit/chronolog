#ifndef INGESTION_QUEUE_H
#define INGESTION_QUEUE_H

#include <algorithm>
#include <deque>
#include <limits>
#include <optional>
#include <utility>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <shared_mutex>
#include <sstream>

#include <chrono_monitor.h>
#include <chronolog_types.h>

#include "KeeperIngestCounters.h"
#include "StoryIngestionHandle.h"

//
// IngestionQueue is a funnel into the MemoryDataStore
// std::deque guarantees O(1) time for addidng elements and resizing
// (vector of vectors implementation)

namespace chronolog
{

typedef std::deque<LogEvent> EventDeque;

class IngestionQueue
{
    static constexpr auto noPending = std::numeric_limits<uint64_t>::max();

    struct OrphanBatch
    {
        EventDeque events;
        uint64_t oldest = noPending;
    };

public:
    IngestionQueue() {}

    ~IngestionQueue() { shutDown(); }

    KeeperIngestCounters& ingestCounters() { return counters; }

    void addStoryIngestionHandle(StoryId const& story_id, StoryIngestionHandle* ingestion_handle)
    {
        std::unique_lock<std::shared_mutex> lock(handleMapMutex);
        storyIngestionHandles.emplace(story_id, ingestion_handle);
        LOG_DEBUG("[IngestionQueue] Added handle for StoryID={}: HandleAddress={}, StoryIngestionHandles={}, "
                  "HandleMapSize={}",
                  story_id,
                  static_cast<void*>(ingestion_handle),
                  reinterpret_cast<void*>(&storyIngestionHandles),
                  storyIngestionHandles.size());
    }

    void removeIngestionHandle(StoryId const& story_id)
    {
        std::unique_lock<std::shared_mutex> lock(handleMapMutex);
        if(storyIngestionHandles.erase(story_id))
        {
            LOG_DEBUG("[IngestionQueue] Removed handle for StoryID={}. Current handle MapSize={}",
                      story_id,
                      storyIngestionHandles.size());
        }
        else
        {
            LOG_WARNING("[IngestionQueue] Tried to remove non-existent handle for StoryID={}.", story_id);
        }
    }

    // Whether the story has a pipeline engaged with this queue. Takes only the
    // shared lock, so the durable write path can ask without the data store's
    // mutex. The answer may be stale by the time the caller ingests: a story
    // retired in between leaves its event an orphan, which
    // KeeperDataStore::sealOrphanedEvents seals.
    bool hasStoryIngestionHandle(StoryId const& story_id) const
    {
        std::shared_lock<std::shared_mutex> lock(handleMapMutex);
        return storyIngestionHandles.find(story_id) != storyIngestionHandles.end();
    }

    // Hot path: called concurrently by the keeper's RPC handler threads
    // (rpc_thread_count = INGESTION_THREAD_COUNT). The map lookup is guarded
    // by a shared lock so multiple ingest threads can resolve handles in
    // parallel; only add/removeIngestionHandle take an exclusive lock.
    //
    // The shared lock is held across handle->ingestEvent so the retirement
    // path (KeeperDataStore::retireDecayedPipelines: removeIngestionHandle
    // followed by `delete pipeline`) cannot tear down the handle mid-call.
    // Concurrent ingest threads still proceed in parallel since shared locks
    // don't block each other; only the rare retire path waits.
    void ingestLogEvent(LogEvent const& event)
    {
        std::shared_lock<std::shared_mutex> lock(handleMapMutex);
        LOG_TRACE("[IngestionQueue] Received event for StoryID={}: storyId={}, time={}, clientId={}, index={}, "
                  "record={}, HandleMapSize={}",
                  event.storyId,
                  event.getStoryId(),
                  event.time(),
                  event.getClientId(),
                  event.index(),
                  event.getRecord(),
                  storyIngestionHandles.size());
        auto ingestionHandle_iter = storyIngestionHandles.find(event.storyId);
        if(ingestionHandle_iter != storyIngestionHandles.end())
        {
            ingestionHandle_iter->second->ingestEvent(event);
            return;
        }
        lock.unlock();

        LOG_WARNING("[IngestionQueue] Orphan event for story {}. Storing for later processing.", event.storyId);
        std::lock_guard<std::mutex> orphan_lock(orphanQueueMutex);
        auto [batch, inserted] = orphanEvents.try_emplace(event.storyId);
        try
        {
            batch->second.events.push_back(event);
        }
        catch(...)
        {
            if(inserted)
                orphanEvents.erase(batch);
            throw;
        }
        batch->second.oldest = std::min(batch->second.oldest, event.time());
    }

    uint64_t oldestOrphanTime(StoryId const& story_id) const
    {
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        return oldestOrphanTimeLocked(story_id);
    }

    uint64_t oldestPendingTime(StoryId const& story_id) const
    {
        // Hold the orphan lock through both reads so a drain cannot move
        // an event between the two observations.
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        auto oldest = oldestOrphanTimeLocked(story_id);
        std::shared_lock<std::shared_mutex> mapLock(handleMapMutex);
        auto handle = storyIngestionHandles.find(story_id);
        if(handle != storyIngestionHandles.end())
            oldest = std::min(oldest, handle->second->oldestPendingTime());
        return oldest;
    }

    // Lock ordering when both mutexes are needed: orphanQueueMutex first,
    // then handleMapMutex. ingestLogEvent never holds them simultaneously, so
    // there is no inverse-order acquisition path.
    void drainOrphanEvents()
    {
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        if(orphanEvents.empty())
        {
            LOG_DEBUG("[IngestionQueue] Orphan event queue is empty. No actions taken.");
            return;
        }
        std::shared_lock<std::shared_mutex> mapLock(handleMapMutex);
        for(auto batch = orphanEvents.begin(); batch != orphanEvents.end();)
        {
            auto handle = storyIngestionHandles.find(batch->first);
            if(handle == storyIngestionHandles.end())
            {
                ++batch;
                continue;
            }

            auto& events = batch->second.events;
            try
            {
                while(!events.empty())
                {
                    handle->second->ingestEvent(events.front());
                    events.pop_front();
                }
            }
            catch(...)
            {
                batch->second.oldest = noPending;
                for(auto const& event: events) batch->second.oldest = std::min(batch->second.oldest, event.time());
                throw;
            }
            batch = orphanEvents.erase(batch);
        }
        LOG_DEBUG("[IngestionQueue] Drained orphans into known handles. Stories still queued: {}", orphanEvents.size());
    }

    bool is_empty() const
    {
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        std::shared_lock<std::shared_mutex> mapLock(handleMapMutex);
        return (orphanEvents.empty() && storyIngestionHandles.empty());
    }

    // Distinct story ids that currently have orphaned (un-routable) events.
    // The DataStore uses this to find late events for retired stories that can
    // no longer be re-homed into a live ingestion handle, so it can seal them
    // for archival instead of leaving them to be dropped.
    std::unordered_set<StoryId> orphanStoryIds() const
    {
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        std::unordered_set<StoryId> ids;
        ids.reserve(orphanEvents.size());
        for(auto const& batch: orphanEvents) ids.insert(batch.first);
        return ids;
    }

    // The data store serializes rescues through finishOrphanRescue(). A
    // rescue batch remains pending until the retention store takes it.
    std::deque<LogEvent> extractOrphansForStory(StoryId const& story_id, bool keep_pending = false)
    {
        std::deque<LogEvent> extracted;
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        auto batch = orphanEvents.find(story_id);
        if(batch != orphanEvents.end())
        {
            if(keep_pending)
                rescuingOrphan.emplace(story_id, batch->second.oldest);
            extracted.swap(batch->second.events);
            orphanEvents.erase(batch);
        }
        return extracted;
    }

    void finishOrphanRescue()
    {
        std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
        rescuingOrphan.reset();
    }

    // Called after recording and collection are quiescent.
    void shutDown()
    {
        if(std::exchange(shutdownComplete, true))
            return;

        {
            std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
            std::shared_lock<std::shared_mutex> mapLock(handleMapMutex);
            LOG_INFO("[IngestionQueue] Initiating shutdown. HandleMapSize={}, OrphanStoryCount={}",
                     storyIngestionHandles.size(),
                     orphanEvents.size());
        }
        // last attempt to drain orphan queue into known ingestionHandles
        drainOrphanEvents();

        // Any events still orphaned here belong to stories that have no
        // ingestion handle (retired and never re-acquired, or never acquired),
        // so they can no longer be sealed and would otherwise be dropped
        // silently when this queue is destroyed. We cannot re-home or archive
        // them (an orphan LogEvent carries only its storyId, not the
        // chronicle/story names needed to build an archivable StoryChunk), so
        // at minimum surface the loss with an error rather than dropping it
        // silently.
        {
            std::lock_guard<std::mutex> orphanLock(orphanQueueMutex);
            if(!orphanEvents.empty())
            {
                std::size_t eventCount = 0;
                std::stringstream story_breakdown;
                for(auto const& [story_id, batch]: orphanEvents)
                {
                    eventCount += batch.events.size();
                    counters.recordDiscard(story_id, batch.events.size());
                    story_breakdown << " story=" << story_id << ":" << batch.events.size();
                }
                LOG_ERROR("[IngestionQueue] Shutdown is dropping {} un-drainable orphan event(s) across {} "
                          "story(ies) that had no ingestion handle to seal them:{}",
                          eventCount,
                          orphanEvents.size(),
                          story_breakdown.str());
            }
        }

        // disengage all handles
        std::unique_lock<std::shared_mutex> lock(handleMapMutex);
        storyIngestionHandles.clear();
        LOG_INFO("[IngestionQueue] Shutdown completed. All handles disengaged.");
    }

private:
    IngestionQueue(IngestionQueue const&) = delete;

    IngestionQueue& operator=(IngestionQueue const&) = delete;

    // Caller holds orphanQueueMutex.
    uint64_t oldestOrphanTimeLocked(StoryId const& story_id) const
    {
        auto batch = orphanEvents.find(story_id);
        auto oldest = batch != orphanEvents.end() ? batch->second.oldest : noPending;
        if(rescuingOrphan && rescuingOrphan->first == story_id)
            oldest = std::min(oldest, rescuingOrphan->second);
        return oldest;
    }

    // handleMapMutex is shared/exclusive: ingestLogEvent and drainOrphanEvents
    // take shared locks (concurrent map lookups); add/remove take exclusive.
    // mutable so const observers (is_empty) can take a shared lock.
    mutable std::shared_mutex handleMapMutex;
    std::unordered_map<StoryId, StoryIngestionHandle*> storyIngestionHandles;

    // Buffer unknown and retired stories in arrival order within each story.
    mutable std::mutex orphanQueueMutex;
    std::unordered_map<StoryId, OrphanBatch> orphanEvents;
    std::optional<std::pair<StoryId, uint64_t>> rescuingOrphan;

    KeeperIngestCounters counters;
    bool shutdownComplete = false;

    //Timer to triger periodic attempt to drain orphan queue and collect/log statistics
};
} // namespace chronolog

#endif
