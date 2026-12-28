#ifndef KEEPER_CHUNK_RETENTION_STORE_H
#define KEEPER_CHUNK_RETENTION_STORE_H

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <queue>
#include <set>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>
#include <unordered_map>

#include <abt.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>
#include <ChunkReceipt.h>
#include <HotRangeResponse.h>
#include <StoryChunk.h>
#include <TailPosition.h>

#include "ActiveTailSource.h"
#include "StoryChunkExtractionQueue.h"
#include "WalObserver.h"

namespace chronolog
{

// KeeperChunkRetentionStore owns every sealed StoryChunk on the keeper, from
// the moment the pipeline seals it until its events are confirmed durable.
// It unifies two retention reasons behind one owner:
//
//   - the last-N tail (per-story sorted index over recent events) that serves
//     low-latency playback() tail reads straight from keeper memory, and
//   - durability-gated retention: a chunk is shipped to the grapher on seal
//     (its pointer is stashed to the extraction queue immediately), but the
//     payload is retained until the grapher's persisted watermark W covers it.
//
// Single free condition, checked by one helper from every mutating path:
//
//   shipped (grapher acked) AND chunk.endTime <= known W (report received)
//   AND the ack's receipt is settled (the grapher reported the chunk's events
//   written; a chunk shipped without a receipt counts as settled) AND tail
//   released (no indexed events left) AND not sitting in the extraction queue
//   (a re-send in flight must never dangle).
//
// Stale watermark views cause only extra retention or redundant re-sends
// (deduplicated by the grapher / on read), never data loss: E <= W.
//
// tailMutex guards retained chunks. activeSourcesMutex guards live pipeline
// registrations. Queue stashes happen outside tailMutex.
//
// WAL: with a WalObserver set, the store tells the keeper's WAL when a chunk
// is first confirmed written, when it deletes a sealed chunk of a destroyed
// story, and when the grapher destroys a story. Those calls are made with
// tailMutex held, so the observer never waits on an fsync.
//
// Shutdown contract: destroy this store only after the extraction module has
// been shut down (the keeper main enforces this order). The destructor hands
// still-queued or unshipped chunks to the queue — whose own shutdown frees
// them — and logs every range that was never confirmed persisted.
class KeeperChunkRetentionStore
{
public:
    KeeperChunkRetentionStore(StoryChunkExtractionQueue& extraction_queue,
                              std::size_t tail_capacity,
                              std::size_t retention_cap_mb = 0,
                              bool live_tail_read = false,
                              std::chrono::milliseconds archive_visibility_delay = std::chrono::milliseconds(0),
                              std::chrono::milliseconds dropped_story_ttl = std::chrono::minutes(10))
        : theExtractionQueue(extraction_queue)
        , tailCapacity(tail_capacity)
        , retentionCapBytes(retention_cap_mb * 1024 * 1024)
        , liveTailRead(live_tail_read)
        , archiveVisibilityDelay(archive_visibility_delay)
        , droppedStoryTtl(dropped_story_ttl)
    {}

    // The keeper's WAL, told when its records can go (see WalObserver). Set
    // before the services start; with none set, the store behaves as without
    // a WAL.
    void setWalObserver(WalObserver* observer) { walObserver = observer; }

    // The pipeline dropped an event it could not place. Forwarded to the WAL
    // without taking tailMutex: the pipeline calls this with its own mutex held.
    void eventDiscarded(StoryId const& story_id, EventSequence const& event)
    {
        if(walObserver != nullptr)
        {
            walObserver->eventDiscarded(story_id, event);
        }
    }

    // Hand every not-yet-shipped chunk to the extraction queue WHILE extraction is
    // still running. waitUntilDurable() calls this on every round of the keeper's
    // shutdown wait, after data collection stops and before shutdownExtraction().
    //
    // The destructor already has a last-chance handoff for these, but it runs too
    // late to help: by then shutdownExtraction() has drained the queue and joined
    // the extraction xstreams, and StoryChunkExtractionQueue::shutDown() simply
    // deletes whatever is still queued. Everything sealed but not yet shipped was
    // therefore freed rather than archived, on every clean shutdown.
    //
    // Marking in_queue is the same contract requeueStalled() uses when it re-stashes:
    // the queue owns the pointer from here on, the drain callbacks clear the flag,
    // and the destructor's `if(state.in_queue) continue` skips what we handed over,
    // so nothing is double-freed. Idempotent: a second call finds nothing unshipped.
    std::size_t flushUnshippedChunks()
    {
        std::vector<StoryChunk*> to_stash;
        {
            std::lock_guard<std::mutex> lock(tailMutex);
            for(auto& story_entry: storyRetention)
            {
                for(auto& chunk_entry: story_entry.second.chunks)
                {
                    ChunkState& state = chunk_entry.second;
                    if(state.in_queue || state.shipped)
                    {
                        continue;
                    }
                    to_stash.push_back(chunk_entry.first);
                    state.in_queue = true;
                }
            }
        }
        // stash outside the lock, as requeueStalled does
        for(auto* chunk: to_stash) { theExtractionQueue.stashStoryChunk(chunk); }
        if(!to_stash.empty())
        {
            LOG_INFO("[KeeperChunkRetentionStore] Flushed {} unshipped chunk(s) to the extraction queue",
                     to_stash.size());
        }
        return to_stash.size();
    }

    // Keeper shutdown, after data collection has stopped and while extraction
    // and watermark reports still run. Hands every chunk the grapher has not
    // acked to the extraction queue again, every poll_interval, until the
    // grapher has confirmed every chunk written or timeout passes. A send that
    // fails after one round is picked up by the next. Returns whether every
    // chunk was confirmed; the destructor logs and frees the rest.
    //
    // resend_age is the stall age the running keeper uses
    // (watermark_resend_timeout_secs), NOT the poll interval: an acked chunk
    // waits on the receipt of its last delivery, and the grapher can only
    // settle one a whole write window later. Sending such a chunk again throws
    // that receipt away for a younger one that has to settle from scratch, so
    // re-sending at the poll cadence starves every wait -- nothing is ever
    // confirmed, and each round costs the grapher another write.
    bool waitUntilDurable(std::chrono::milliseconds timeout,
                          std::chrono::milliseconds poll_interval,
                          std::chrono::seconds resend_age)
    {
        auto const deadline = std::chrono::steady_clock::now() + timeout;
        while(true)
        {
            flushUnshippedChunks();
            // and send again what was acked but never confirmed for longer than
            // the stall age: the grapher's write may have failed, and its
            // receipt then never settles. The stall timer that normally does
            // this runs on the data-collection loop, which has already stopped.
            requeueStalled(resend_age);
            if(unconfirmedChunkCount() == 0)
            {
                return true;
            }
            if(std::chrono::steady_clock::now() >= deadline)
            {
                return false;
            }
            std::this_thread::sleep_for(poll_interval);
        }
    }

    ~KeeperChunkRetentionStore()
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        for(auto& story_entry: storyRetention)
        {
            for(auto& chunk_entry: story_entry.second.chunks)
            {
                StoryChunk* chunk = chunk_entry.first;
                ChunkState& state = chunk_entry.second;
                bool const durable = confirmedWritten(story_entry.second, chunk, state);
                if(!durable)
                {
                    LOG_WARNING("[KeeperChunkRetentionStore] shutdown with unconfirmed StoryId={} chunk {}-{} "
                                "eventCount {} (shipped={}, known_W={})",
                                story_entry.first,
                                chunk->getStartTime(),
                                chunk->getEndTime(),
                                chunk->getEventCount(),
                                state.shipped,
                                story_entry.second.known_w);
                }
                if(state.in_queue)
                {
                    // the queue already holds this pointer and frees it in its
                    // own shutdown — freeing here would double-free
                    continue;
                }
                if(!state.shipped)
                {
                    // last-chance handoff for archival (matches the historic
                    // TailStore shutdown behavior); the queue frees it
                    theExtractionQueue.stashStoryChunk(chunk);
                }
                else
                {
                    delete chunk;
                }
            }
            story_entry.second.chunks.clear();
            story_entry.second.index.clear();
        }
    }

    // Take ownership of a freshly sealed chunk: fold its events into the tail
    // index AND stash the pointer to the extraction queue (ship-on-seal).
    void ingestSealedChunk(StoryId const& story_id, StoryChunk* sealed_chunk)
    {
        if(sealed_chunk == nullptr || sealed_chunk->empty())
        {
            if(sealed_chunk)
            {
                delete sealed_chunk;
            }
            return;
        }
        {
            std::lock_guard<std::mutex> lock(tailMutex);
            if(storyWasDropped(story_id))
            {
                // The grapher destroyed this story while these events were still
                // unsealed here — a routine order, since the keeper's pipeline
                // outlives the destroy. Retaining the chunk would put the store
                // back where the drop found it: the grapher refuses every chunk
                // of a destroyed story, so nothing would ever confirm it.
                LOG_INFO("[KeeperChunkRetentionStore] StoryId={} was destroyed; dropping the chunk {}-{} that sealed "
                         "afterwards (eventCount {})",
                         story_id,
                         sealed_chunk->getStartTime(),
                         sealed_chunk->getEndTime(),
                         sealed_chunk->getEventCount());
                // its events will never be written, so the WAL lets them go
                if(walObserver != nullptr)
                {
                    walObserver->chunkDiscarded(story_id, *sealed_chunk);
                }
                delete sealed_chunk;
                return;
            }
            StoryRetention& story = storyRetention[story_id];
            ChunkState state;
            state.indexed_count = (std::size_t)sealed_chunk->getEventCount();
            state.approx_bytes = approxChunkBytes(sealed_chunk);
            state.in_queue = true;
            state.last_activity = std::chrono::steady_clock::now();
            story.chunks.emplace(sealed_chunk, state);
            for(auto it = sealed_chunk->begin(); it != sealed_chunk->end(); ++it)
            {
                story.index[it->first] = sealed_chunk;
            }
            retainedBytes += state.approx_bytes;
            unconfirmedBytes += state.approx_bytes;
            LOG_INFO("[KeeperChunkRetentionStore] retaining StoryId={} chunk {}-{} eventCount {} (retained_chunks={})",
                     story_id,
                     sealed_chunk->getStartTime(),
                     sealed_chunk->getEndTime(),
                     sealed_chunk->getEventCount(),
                     story.chunks.size());
            enforceCapacity(story);
            warnOnCapCrossing();
        }
        theExtractionQueue.stashStoryChunk(sealed_chunk);
    }

    // Drain callback: the chunk left the extraction queue and every extractor
    // accepted it (grapher ack). Never frees by itself unless the free
    // condition already holds (tail released and W already past it).
    void markShipped(StoryChunk* chunk)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(chunk->getStoryId());
        auto chunk_it = (story_it == storyRetention.end()) ? decltype(story_it->second.chunks.begin())()
                                                           : story_it->second.chunks.find(chunk);
        if(story_it == storyRetention.end() || chunk_it == story_it->second.chunks.end())
        {
            LOG_WARNING("[KeeperChunkRetentionStore] markShipped for untracked chunk StoryId={} {}-{}; deleting",
                        chunk->getStoryId(),
                        chunk->getStartTime(),
                        chunk->getEndTime());
            delete chunk;
            return;
        }
        chunk_it->second.shipped = true;
        chunk_it->second.in_queue = false;
        chunk_it->second.last_activity = std::chrono::steady_clock::now();
        chunk_it->second.refusals = 0;
        chunk_it->second.retry_at = {};
        // the receipt of this delivery; a re-send replaces the earlier one
        chunk_it->second.receipt_instance = chunk->getGrapherInstance();
        chunk_it->second.receipt = chunk->getGrapherReceipt();
        maybeFreeChunk(story_it->second, chunk_it);
    }

    // Drain callback: transfer failed. The chunk stays retained and readable;
    // the stall timer (requeueStalled) re-sends it later — no immediate
    // re-stash, which would busy-loop against a dead grapher. Two outcomes are
    // tried again after 1 s, doubling to 30 s while they continue, instead of
    // after the stall age:
    // - refused for capacity (CL_ERR_RPC_CAPACITY: no free slot on this
    //   keeper, or the receiver answered that it is busy): nothing was sent;
    // - unconfirmed (CL_ERR_OUTCOME_UNCONFIRMED): the caller stopped waiting
    //   but the transfer goes on, and a re-send of the same bytes does not
    //   transfer again. It answers at once while the outcome is unknown and
    //   collects the receipt once it arrives, so a grapher that was only slow
    //   or paused confirms the chunk seconds after it answers, not after the
    //   stall age.
    void markSendFailed(StoryChunk* chunk, int status = CL_ERR_UNKNOWN)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(chunk->getStoryId());
        auto chunk_it = (story_it == storyRetention.end()) ? decltype(story_it->second.chunks.begin())()
                                                           : story_it->second.chunks.find(chunk);
        if(story_it == storyRetention.end() || chunk_it == story_it->second.chunks.end())
        {
            LOG_WARNING("[KeeperChunkRetentionStore] markSendFailed for untracked chunk StoryId={} {}-{}; deleting",
                        chunk->getStoryId(),
                        chunk->getStartTime(),
                        chunk->getEndTime());
            delete chunk;
            return;
        }
        chunk_it->second.in_queue = false;
        auto const now = std::chrono::steady_clock::now();
        chunk_it->second.last_activity = now;
        if(status == CL_ERR_RPC_CAPACITY || status == CL_ERR_OUTCOME_UNCONFIRMED)
        {
            auto& state = chunk_it->second;
            state.refusals = std::min(state.refusals + 1, 6u);
            state.retry_at =
                    now + std::min(std::chrono::seconds(1) * (1u << (state.refusals - 1)), std::chrono::seconds(30));
            LOG_DEBUG("[KeeperChunkRetentionStore] send {} for StoryId={} chunk {}-{}; retrying after attempt {}",
                      status == CL_ERR_RPC_CAPACITY ? "refused for capacity" : "unconfirmed",
                      chunk->getStoryId(),
                      chunk->getStartTime(),
                      chunk->getEndTime(),
                      state.refusals);
        }
        else
        {
            chunk_it->second.retry_at = {};
            LOG_WARNING("[KeeperChunkRetentionStore] send failed for StoryId={} chunk {}-{}; retained for re-send",
                        chunk->getStoryId(),
                        chunk->getStartTime(),
                        chunk->getEndTime());
        }
        // a re-send of an already-shipped chunk may fail without demoting it:
        // the first ack still stands; W is what it waits for
        maybeFreeChunk(story_it->second, chunk_it);
    }

    // A watermark without receipt information: everything below w for this
    // story is durable. Used where durability is local (an extraction chain
    // with no grapher) and by tests; a chunk shipped under a grapher receipt
    // still waits for applyReport to settle it.
    void confirmPersisted(StoryId const& story_id, uint64_t w)
    {
        StoryWatermarkReport report;
        report.watermark = w;
        applyReport(story_id, report);
    }

    // The grapher's report for one story: everything below the watermark is
    // written, and so is every receipt of grapher_instance up to
    // highest_receipt except the pending ones. Keeps the higher of the known
    // and the reported watermark, folds the receipts into the story's receipt
    // view (see mergeReceipts), then frees every chunk meeting the free
    // condition. A lower watermark comes from a report that arrived late, or
    // from a restarted grapher that counts W from a new start; its receipts
    // still count, or a chunk re-sent to a restarted grapher could not settle
    // until the new W passed the old one.
    void applyReport(StoryId const& story_id, StoryWatermarkReport const& report)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        if(report.watermark == kStoryDroppedWatermark)
        {
            dropStory(story_id);
            return;
        }
        StoryRetention& story = storyRetention[story_id];
        if(report.watermark < story.known_w)
        {
            LOG_DEBUG("[KeeperChunkRetentionStore] StoryId={} reported watermark {} below known {}; keeping the known",
                      story_id,
                      report.watermark,
                      story.known_w);
        }
        else
        {
            story.known_w = report.watermark;
        }
        if(report.grapher_instance != 0)
        {
            mergeReceipts(story, report);
        }
        for(auto chunk_iter = story.chunks.begin(); chunk_iter != story.chunks.end();)
        {
            chunk_iter = maybeFreeChunk(story, chunk_iter);
        }
    }

    uint64_t knownPersisted(StoryId const& story_id) const
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(story_id);
        return (story_it == storyRetention.end()) ? 0 : story_it->second.known_w;
    }

    // Stall timer: re-stash chunks that are not already queued, are not
    // covered by the known watermark, and have seen no activity for max_age.
    // Covers both send-failed chunks and shipped ones whose ack or watermark
    // report was lost. Idempotent on the grapher side (EventSequence dedup).
    // Returns the number of chunks re-stashed.
    std::size_t requeueStalled(std::chrono::seconds max_age)
    {
        std::vector<StoryChunk*> to_stash;
        {
            std::lock_guard<std::mutex> lock(tailMutex);
            auto const now = std::chrono::steady_clock::now();
            for(auto& story_entry: storyRetention)
            {
                for(auto& chunk_entry: story_entry.second.chunks)
                {
                    StoryChunk* chunk = chunk_entry.first;
                    ChunkState& state = chunk_entry.second;
                    // covered-by-W only excuses a chunk acked under a settled receipt: an
                    // unshipped chunk below W is the classic straggler (other
                    // keepers pushed W past its range while its own transfer
                    // kept failing) and must re-send — the grapher re-opens a
                    // past window for it (prepend path); without the re-send
                    // it would sit retained forever, unfreeable for lack of
                    // the ack.
                    if(state.in_queue || confirmedWritten(story_entry.second, chunk, state))
                    {
                        continue;
                    }
                    // A settled receipt means the chunk's events are on disk; W
                    // is only held below it by an earlier gap. Sending it again
                    // would write them twice and change nothing for W.
                    if(state.shipped && state.receipt != 0 && receiptSettled(story_entry.second, state))
                    {
                        continue;
                    }
                    bool const retry_due =
                            state.retry_at != std::chrono::steady_clock::time_point{} && now >= state.retry_at;
                    if(!retry_due && now - state.last_activity < max_age)
                    {
                        continue;
                    }
                    state.in_queue = true;
                    state.last_activity = now;
                    state.retry_at = {};
                    to_stash.push_back(chunk);
                    LOG_INFO("[KeeperChunkRetentionStore] re-sending stalled StoryId={} chunk {}-{} (shipped={}, "
                             "known_W={})",
                             story_entry.first,
                             chunk->getStartTime(),
                             chunk->getEndTime(),
                             state.shipped,
                             story_entry.second.known_w);
                }
            }
        }
        for(auto* chunk: to_stash) { theExtractionQueue.stashStoryChunk(chunk); }
        return to_stash.size();
    }

    // Free every chunk the free condition allows now. A chunk that is durable
    // but was written less than the archive visibility delay ago survives the
    // report that made it durable, and no later report has to come for it;
    // the data-collection loop calls this to free it once the delay has
    // passed. Returns the number of chunks freed.
    std::size_t freeDurableChunks()
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        std::size_t freed = 0;
        for(auto& story_entry: storyRetention)
        {
            auto& chunks = story_entry.second.chunks;
            for(auto chunk_iter = chunks.begin(); chunk_iter != chunks.end();)
            {
                std::size_t const before = chunks.size();
                chunk_iter = maybeFreeChunk(story_entry.second, chunk_iter);
                freed += before - chunks.size();
            }
        }
        return freed;
    }

    // Serve [start, end) for a replay or tail from all retained chunks. Replays
    // can also request open events when live_tail_read is enabled. Events
    // evicted from the tail index may still be missing from the archive.
    // If any copy is in an archive-visible chunk, send the event in events
    // unless it is below known_W, where the player reads it from the archive
    // (see HotRangeSplit.h). Archive visibility requires a transfer ack and
    // a settled receipt if present, plus the delay since the keeper first
    // saw both conditions met. Send other events in unconfirmed_events
    // because the archive may lack them even below the watermark.
    //
    // With start_after.has_id set, keep only identities strictly after the
    // position in (time, client id, index) order. Otherwise ignore the position.
    // The predicate checks the open and retained copies separately when an
    // identity appears in both scans. The lists together hold up to max_events
    // matching identities, each once and in EventSequence order within its list.
    // If another match follows, the reply is a truncated prefix.
    // Report known_W and hot_floor from the last slice, including events
    // outside the requested range and events that do not match.
    //
    // In each slice seek once per nonempty chunk, starting archive-visible chunks at or above
    // known_W. The heap holds at most one cursor per chunk and takes logarithmic
    // work in the chunk count per copy advanced. The merge stops at the first
    // eligible identity beyond the cap or when the cursors run out. Below
    // known_W, an unconfirmed identity may need an exact lookup in each
    // archive-visible chunk with events below known_W. Archived duplicates
    // there are skipped, so the walk can be longer than the page.
    HotRangeResponse fetchRange(StoryId const& story_id,
                                uint64_t start,
                                uint64_t end,
                                std::size_t max_events,
                                TailPosition const& start_after = {},
                                bool include_open = false,
                                EventPredicate const& predicate = {})
    {
        return *fetchRange(story_id, start, end, max_events, start_after, include_open, predicate, {});
    }

    // An expired filtered scan has no usable prefix.
    std::optional<HotRangeResponse> fetchRange(StoryId const& story_id,
                                               uint64_t start,
                                               uint64_t end,
                                               std::size_t max_events,
                                               TailPosition const& start_after,
                                               bool include_open,
                                               EventPredicate const& predicate,
                                               FilteredRangeBudget const& budget)
    {
        if(!liveTailRead || !include_open || start_after.has_id)
        {
            return fetchRangeImpl<false>(story_id, start, end, max_events, start_after, predicate, budget);
        }

        // Copy the open prefix first. A seal between the reads can put an event
        // in both copies, while reading retention first could miss it in both.
        // The extra entry detects truncation even when the entire reply is open.
        auto const lookahead = max_events < SIZE_MAX ? max_events + 1 : max_events;
        auto active = getActiveRange(story_id, start, end, lookahead, predicate, budget);
        if(!active)
        {
            return std::nullopt;
        }
        auto response = fetchRangeImpl<false>(story_id, start, end, max_events, start_after, predicate, budget);
        if(response && !active->empty())
        {
            mergeOpenRange(*response, *active, max_events);
        }
        return response;
    }

    // Number of chunks currently owned for the story (diagnostics/tests).
    std::size_t retainedChunkCount(StoryId const& story_id) const
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(story_id);
        return (story_it == storyRetention.end()) ? 0 : story_it->second.chunks.size();
    }

    // Approximate bytes of every chunk owned, the total retention_cap_mb is
    // checked against (diagnostics/tests).
    std::size_t retainedByteCount() const
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        return retainedBytes;
    }

    // The part of retainedByteCount the grapher has not confirmed written, the
    // total durable_cap_mb is checked against. A confirmed chunk the tail
    // index still holds is not in it.
    std::size_t unconfirmedByteCount() const
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        return unconfirmedBytes;
    }

    // The story is no longer recorded on this keeper, so its tail stops serving
    // playback. Without this, tail_capacity eviction is the only way events
    // leave the index, and a story that retires with fewer events than that
    // keeps its chunks until the keeper restarts. Drops the story's index and
    // frees every chunk that is already durable; the others free when the
    // watermark reaches them. The story's known watermark stays: replay relies
    // on it to know what this keeper may have freed.
    void releaseStoryTail(StoryId const& story_id)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(story_id);
        if(story_it == storyRetention.end())
        {
            return;
        }
        StoryRetention& story = story_it->second;
        story.index.clear();
        for(auto chunk_iter = story.chunks.begin(); chunk_iter != story.chunks.end();)
        {
            chunk_iter->second.indexed_count = 0;
            chunk_iter = maybeFreeChunk(story, chunk_iter);
        }
    }

    // A live story's pipeline registers itself here so tail reads can also serve the
    // active (unsealed) window when live_tail_read is enabled. The pipeline
    // unregisters after handing its final chunks to retention, and waits for
    // readers holding activeSourcesMutex before it is destroyed.
    void registerActiveSource(StoryId const& story_id, ActiveTailSource* source)
    {
        if(source == nullptr)
        {
            return;
        }
        std::lock_guard<std::mutex> lock(activeSourcesMutex);
        activeSources[story_id] = source;
    }

    void unregisterActiveSource(StoryId const& story_id, ActiveTailSource* source)
    {
        std::lock_guard<std::mutex> lock(activeSourcesMutex);
        auto it = activeSources.find(story_id);
        if(it != activeSources.end() && it->second == source)
        {
            activeSources.erase(it);
        }
    }

    // Phase 1: this keeper's most recent (up to n) EventSequences for the story.
    //
    // With live_tail_read enabled the sealed-tail last-N is unioned with the active
    // timeline's last-N. Deliberately holds NO lock itself: the sealed and active
    // halves each take their own mutex and release it before the other is consulted,
    // so tailMutex and the pipeline's sequencingMutex are never held together. That
    // preserves the seal path's pipeline->store lock order and keeps this read path
    // from inverting it.
    std::vector<EventSequence> getTailSequences(StoryId const& story_id, std::size_t n)
    {
        std::vector<EventSequence> sealed = getSealedTailSequences(story_id, n);

        if(!liveTailRead)
        {
            return sealed; // already ascending, capped at n
        }

        std::vector<EventSequence> active = getActiveTailSequences(story_id, n);
        if(active.empty())
        {
            return sealed;
        }

        // Union sealed + active, dedup, keep the globally most-recent n (ascending).
        std::set<EventSequence> merged(sealed.begin(), sealed.end());
        merged.insert(active.begin(), active.end());
        std::size_t take = (n < merged.size()) ? n : merged.size();
        std::vector<EventSequence> result;
        result.reserve(take);
        auto it = merged.end();
        for(std::size_t i = 0; i < take; ++i) { --it; }
        for(; it != merged.end(); ++it) { result.push_back(*it); }
        return result; // ascending order
    }

    // The sealed half of the tail: everything this store actually retains.
    std::vector<EventSequence> getSealedTailSequences(StoryId const& story_id, std::size_t n)
    {
        std::vector<EventSequence> result;
        std::lock_guard<std::mutex> lock(tailMutex);
        auto story_it = storyRetention.find(story_id);
        if(story_it == storyRetention.end())
        {
            return result;
        }
        auto& index = story_it->second.index;
        std::size_t take = (n < index.size()) ? n : index.size();
        result.reserve(take);
        // Position `take` entries back from end() -- O(take) -- rather than
        // advancing O(index.size() - take) forward from begin() (which costs
        // ~tailCapacity node-steps to fetch the last few events of a full tail),
        // then walk forward to end() so the result comes out ascending.
        auto it = index.end();
        for(std::size_t i = 0; i < take; ++i) { --it; }
        for(; it != index.end(); ++it) { result.push_back(it->first); }
        return result; // ascending order
    }

    // Phase 2: payloads for the requested EventSequences this keeper still holds.
    //
    // A sequence that is not in the retained index is, with live_tail_read enabled,
    // looked up in the active timeline (an event whose chunk has not sealed yet).
    // Note the story-not-retained case does not return early: a story whose chunks
    // have all been freed -- or which has not sealed one yet -- can still have
    // servable active events.
    std::vector<LogEvent> getTailEvents(StoryId const& story_id, std::vector<EventSequence> const& seqs)
    {
        std::vector<LogEvent> result;
        result.reserve(seqs.size());
        std::vector<EventSequence> misses;

        {
            std::lock_guard<std::mutex> lock(tailMutex);
            auto story_it = storyRetention.find(story_id);
            auto* index = (story_it == storyRetention.end()) ? nullptr : &story_it->second.index;
            for(auto const& seq: seqs)
            {
                LogEvent const* event = nullptr;
                if(index != nullptr)
                {
                    auto idx_it = index->find(seq);
                    if(idx_it != index->end())
                    {
                        event = idx_it->second->findEvent(seq);
                    }
                }
                if(event != nullptr)
                {
                    result.push_back(*event);
                }
                else if(liveTailRead)
                {
                    misses.push_back(seq);
                }
            }
        }

        // Resolve remaining seqs from the active timeline without holding tailMutex
        // (preserves the pipeline->store lock order used by the seal/decay path).
        if(liveTailRead && !misses.empty())
        {
            std::lock_guard<std::mutex> lock(activeSourcesMutex);
            auto src_it = activeSources.find(story_id);
            if(src_it != activeSources.end())
            {
                for(auto const& seq: misses)
                {
                    LogEvent event;
                    if(src_it->second->findActiveEvent(seq, event))
                    {
                        result.push_back(event);
                    }
                }
            }
        }
        return result;
    }

private:
    friend struct KeeperChunkRetentionStoreTestAccess;

    using RangeClock = std::chrono::steady_clock;
    using SliceEnd = std::atomic<RangeClock::time_point>;
    static constexpr std::chrono::microseconds kPauseBetweenRangeSlices{100};

    static RangeClock::time_point nextSliceTime(SliceEnd const& last_slice_end)
    {
        return last_slice_end.load(std::memory_order_relaxed) + kPauseBetweenRangeSlices;
    }

    static bool pauseBeforeFilteredSlice(SliceEnd const& last_slice_end, FilteredRangeBudget const& budget)
    {
        if(budget.expired())
        {
            return false;
        }
        auto until = nextSliceTime(last_slice_end);
        if(RangeClock::now() >= until)
        {
            return true;
        }
        ABT_unit_type type;
        bool const can_yield = ABT_initialized() == ABT_SUCCESS && ABT_self_get_type(&type) == ABT_SUCCESS &&
                               type == ABT_UNIT_TYPE_THREAD;
        do {
            if(can_yield)
            {
                // Other handlers on this execution stream can run during the pause.
                ABT_self_yield();
            }
            else
            {
                std::this_thread::sleep_until(until);
            }
            until = nextSliceTime(last_slice_end);
        } while(RangeClock::now() < until && !budget.expired());
        return !budget.expired();
    }

    // All three lists are sorted. Take a single prefix in event order and
    // keep the retained classification when a seal supplied a second copy.
    static void mergeOpenRange(HotRangeResponse& response, std::vector<LogEvent>& active, std::size_t max_events)
    {
        auto key = [](LogEvent const& event) { return EventSequence{event.time(), event.clientId, event.index()}; };
        auto confirmed = response.events.begin();
        auto unconfirmed = response.unconfirmed_events.begin();
        auto open = active.begin();
        std::vector<LogEvent> merged;
        merged.reserve(std::min(max_events, active.size() + response.unconfirmed_events.size()));
        for(std::size_t served = 0;
            served < max_events && (confirmed != response.events.end() ||
                                    unconfirmed != response.unconfirmed_events.end() || open != active.end());
            ++served)
        {
            bool const next_confirmed = unconfirmed == response.unconfirmed_events.end() ||
                                        (confirmed != response.events.end() && key(*confirmed) < key(*unconfirmed));
            auto& sealed = next_confirmed ? confirmed : unconfirmed;
            auto const sealed_end = next_confirmed ? response.events.end() : response.unconfirmed_events.end();
            if(open != active.end() && (sealed == sealed_end || key(*open) < key(*sealed)))
            {
                merged.push_back(std::move(*open++));
                continue;
            }
            if(open != active.end() && key(*open) == key(*sealed))
            {
                ++open;
            }
            if(!next_confirmed)
            {
                merged.push_back(std::move(*sealed));
            }
            ++sealed;
        }
        response.truncated |= confirmed != response.events.end() || unconfirmed != response.unconfirmed_events.end() ||
                              open != active.end();
        response.events.erase(confirmed, response.events.end());
        response.unconfirmed_events = std::move(merged);
    }

    struct ChunkState
    {
        // number of this chunk's events still in the tail index
        std::size_t indexed_count = 0;
        // grapher acked a transfer of this chunk at least once
        bool shipped = false;
        // the chunk's pointer currently sits in the extraction queue (from the
        // seal-time stash or a stall re-send); freeing it now would leave a
        // dangling pointer for the drain thread
        bool in_queue = false;
        std::size_t approx_bytes = 0;
        std::chrono::steady_clock::time_point last_activity;
        // receipt the grapher returned for the last successful delivery (0: none)
        uint64_t receipt_instance = 0;
        uint64_t receipt = 0;
        // when the keeper first saw the chunk shipped under a settled receipt
        bool written = false;
        std::chrono::steady_clock::time_point written_at;
        // the WAL was told the chunk is confirmed written; a re-send that
        // replaces the receipt does not tell it again
        bool wal_released = false;
        // consecutive transfers refused for capacity, and when the next is due
        // (none if retry_at is the epoch; the stall age applies then)
        unsigned refusals = 0;
        std::chrono::steady_clock::time_point retry_at{};
    };

    struct StoryRetention
    {
        // sorted last-N tail; the payload lives once inside the chunk pointed to.
        std::map<EventSequence, StoryChunk*> index;
        // owns the retained chunks
        std::unordered_map<StoryChunk*, ChunkState> chunks;
        // highest persisted watermark reported by the grapher for this story
        uint64_t known_w = 0;
        // the latest report's receipt view: receipts of report_instance up to
        // highest_receipt are written, except pending_receipts
        uint64_t report_instance = 0;
        uint64_t highest_receipt = 0;
        std::set<uint64_t> pending_receipts;
    };

    enum class RetainedSliceResult
    {
        More,
        Done,
        StoryMissing,
        Expired,
        WaitForPause
    };

    // Only tests count visits, override the slice limits or observe slices.
    template <bool count_visits,
              std::size_t slice_events = kFilteredRangeSliceEvents,
              std::chrono::milliseconds::rep slice_time_ms = kFilteredRangeSliceTime.count(),
              typename BetweenSlices = std::nullptr_t,
              typename ObserveSlice = std::nullptr_t>
    std::optional<HotRangeResponse> fetchRangeImpl(StoryId const& story_id,
                                                   uint64_t start,
                                                   uint64_t end,
                                                   std::size_t max_events,
                                                   TailPosition const& start_after,
                                                   EventPredicate const& predicate,
                                                   FilteredRangeBudget const& budget = {},
                                                   std::size_t* entries_visited = nullptr,
                                                   BetweenSlices between_slices = nullptr,
                                                   ObserveSlice observe_slice = nullptr)
    {
        HotRangeResponse response;
        std::optional<EventSequence> after;
        if(start_after.has_id)
        {
            after.emplace(start_after.time, start_after.client_id, start_after.index);
        }
        if(predicate.empty())
        {
            fetchRangeSlice<false, count_visits, 0>(story_id,
                                                    start,
                                                    end,
                                                    max_events,
                                                    after,
                                                    predicate,
                                                    response,
                                                    entries_visited);
            return response;
        }
        for(;;)
        {
            if(!pauseBeforeFilteredSlice(lastRetainedSliceEnd, budget))
            {
                return std::nullopt;
            }
            auto const result = fetchRangeSlice<true, count_visits, slice_events, slice_time_ms>(story_id,
                                                                                                 start,
                                                                                                 end,
                                                                                                 max_events,
                                                                                                 after,
                                                                                                 predicate,
                                                                                                 response,
                                                                                                 entries_visited,
                                                                                                 budget,
                                                                                                 observe_slice);
            if(result == RetainedSliceResult::Expired)
            {
                return std::nullopt;
            }
            if(result == RetainedSliceResult::WaitForPause)
            {
                continue;
            }
            if(result == RetainedSliceResult::StoryMissing || result == RetainedSliceResult::Done)
            {
                break;
            }
            if constexpr(!std::is_same_v<BetweenSlices, std::nullptr_t>)
            {
                between_slices();
            }
        }
        if(budget.expired())
        {
            return std::nullopt;
        }
        return response;
    }

    template <bool filtered,
              bool count_visits,
              std::size_t slice_events,
              std::chrono::milliseconds::rep slice_time_ms = kFilteredRangeSliceTime.count(),
              typename ObserveSlice = std::nullptr_t>
    RetainedSliceResult fetchRangeSlice(StoryId const& story_id,
                                        uint64_t start,
                                        uint64_t end,
                                        std::size_t max_events,
                                        std::optional<EventSequence>& after,
                                        EventPredicate const& predicate,
                                        HotRangeResponse& response,
                                        std::size_t* entries_visited,
                                        FilteredRangeBudget const& budget = {},
                                        ObserveSlice observe_slice = nullptr)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        if constexpr(filtered)
        {
            if(budget.expired())
            {
                return RetainedSliceResult::Expired;
            }
            // Another reader may have finished a slice while we waited for tailMutex.
            // Release the lock and give writers the rest of the pause.
            if(RangeClock::now() < nextSliceTime(lastRetainedSliceEnd))
            {
                return RetainedSliceResult::WaitForPause;
            }
        }
        // Recording again under the same name creates no retention entry until a
        // chunk seals or a watermark arrives. A slice that sees the gap clears the reply.
        auto story_it = storyRetention.find(story_id);
        if(story_it == storyRetention.end())
        {
            response = HotRangeResponse{};
            return RetainedSliceResult::StoryMissing;
        }
        if constexpr(!std::is_same_v<ObserveSlice, std::nullptr_t>)
        {
            observe_slice(true);
        }
        auto const result = scanRetainedSlice<filtered, count_visits, slice_events, slice_time_ms>(story_it->second,
                                                                                                   start,
                                                                                                   end,
                                                                                                   max_events,
                                                                                                   after,
                                                                                                   predicate,
                                                                                                   response,
                                                                                                   entries_visited);
        if constexpr(!std::is_same_v<ObserveSlice, std::nullptr_t>)
        {
            observe_slice(false);
        }
        if constexpr(filtered)
        {
            lastRetainedSliceEnd.store(RangeClock::now(), std::memory_order_relaxed);
        }
        return result;
    }

    // A slice processes all copies of an identity together so the choice of
    // payload and its archive classification cannot change at a slice boundary.
    template <bool filtered, bool count_visits, std::size_t slice_events, std::chrono::milliseconds::rep slice_time_ms>
    RetainedSliceResult scanRetainedSlice(StoryRetention& story,
                                          uint64_t start,
                                          uint64_t end,
                                          std::size_t max_events,
                                          std::optional<EventSequence>& after,
                                          EventPredicate const& predicate,
                                          HotRangeResponse& response,
                                          std::size_t* entries_visited)
    {
        struct Cursor
        {
            std::map<EventSequence, LogEvent>::const_iterator current;
            std::map<EventSequence, LogEvent>::const_iterator end;
            std::size_t chunk_order;
            bool acknowledged;
        };
        auto later = [](Cursor const& left, Cursor const& right)
        { return std::tie(left.current->first, left.chunk_order) > std::tie(right.current->first, right.chunk_order); };

        // A chunk may have been freed between slices. The archive read uses
        // this watermark to cover what the keeper no longer has.
        response.known_W = story.known_w;
        response.hot_floor = UINT64_MAX;
        auto const now = std::chrono::steady_clock::now();
        std::vector<Cursor> cursors;
        cursors.reserve(story.chunks.size());
        std::vector<StoryChunk const*> archived_prefix_chunks;
        for(auto& [chunk, state]: story.chunks)
        {
            bool const acknowledged = visibleInArchive(story, state, now);
            if(chunk->empty())
            {
                continue;
            }
            uint64_t const first_time = chunk->firstEventTime();
            response.hot_floor = std::min(response.hot_floor, first_time);
            if(acknowledged && first_time < response.known_W)
            {
                archived_prefix_chunks.push_back(chunk);
            }
            uint64_t const seek_time = acknowledged ? std::max(start, response.known_W) : start;
            auto const first = after && std::get<0>(*after) >= seek_time ? chunk->upper_bound(*after)
                                                                         : chunk->lower_bound(seek_time);
            if(first != chunk->end() && first->second.time() < end)
            {
                // Rank the cursors so the first chunk in traversal order
                // supplies the payload for duplicate keys.
                cursors.push_back({first, chunk->end(), cursors.size(), acknowledged});
            }
        }

        std::priority_queue<Cursor, std::vector<Cursor>, decltype(later)> next(later, std::move(cursors));
        [[maybe_unused]] FilteredRangeSliceClock slice_clock;
        if constexpr(slice_events > 0)
        {
            slice_clock.deadline = RangeClock::now() + std::chrono::milliseconds{slice_time_ms};
        }
        std::size_t served = response.events.size() + response.unconfirmed_events.size();
        [[maybe_unused]] std::size_t visited = 0;
        [[maybe_unused]] EventSequence const* last = nullptr;
        while(!next.empty())
        {
            if constexpr(slice_events > 0)
            {
                if(visited >= slice_events || slice_clock.expired(visited))
                {
                    after = *last;
                    return RetainedSliceResult::More;
                }
            }
            auto const& first = *next.top().current;
            auto const& identity = first.first;
            auto const& event = first.second;
            bool acknowledged = false;
            do {
                auto cursor = next.top();
                next.pop();
                if constexpr(count_visits)
                {
                    ++*entries_visited;
                }
                if constexpr(slice_events > 0)
                {
                    ++visited;
                }
                acknowledged = acknowledged || cursor.acknowledged;
                ++cursor.current;
                if(cursor.current != cursor.end && cursor.current->second.time() < end)
                {
                    next.push(cursor);
                }
            } while(!next.empty() && next.top().current->first == identity);

            if constexpr(slice_events > 0)
            {
                last = &identity;
            }
            if constexpr(filtered)
            {
                if(!predicate.matches(identity, event.fieldsBlock))
                {
                    continue;
                }
            }
            // The heap skipped archived entries below W, but a copy there
            // still rules out serving this identity as unconfirmed.
            if(event.time() < response.known_W &&
               std::any_of(archived_prefix_chunks.begin(),
                           archived_prefix_chunks.end(),
                           [&identity](StoryChunk const* chunk) { return chunk->findEvent(identity) != nullptr; }))
            {
                continue;
            }
            if(served >= max_events)
            {
                response.truncated = true;
                break;
            }
            auto& events = acknowledged ? response.events : response.unconfirmed_events;
            events.push_back(event);
            ++served;
        }
        return RetainedSliceResult::Done;
    }

    static std::size_t approxChunkBytes(StoryChunk const* chunk)
    {
        std::size_t bytes = 0;
        for(auto it = chunk->begin(); it != chunk->end(); ++it)
        {
            auto const& event = it->second;
            bytes += event.logRecord.size() + event.fieldsBlock.size() + 64; // payload + per-event bookkeeping estimate
        }
        return bytes;
    }

    // Takes a chunk's bytes out of unconfirmedBytes, once: when it is first
    // confirmed written, or when it goes without that (caller holds tailMutex).
    void forgetUnconfirmed(ChunkState const& state)
    {
        unconfirmedBytes -= (state.approx_bytes < unconfirmedBytes) ? state.approx_bytes : unconfirmedBytes;
    }

    // The grapher has acked the chunk, settled its receipt, and W covers it.
    static bool confirmedWritten(StoryRetention const& story, StoryChunk const* chunk, ChunkState const& state)
    {
        return state.shipped && receiptSettled(story, state) && chunk->getEndTime() <= story.known_w;
    }

    std::size_t unconfirmedChunkCount() const
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        std::size_t count = 0;
        for(auto const& story_entry: storyRetention)
        {
            for(auto const& chunk_entry: story_entry.second.chunks)
            {
                if(!confirmedWritten(story_entry.second, chunk_entry.first, chunk_entry.second))
                {
                    ++count;
                }
            }
        }
        return count;
    }

    // A grapher lists every receipt still pending in every report, never moves
    // one back to pending, and never reuses a number, so reports from one
    // grapher instance combine in any order: a receipt is written once any
    // report says so. A report from another instance replaces the view, since
    // that instance numbers its receipts afresh.
    static void mergeReceipts(StoryRetention& story, StoryWatermarkReport const& report)
    {
        std::set<uint64_t> const reported_pending(report.pending_receipts.begin(), report.pending_receipts.end());
        if(report.grapher_instance != story.report_instance)
        {
            story.report_instance = report.grapher_instance;
            story.highest_receipt = report.highest_receipt;
            story.pending_receipts = reported_pending;
            return;
        }
        std::set<uint64_t> pending;
        for(uint64_t const receipt: story.pending_receipts)
        {
            // pending in the view, unless the report covers it and does not list it
            if(receipt > report.highest_receipt || reported_pending.count(receipt) != 0)
            {
                pending.insert(receipt);
            }
        }
        for(uint64_t const receipt: reported_pending)
        {
            // pending in the report, unless the view already covers it as written
            if(receipt > story.highest_receipt)
            {
                pending.insert(receipt);
            }
        }
        story.highest_receipt = std::max(story.highest_receipt, report.highest_receipt);
        story.pending_receipts = std::move(pending);
    }

    // A chunk shipped without a receipt (no grapher on the path) is settled by
    // its ack. Otherwise the story's receipt view has to come from the same
    // grapher instance, reach the receipt, and not list it as pending.
    static bool receiptSettled(StoryRetention const& story, ChunkState const& state)
    {
        return state.receipt == 0 ||
               (state.receipt_instance == story.report_instance && state.receipt <= story.highest_receipt &&
                story.pending_receipts.count(state.receipt) == 0);
    }

    // Whether a player can be expected to find the chunk in the archive: it is
    // shipped under a settled receipt, and the keeper first saw it so at least
    // archiveVisibilityDelay ago. Records that first sighting (caller holds
    // tailMutex).
    bool
    visibleInArchive(StoryRetention const& story, ChunkState& state, std::chrono::steady_clock::time_point now) const
    {
        if(!state.shipped || !receiptSettled(story, state))
        {
            return false;
        }
        if(!state.written)
        {
            state.written = true;
            state.written_at = now;
        }
        return now - state.written_at >= archiveVisibilityDelay;
    }

    // THE free condition, called from every mutating path and from
    // freeDurableChunks (caller holds tailMutex). Frees the chunk and erases
    // its state when it is visible in the archive, covered by the known
    // watermark, tail-released, and not queued. Returns the iterator following
    // the (possibly erased) entry.
    //
    // Also where the WAL learns that a chunk is confirmed written, the first
    // time it is, whether or not the chunk can go yet: a confirmed chunk can
    // stay indexed for tail reads long after, and waiting for the free would
    // tie the WAL's size to tail_capacity. Every chunk this frees has been
    // confirmed, so the WAL hears of it before the free.
    std::unordered_map<StoryChunk*, ChunkState>::iterator
    maybeFreeChunk(StoryRetention& story, std::unordered_map<StoryChunk*, ChunkState>::iterator chunk_iter)
    {
        StoryChunk* chunk = chunk_iter->first;
        ChunkState& state = chunk_iter->second;
        // checked first, so the sighting is recorded whatever else keeps the chunk
        bool const visible = visibleInArchive(story, state, std::chrono::steady_clock::now());
        if(!state.wal_released && confirmedWritten(story, chunk, state))
        {
            state.wal_released = true;
            forgetUnconfirmed(state);
            if(walObserver != nullptr)
            {
                walObserver->chunkWritten(chunk->getStoryId(), *chunk);
            }
        }
        if(!visible || state.in_queue || state.indexed_count != 0 || chunk->getEndTime() > story.known_w)
        {
            return ++chunk_iter;
        }
        LOG_INFO("[KeeperChunkRetentionStore] freeing StoryId={} chunk {}-{} eventCount {} (W={} covers it)",
                 chunk->getStoryId(),
                 chunk->getStartTime(),
                 chunk->getEndTime(),
                 chunk->getEventCount(),
                 story.known_w);
        retainedBytes -= (state.approx_bytes < retainedBytes) ? state.approx_bytes : retainedBytes;
        if(!state.wal_released)
        {
            forgetUnconfirmed(state);
        }
        auto next = story.chunks.erase(chunk_iter);
        delete chunk;
        return next;
    }

    // The grapher destroyed the story (kStoryDroppedWatermark): its archive
    // files are gone and every chunk sent from now on is refused, so no receipt
    // of this story will ever settle and no watermark will ever cover it.
    // Holding on would keep these chunks for the life of the process, which is
    // the one case where a keeper frees a chunk that was never written.
    //
    // A chunk sitting in the extraction queue is left alone — the queue owns
    // that pointer until a drain callback returns it, and the callback finds no
    // story and disposes of it (markShipped/markSendFailed both handle an
    // untracked chunk). The story entry goes too, so an acquisition of the same
    // name later starts from a zero watermark instead of inheriting this one.
    // Caller holds tailMutex.
    void dropStory(StoryId const& story_id)
    {
        // Remembered first: the drop routinely arrives before this keeper has
        // sealed the story's last chunks (its pipeline outlives the destroy),
        // and that is the case where there is nothing here to free yet and
        // everything still to come. ingestSealedChunk drops those.
        droppedStories[story_id] = std::chrono::steady_clock::now();
        // the WAL drops every copy it holds of the story, including events
        // still unsealed here
        if(walObserver != nullptr)
        {
            walObserver->storyDropped(story_id);
        }
        auto story_it = storyRetention.find(story_id);
        if(story_it == storyRetention.end())
        {
            return;
        }
        StoryRetention& story = story_it->second;
        story.index.clear();
        std::size_t freed = 0;
        std::size_t handed_over = 0;
        for(auto chunk_iter = story.chunks.begin(); chunk_iter != story.chunks.end();)
        {
            StoryChunk* chunk = chunk_iter->first;
            ChunkState const& state = chunk_iter->second;
            // for a queued chunk too: its state, the only record of its bytes,
            // goes with the story, and the drain callback only deletes the pointer
            retainedBytes -= (state.approx_bytes < retainedBytes) ? state.approx_bytes : retainedBytes;
            if(!state.wal_released)
            {
                forgetUnconfirmed(state);
            }
            if(state.in_queue)
            {
                ++handed_over;
                chunk_iter = story.chunks.erase(chunk_iter);
                continue;
            }
            chunk_iter = story.chunks.erase(chunk_iter);
            delete chunk;
            ++freed;
        }
        storyRetention.erase(story_it);
        LOG_INFO("[KeeperChunkRetentionStore] StoryId={} was destroyed on the grapher; freed {} retained chunk(s), "
                 "{} left to the extraction queue",
                 story_id,
                 freed,
                 handed_over);
    }

public:
    // The keeper is recording this story again, so the id belongs to a new
    // story: whatever the last drop said about the old one no longer applies.
    // Called from KeeperDataStore::startStoryRecording, the one signal a keeper
    // gets that an id is in use again.
    void clearDroppedStory(StoryId const& story_id)
    {
        std::lock_guard<std::mutex> lock(tailMutex);
        droppedStories.erase(story_id);
    }

private:
    // Whether the grapher has told us this story is destroyed recently enough
    // that chunks of it may still be sealing. Prunes what has aged out.
    // Caller holds tailMutex.
    bool storyWasDropped(StoryId const& story_id)
    {
        auto const now = std::chrono::steady_clock::now();
        for(auto iter = droppedStories.begin(); iter != droppedStories.end();)
        {
            iter = (now - iter->second >= droppedStoryTtl) ? droppedStories.erase(iter) : ++iter;
        }
        return droppedStories.find(story_id) != droppedStories.end();
    }

    // Evict oldest events until the tail is within capacity. Eviction only
    // trims the read index; the chunk itself is freed solely by the free
    // condition above.
    void enforceCapacity(StoryRetention& story)
    {
        while(story.index.size() > tailCapacity)
        {
            auto oldest = story.index.begin();
            StoryChunk* chunk = oldest->second;
            story.index.erase(oldest);
            auto chunk_it = story.chunks.find(chunk);
            if(chunk_it != story.chunks.end() && chunk_it->second.indexed_count > 0)
            {
                if(--chunk_it->second.indexed_count == 0)
                {
                    maybeFreeChunk(story, chunk_it);
                }
            }
        }
    }

    // WARN once per crossing of the retention cap; never drops data.
    void warnOnCapCrossing()
    {
        if(retentionCapBytes == 0)
        {
            return;
        }
        if(retainedBytes > retentionCapBytes && !capWarned)
        {
            capWarned = true;
            LOG_WARNING("[KeeperChunkRetentionStore] retained ~{} MB exceeds retention_cap_mb={} — the grapher's "
                        "persisted watermark is lagging (outage?); retaining anyway, data is never dropped",
                        retainedBytes / (1024 * 1024),
                        retentionCapBytes / (1024 * 1024));
        }
        else if(retainedBytes <= retentionCapBytes)
        {
            capWarned = false;
        }
    }

    // The active (unsealed) half of the tail, served by the story's live pipeline.
    // Holds activeSourcesMutex across the call so the pipeline cannot be unregistered
    // and freed while its timeline is being walked. Takes no other lock, so the
    // pipeline's own mutex is only ever acquired with tailMutex released.
    std::vector<EventSequence> getActiveTailSequences(StoryId const& story_id, std::size_t n)
    {
        std::lock_guard<std::mutex> lock(activeSourcesMutex);
        auto src_it = activeSources.find(story_id);
        if(src_it == activeSources.end())
        {
            return {};
        }
        return src_it->second->activeTailSequences(n);
    }

    std::optional<std::vector<LogEvent>> getActiveRange(StoryId const& story_id,
                                                        uint64_t start,
                                                        uint64_t end,
                                                        std::size_t max,
                                                        EventPredicate const& predicate,
                                                        FilteredRangeBudget const& budget = {})
    {
        ActiveRangeScan scan;
        scan.budget = budget;
        bool const filtered = !predicate.empty();
        for(;;)
        {
            if(filtered && !pauseBeforeFilteredSlice(lastOpenSliceEnd, budget))
            {
                return std::nullopt;
            }
            // Keep the pipeline alive for this slice. If it unregisters
            // before the next slice, it has already sealed its remaining
            // chunks into retention, which the caller will scan next.
            std::lock_guard<std::mutex> lock(activeSourcesMutex);
            if(filtered && budget.expired())
            {
                return std::nullopt;
            }
            auto src_it = activeSources.find(story_id);
            if(src_it == activeSources.end())
            {
                return std::move(scan.events);
            }
            if(!filtered)
            {
                return src_it->second->activeRange(start, end, max, predicate);
            }
            // A scan can pass the pause and then queue behind another slice.
            // Check again so a writer has time to take sequencingMutex.
            if(RangeClock::now() < nextSliceTime(lastOpenSliceEnd))
            {
                continue;
            }
            bool const done = src_it->second->activeRangeSlice(start, end, max, scan, predicate);
            if(scan.expired_before_slice)
            {
                return std::nullopt;
            }
            // sequencingMutex is free. Record the end before the next scan takes activeSourcesMutex.
            lastOpenSliceEnd.store(RangeClock::now(), std::memory_order_relaxed);
            if(done)
            {
                return std::move(scan.events);
            }
        }
    }

    StoryChunkExtractionQueue& theExtractionQueue;
    std::size_t tailCapacity;
    std::size_t retentionCapBytes;
    std::size_t retainedBytes = 0;
    std::size_t unconfirmedBytes = 0; // retainedBytes of chunks not yet wal_released
    bool capWarned = false;
    bool liveTailRead = false;
    // how long after the keeper learns a chunk is written a player may still
    // not see its archive file
    std::chrono::milliseconds archiveVisibilityDelay;
    // how long a destroyed story is remembered, covering the chunks of it that
    // are still sealing here; cleared early when the id is recorded again
    std::chrono::milliseconds droppedStoryTtl;
    // Published under tailMutex and read outside it while retained scans pause.
    SliceEnd lastRetainedSliceEnd{RangeClock::time_point::min()};
    std::unordered_map<StoryId, std::chrono::steady_clock::time_point> droppedStories;
    // set once before the services start, so read without a lock
    WalObserver* walObserver = nullptr;
    mutable std::mutex tailMutex;
    std::unordered_map<StoryId, StoryRetention> storyRetention;

    // Guarded independently of tailMutex; see the lock-order note on getTailSequences.
    std::mutex activeSourcesMutex;
    SliceEnd lastOpenSliceEnd{RangeClock::time_point::min()};
    std::unordered_map<StoryId, ActiveTailSource*> activeSources;
};

} // namespace chronolog

#endif
