// Unit tests for KeeperChunkRetentionStore: the keeper-side owner of every
// sealed StoryChunk. A sealed chunk is indexed into the per-story last-N tail
// (backing the client playback() tail-read path) AND immediately stashed to the
// extraction queue (ship-on-seal). The store frees a chunk only when the single
// free condition holds:
//
//   shipped (grapher acked)  AND  endTime <= known W  AND  tail released
//   AND the chunk pointer is not sitting in the extraction queue
//
// These tests exercise the store in isolation (no network/daemons): build
// sealed StoryChunks, hand them to the store, drive the drain callbacks
// (markShipped/markSendFailed), watermark reports (confirmPersisted), stall
// re-sends (requeueStalled), and the tail queries.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <chrono_monitor.h>
#include <EventFields.h>
#include <StoryChunk.h>
#include <TailPosition.h>

#include <KeeperChunkRetentionStore.h>
#include <HotRangeSplit.h>
#include <ReplayEventMerge.h>
#include <StoryChunkExtractionQueue.h>
#include <WalObserver.h>

namespace chl = chronolog;

TEST(FilteredRangeSliceClock, ChecksAfterEvery64Visits)
{
    using Clock = std::chrono::steady_clock;
    chl::FilteredRangeSliceClock elapsed;
    elapsed.deadline = Clock::time_point::min();
    chl::FilteredRangeSliceClock pending;
    pending.deadline = Clock::time_point::max();

    for(std::size_t visited: {0, 63, 64, 65, 127, 128})
    {
        SCOPED_TRACE(visited);
        EXPECT_EQ(elapsed.expired(visited), visited == 64 || visited == 128);
        EXPECT_FALSE(pending.expired(visited));
    }
}

// The store and StoryChunkExtractionQueue use the chrono logger; initialize
// it once (errors only) so the LOG_* macros are safe during these tests.
static void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "retention_store_test_logger");
        done = true;
    }
}

// Build a sealed chunk for `sid` spanning [start,end) with `count` events at
// times first_time, first_time+1, ... (clientId=client, index=0..count-1,
// record = "<tag>#<i>"). Ownership passes to whoever ingests it.
static chl::StoryChunk* makeChunk(chl::StoryId sid,
                                  uint64_t start,
                                  uint64_t end,
                                  uint64_t first_time,
                                  int count,
                                  chl::ClientId client,
                                  std::string const& tag)
{
    auto* chunk = new chl::StoryChunk("chron", "story", sid, start, end, 64);
    for(int i = 0; i < count; i++)
    {
        chl::LogEvent ev(sid, first_time + (uint64_t)i, client, (chl::chrono_index)i, tag + "#" + std::to_string(i));
        chunk->insertEvent(ev);
    }
    return chunk;
}

// Simulate one full drain iteration for the oldest stashed chunk: eject the
// pointer from the queue and deliver the transfer outcome to the store.
static chl::StoryChunk*
drainOne(chl::StoryChunkExtractionQueue& q, chl::KeeperChunkRetentionStore& store, bool transfer_ok)
{
    chl::StoryChunk* chunk = q.ejectStoryChunk();
    if(chunk == nullptr)
    {
        return nullptr;
    }
    if(transfer_ok)
    {
        store.markShipped(chunk);
    }
    else
    {
        store.markSendFailed(chunk);
    }
    return chunk;
}

class OpenRangeSource: public chl::ActiveTailSource
{
public:
    std::vector<chl::EventSequence> activeTailSequences(std::size_t) override { return {}; }
    bool findActiveEvent(chl::EventSequence const&, chl::LogEvent&) override { return false; }

    std::vector<chl::LogEvent>
    activeRange(uint64_t start, uint64_t end, std::size_t max, chl::EventPredicate const&) override
    {
        std::vector<chl::LogEvent> result;
        for(auto const& event: events)
        {
            if(result.size() == max)
            {
                break;
            }
            if(start <= event.time() && event.time() < end)
            {
                result.push_back(event);
            }
        }
        if(after_copy)
        {
            after_copy();
        }
        return result;
    }

    std::vector<chl::LogEvent> events;
    std::function<void()> after_copy;
    std::function<void(bool)> after_slice;

    bool activeRangeSlice(uint64_t start,
                          uint64_t end,
                          std::size_t max,
                          chl::ActiveRangeScan& scan,
                          chl::EventPredicate const& predicate) override
    {
        auto const next = std::find_if(events.begin(),
                                       events.end(),
                                       [&](chl::LogEvent const& event)
                                       {
                                           chl::EventSequence const key{event.time(), event.clientId, event.index()};
                                           return event.time() >= start && event.time() < end &&
                                                  (!scan.after || key > *scan.after);
                                       });
        bool finished = true;
        if(next != events.end())
        {
            scan.after.emplace(next->time(), next->clientId, next->index());
            if(predicate.matches(*scan.after, next->fieldsBlock))
            {
                scan.events.push_back(*next);
            }
            finished = scan.events.size() == max || std::next(next) == events.end();
        }
        if(after_slice)
        {
            after_slice(finished);
        }
        return finished;
    }
};

TEST(KeeperChunkRetentionStore, OpenSlicesAndRetentionKeepEachSealedMatchOnce)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    OpenRangeSource source;
    chl::KeeperChunkRetentionStore store(queue, 0, 0, true);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    chl::LogEvent const first{story, 12, 1, 0, "first match", block};
    chl::LogEvent const second{story, 22, 1, 0, "second match", block};
    chl::LogEvent const last{story, 32, 1, 0, "last match", block};
    source.events = {{story, 11, 1, 0, "nonmatch"}, first, second, last};
    auto seal = [&](chl::LogEvent const& event)
    {
        auto* chunk = new chl::StoryChunk("chron", "story", story, event.time(), event.time() + 1);
        ASSERT_EQ(chunk->insertEvent(event), 1);
        store.ingestSealedChunk(story, chunk);
    };
    unsigned slices = 0;
    source.after_slice = [&](bool finished)
    {
        if(++slices == 1)
        {
            seal(first);
            source.events.erase(source.events.begin() + 1);
        }
        if(finished)
        {
            seal(last);
            source.events.clear();
        }
    };
    store.registerActiveSource(story, &source);
    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    auto const reply = store.fetchRange(story, 10, 40, 3, {}, true, predicate);
    EXPECT_EQ(slices, 3u);
    EXPECT_TRUE(reply.events.empty());
    EXPECT_EQ(reply.unconfirmed_events, (std::vector<chl::LogEvent>{first, second, last}));
    EXPECT_FALSE(reply.truncated);
}

TEST(KeeperChunkRetentionStore, OpenRangeKeepsOneCopyOfEventsSealedDuringFetch)
{
    ensureLogger();
    chl::StoryId const story = 42;
    chl::StoryChunkExtractionQueue queue;
    OpenRangeSource source;
    chl::KeeperChunkRetentionStore store(queue, 100, 0, true);
    source.events = {{story, 12, 1, 0, "open"}, {story, 22, 2, 0, "open"}};
    source.after_copy = [&]
    {
        store.ingestSealedChunk(story, makeChunk(story, 10, 20, 12, 1, 1, "confirmed"));
        ASSERT_NE(drainOne(queue, store, true), nullptr);
        store.ingestSealedChunk(story, makeChunk(story, 20, 30, 22, 1, 2, "unconfirmed"));
        source.events.clear();
    };
    store.registerActiveSource(story, &source);

    auto const reply = store.fetchRange(story, 10, 30, 2, {}, true);
    ASSERT_EQ(reply.events.size(), 1u);
    EXPECT_EQ(reply.events.front().getRecord(), "confirmed#0");
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().getRecord(), "unconfirmed#0");
    EXPECT_FALSE(reply.truncated);
}

TEST(KeeperChunkRetentionStore, OpenRangeKeepsItsCopyWhenTheEventReachesTheArchive)
{
    ensureLogger();
    chl::StoryId const story = 42;
    uint64_t const watermark = 21;
    chl::LogEvent const event{story, 12, 1, 0, "open"};
    for(bool free_chunk: {false, true})
    {
        SCOPED_TRACE(free_chunk);
        chl::StoryChunkExtractionQueue queue;
        OpenRangeSource source;
        chl::KeeperChunkRetentionStore store(queue, 100, 0, true);
        source.events = {event};
        source.after_copy = [&]
        {
            store.ingestSealedChunk(story, makeChunk(story, 10, 20, 12, 1, 1, "retained"));
            ASSERT_NE(drainOne(queue, store, true), nullptr);
            store.confirmPersisted(story, watermark);
            if(free_chunk)
            {
                store.releaseStoryTail(story);
            }
            EXPECT_EQ(store.retainedChunkCount(story), free_chunk ? 0u : 1u);
            source.events.clear();
        };
        store.registerActiveSource(story, &source);

        auto const reply = store.fetchRange(story, 10, 20, 4, {}, true);
        EXPECT_EQ(reply.known_W, watermark);
        EXPECT_TRUE(reply.events.empty());
        ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
        EXPECT_EQ(reply.unconfirmed_events.front(), event);
        EXPECT_EQ(reply.unconfirmed_events.front().getRecord(), "open");
        EXPECT_FALSE(reply.truncated);

        auto const archived = store.fetchRange(story, 10, 20, 4);
        EXPECT_TRUE(archived.events.empty());
        EXPECT_TRUE(archived.unconfirmed_events.empty());
    }
}

TEST(KeeperChunkRetentionStore, OpenRangeAndRetentionShareAChronologicalCap)
{
    ensureLogger();
    chl::StoryId const story = 42;
    chl::StoryChunkExtractionQueue queue;
    OpenRangeSource source;
    chl::KeeperChunkRetentionStore store(queue, 100, 0, true);
    store.ingestSealedChunk(story, makeChunk(story, 10, 20, 15, 1, 1, "confirmed"));
    ASSERT_NE(drainOne(queue, store, true), nullptr);
    store.ingestSealedChunk(story, makeChunk(story, 10, 20, 12, 1, 2, "unconfirmed"));
    chl::LogEvent const open_first{story, 11, 1, 0, "first"};
    chl::LogEvent const open_middle{story, 13, 1, 0, "middle"};
    chl::LogEvent const open_last{story, 20, 1, 0, "last"};
    source.events = {open_first, open_middle, open_last};
    store.registerActiveSource(story, &source);

    auto const zero = store.fetchRange(story, 10, 30, 0, {}, true);
    EXPECT_TRUE(zero.truncated);
    EXPECT_TRUE(zero.events.empty());
    EXPECT_TRUE(zero.unconfirmed_events.empty());

    auto const prefix = store.fetchRange(story, 10, 30, 3, {}, true);
    EXPECT_TRUE(prefix.truncated);
    EXPECT_TRUE(prefix.events.empty());
    EXPECT_EQ(prefix.unconfirmed_events,
              (std::vector<chl::LogEvent>{open_first, {story, 12, 2, 0, "unconfirmed#0"}, open_middle}));

    auto const full = store.fetchRange(story, 10, 30, 5, {}, true);
    EXPECT_FALSE(full.truncated);
    EXPECT_EQ(full.events, (std::vector<chl::LogEvent>{{story, 15, 1, 0, "confirmed#0"}}));
    EXPECT_EQ(full.unconfirmed_events,
              (std::vector<chl::LogEvent>{open_first, {story, 12, 2, 0, "unconfirmed#0"}, open_middle, open_last}));

    auto const open_only = store.fetchRange(story, 20, 30, 0, {}, true);
    EXPECT_TRUE(open_only.truncated);
    EXPECT_TRUE(open_only.events.empty());
    EXPECT_TRUE(open_only.unconfirmed_events.empty());
}

// ---- empty / degenerate queries -------------------------------------------

TEST(KeeperChunkRetentionStore, EmptyStoreReturnsNothing)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);

    EXPECT_TRUE(store.getTailSequences(42, 10).empty());
    EXPECT_TRUE(store.getTailEvents(42, {chl::EventSequence{1, 1, 1}}).empty());
    EXPECT_EQ(store.retainedChunkCount(42), 0u);
    EXPECT_EQ(store.knownPersisted(42), 0u);
}

TEST(KeeperChunkRetentionStore, NRequestZeroReturnsEmpty)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 1100, 1000, 5, 1, "A"));

    EXPECT_TRUE(store.getTailSequences(sid, 0).empty());
}

TEST(KeeperChunkRetentionStore, EmptyChunkIngestIsNoOp)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, new chl::StoryChunk("c", "s", sid, 1000, 1100, 64));

    EXPECT_TRUE(store.getTailSequences(sid, 10).empty());
    EXPECT_EQ(q.size(), 0);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// ---- ship-on-seal ----------------------------------------------------------

TEST(KeeperChunkRetentionStore, IngestStashesChunkToExtractionQueueOnSeal)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    auto* chunk = makeChunk(sid, 1000, 1100, 1000, 5, 1, "A");
    store.ingestSealedChunk(sid, chunk);

    ASSERT_EQ(q.size(), 1);
    EXPECT_EQ(q.ejectStoryChunk(), chunk); // same pointer, non-owning
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    store.markSendFailed(chunk); // close the drain protocol so nothing dangles
}

// ---- tail queries (unchanged semantics) ------------------------------------

TEST(KeeperChunkRetentionStore, SingleChunkReturnsNewestNAscending)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 1100, 1000, 10, 1, "A"));

    auto last3 = store.getTailSequences(sid, 3);
    ASSERT_EQ(last3.size(), 3u);
    EXPECT_EQ(std::get<0>(last3[0]), 1007u); // newest 3 == times 1007,1008,1009
    EXPECT_EQ(std::get<0>(last3[1]), 1008u);
    EXPECT_EQ(std::get<0>(last3[2]), 1009u);
    EXPECT_LT(last3[0], last3[1]); // ascending
    EXPECT_LT(last3[1], last3[2]);
}

TEST(KeeperChunkRetentionStore, NRequestExceedsAvailableReturnsAll)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 1100, 1000, 5, 1, "A"));

    EXPECT_EQ(store.getTailSequences(sid, 1000).size(), 5u);
}

TEST(KeeperChunkRetentionStore, GetTailEventsReturnsCorrectPayloads)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 1100, 1000, 10, 1, "A"));

    auto seqs = store.getTailSequences(sid, 3);
    auto evs = store.getTailEvents(sid, seqs);
    ASSERT_EQ(evs.size(), 3u);
    EXPECT_EQ(evs[0].time(), 1007u);
    EXPECT_EQ(evs[0].getRecord(), "A#7");
    EXPECT_EQ(evs[2].time(), 1009u);
    EXPECT_EQ(evs[2].getRecord(), "A#9");
}

TEST(KeeperChunkRetentionStore, GetTailEventsSkipsUnknownSequences)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 1100, 1000, 5, 1, "A"));

    std::vector<chl::EventSequence> asks = {chl::EventSequence{1002, 1, 2},
                                            chl::EventSequence{9999, 9, 9}, // unknown
                                            chl::EventSequence{1004, 1, 4}};
    auto evs = store.getTailEvents(sid, asks);
    ASSERT_EQ(evs.size(), 2u);
    EXPECT_EQ(evs[0].getRecord(), "A#2");
    EXPECT_EQ(evs[1].getRecord(), "A#4");
}

TEST(KeeperChunkRetentionStore, MultipleChunksFormGlobalSortedTailAcrossBoundary)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 1000, 2000, 1000, 5, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 2000, 3000, 2000, 5, 2, "B"));

    auto last3 = store.getTailSequences(sid, 3);
    ASSERT_EQ(last3.size(), 3u);
    EXPECT_EQ(std::get<0>(last3[0]), 2002u);
    EXPECT_EQ(std::get<0>(last3[2]), 2004u);

    auto last7 = store.getTailSequences(sid, 7);
    ASSERT_EQ(last7.size(), 7u);
    EXPECT_EQ(std::get<0>(last7.front()), 1003u);
    EXPECT_EQ(std::get<0>(last7.back()), 2004u);

    auto evs = store.getTailEvents(sid, last7);
    ASSERT_EQ(evs.size(), 7u);
    EXPECT_EQ(evs.front().getRecord(), "A#3");
    EXPECT_EQ(evs.back().getRecord(), "B#4");
}

TEST(KeeperChunkRetentionStore, StoriesAreIsolated)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId s1 = 1, s2 = 2;
    store.ingestSealedChunk(s1, makeChunk(s1, 1000, 2000, 1000, 4, 1, "S1"));
    store.ingestSealedChunk(s2, makeChunk(s2, 1000, 2000, 1000, 6, 2, "S2"));

    EXPECT_EQ(store.getTailSequences(s1, 100).size(), 4u);
    EXPECT_EQ(store.getTailSequences(s2, 100).size(), 6u);

    auto e1 = store.getTailEvents(s1, {chl::EventSequence{1003, 1, 3}});
    ASSERT_EQ(e1.size(), 1u);
    EXPECT_EQ(e1[0].getRecord(), "S1#3");
}

// ---- tail capacity: eviction no longer frees or re-stashes -----------------

TEST(KeeperChunkRetentionStore, CapacityEvictionKeepsChunkRetainedUntilDurable)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10); // capacity: 10 events
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A")); // fills the tail
    EXPECT_EQ(q.size(), 1);                                                  // ship-on-seal
    EXPECT_EQ(store.getTailSequences(sid, 100).size(), 10u);

    // B and C evict all of A's events from the tail index...
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B"));
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 5, 1, "C"));
    EXPECT_EQ(q.size(), 3); // one stash per seal; eviction adds none

    auto seqs = store.getTailSequences(sid, 100);
    ASSERT_EQ(seqs.size(), 10u);                // tail capped at 10 (B+C)
    EXPECT_EQ(std::get<0>(seqs.front()), 200u); // oldest survivor is 200
    EXPECT_EQ(std::get<0>(seqs.back()), 304u);
    EXPECT_TRUE(store.getTailEvents(sid, {chl::EventSequence{100, 1, 0}}).empty());

    // ...but A is still retained: not shipped, no watermark covers it.
    EXPECT_EQ(store.retainedChunkCount(sid), 3u);
}

// ---- the free condition: shipped AND W >= endTime AND tail released --------

TEST(KeeperChunkRetentionStore, FreeOrderShippedThenWatermarkThenTailRelease)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A"));

    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // shipped
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    store.confirmPersisted(sid, 200);             // W reaches endTime
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // tail still references it

    // tail release: B evicts all of A's events
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 10, 1, "B"));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // A freed, B retained
    EXPECT_TRUE(store.getTailEvents(sid, {chl::EventSequence{100, 1, 0}}).empty());
}

TEST(KeeperChunkRetentionStore, FreeOrderWatermarkThenShippedThenTailRelease)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A"));

    store.confirmPersisted(sid, 200); // W first (other keepers pushed it)
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // then shipped
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);                 // tail still references it

    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 10, 1, "B"));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // A freed, B retained
}

TEST(KeeperChunkRetentionStore, FreeOrderTailReleaseThenWatermarkThenShipped)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0); // capacity 0: tail releases at ingest
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A"));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_TRUE(store.getTailSequences(sid, 100).empty());

    store.confirmPersisted(sid, 200);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // not shipped yet

    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // last condition
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, ConfirmBelowEndTimeFreesNothing)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);

    store.confirmPersisted(sid, 199); // just below endTime
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(store.knownPersisted(sid), 199u);

    store.confirmPersisted(sid, 200);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, TailReadsServeWhileShippedAwaitingW)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // SHIPPED_AWAITING_W

    auto seqs = store.getTailSequences(sid, 5);
    ASSERT_EQ(seqs.size(), 5u);
    auto evs = store.getTailEvents(sid, seqs);
    ASSERT_EQ(evs.size(), 5u);
    EXPECT_EQ(evs[0].getRecord(), "A#0");
}

TEST(KeeperChunkRetentionStore, MarkSendFailedKeepsChunkReadableAndResendable)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* chunk = drainOne(q, store, /*transfer_ok=*/false); // transfer failed
    ASSERT_NE(chunk, nullptr);

    // still readable
    auto evs = store.getTailEvents(sid, store.getTailSequences(sid, 5));
    ASSERT_EQ(evs.size(), 5u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    // and eligible for re-send: stall timer re-stashes the same pointer
    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u);
    EXPECT_EQ(q.size(), 1);
    EXPECT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk); // close the drain protocol so nothing dangles
}

// A transfer refused for capacity (no slot on this keeper, or a busy receiver)
// sent nothing. It is tried again after 1 s instead of after the stall age, and
// the wait doubles while refusals continue. Any other failure still waits for
// the stall age.
TEST(KeeperChunkRetentionStore, CapacityRefusalIsRetriedSoonWithBackoff)
{
    ensureLogger();
    using namespace std::chrono_literals;
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* chunk = q.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    store.markSendFailed(chunk, chl::CL_ERR_RPC_CAPACITY);
    EXPECT_EQ(store.requeueStalled(300s), 0u);
    std::this_thread::sleep_for(1100ms);
    EXPECT_EQ(store.requeueStalled(300s), 1u) << "first refusal: retried after 1 s";
    ASSERT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk, chl::CL_ERR_RPC_CAPACITY);
    std::this_thread::sleep_for(1100ms);
    EXPECT_EQ(store.requeueStalled(300s), 0u) << "second refusal waits 2 s";
    std::this_thread::sleep_for(1000ms);
    EXPECT_EQ(store.requeueStalled(300s), 1u);
    ASSERT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk, chl::CL_ERR_UNKNOWN);
    std::this_thread::sleep_for(1100ms);
    EXPECT_EQ(store.requeueStalled(300s), 0u) << "another failure waits for the stall age";
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(store.requeueStalled(0s), 1u);
    ASSERT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk); // close the drain protocol so nothing dangles
}

// A transfer the caller stopped waiting for (CL_ERR_OUTCOME_UNCONFIRMED) goes
// on, and a re-send of the same bytes only collects its outcome, so it is
// tried again after 1 s, doubling while the outcome stays unknown, instead of
// after the stall age (300 s by default). A paused grapher's late receipt is
// then collected seconds after it answers.
TEST(KeeperChunkRetentionStore, UnconfirmedSendIsRetriedSoonWithBackoff)
{
    ensureLogger();
    using namespace std::chrono_literals;
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* chunk = q.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    store.markSendFailed(chunk, chl::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(store.requeueStalled(300s), 0u);
    std::this_thread::sleep_for(1100ms);
    EXPECT_EQ(store.requeueStalled(300s), 1u) << "first unconfirmed send: retried after 1 s";
    ASSERT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk, chl::CL_ERR_OUTCOME_UNCONFIRMED);
    std::this_thread::sleep_for(1100ms);
    EXPECT_EQ(store.requeueStalled(300s), 0u) << "second unconfirmed send waits 2 s";
    std::this_thread::sleep_for(1000ms);
    EXPECT_EQ(store.requeueStalled(300s), 1u);
    ASSERT_EQ(q.ejectStoryChunk(), chunk);
    store.markSendFailed(chunk); // close the drain protocol so nothing dangles
}

// ---- shutdown flush --------------------------------------------------------

// A chunk whose transfer failed sits unshipped until the stall timer re-sends it,
// and watermark_resend_timeout_secs defaults to 300s -- so a keeper shutting down
// inside that window still holds it. The destructor has a last-chance stash for
// exactly this, but it runs after shutdownExtraction(), by which point the queue
// has been drained and joined and its own shutdown merely frees what is left. That
// data was silently lost. flushUnshippedChunks() hands it over while extraction can
// still drain it.
TEST(KeeperChunkRetentionStore, FlushHandsUnshippedChunksOverWhileExtractionRuns)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* chunk = drainOne(q, store, /*transfer_ok=*/false); // the send failed
    ASSERT_NE(chunk, nullptr);
    ASSERT_EQ(q.size(), 0) << "precondition: the chunk is waiting on the stall timer, not queued";

    EXPECT_EQ(store.flushUnshippedChunks(), 1u) << "an unshipped chunk was not handed over for archival";
    EXPECT_EQ(q.size(), 1);
    EXPECT_EQ(q.ejectStoryChunk(), chunk) << "the flushed pointer must be the retained chunk";
    store.markSendFailed(chunk); // close the drain protocol so nothing dangles
}

// The flush must not hand a chunk over twice. Both guards matter: a chunk already
// in the queue is owned by it, and a shipped chunk needs no archival -- and the
// destructor skips in_queue chunks on the same contract, so a double handoff here
// would become a double free there.
TEST(KeeperChunkRetentionStore, FlushSkipsQueuedAndShippedChunks)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;

    // ship-on-seal already put this one in the queue
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    ASSERT_EQ(q.size(), 1);
    EXPECT_EQ(store.flushUnshippedChunks(), 0u) << "flushed a chunk the queue already owns";
    EXPECT_EQ(q.size(), 1) << "the queue must not have gained a duplicate";

    chl::StoryChunk* chunk = drainOne(q, store, /*transfer_ok=*/true); // now shipped
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(store.flushUnshippedChunks(), 0u) << "flushed an already-shipped chunk";
    EXPECT_EQ(q.size(), 0);
}

TEST(KeeperChunkRetentionStore, RequeueStalledSkipsQueuedCoveredAndFreshChunks)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;

    // c1: drained, send failed -> stalled, eligible
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* c1 = drainOne(q, store, /*transfer_ok=*/false);
    ASSERT_NE(c1, nullptr);

    // c2: drained, shipped, W covers it (still tail-indexed, so retained) -> not eligible
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 300);

    // c3: freshly sealed, its pointer still sits in the extraction queue -> must not double-stash
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 5, 1, "C"));
    ASSERT_EQ(q.size(), 1);

    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u); // only c1
    ASSERT_EQ(q.size(), 2);
    chl::StoryChunk* c3 = q.ejectStoryChunk();
    EXPECT_EQ(c3->getStartTime(), 300u); // c3, stashed at seal
    EXPECT_EQ(q.ejectStoryChunk(), c1);  // the re-send
    store.markSendFailed(c3);            // close the drain protocol so nothing dangles
    store.markSendFailed(c1);
}

TEST(KeeperChunkRetentionStore, RequeueStalledHonorsMaxAge)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/false), nullptr);

    // chunk activity is recent; a 1-hour stall threshold must not re-send it
    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(3600)), 0u);
    EXPECT_EQ(q.size(), 0);
}

TEST(KeeperChunkRetentionStore, WatermarkRegressionIsIgnored)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0); // tail releases at ingest
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    chl::StoryChunk* c1 = drainOne(q, store, /*transfer_ok=*/false); // retained, unshipped
    ASSERT_NE(c1, nullptr);

    store.confirmPersisted(sid, 500);
    EXPECT_EQ(store.knownPersisted(sid), 500u);

    store.confirmPersisted(sid, 150); // regression: a lagging/restarted grapher
    EXPECT_EQ(store.knownPersisted(sid), 500u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // still held: never shipped

    // the kept (high) watermark still frees once the ack finally lands
    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u);
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// ---- destructor: owned chunks are not leaked and not double-freed ----------

TEST(KeeperChunkRetentionStore, DestructorReleasesRetainedChunks)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    {
        chl::KeeperChunkRetentionStore store(q, 100);
        chl::StoryId sid = 7;
        // one chunk still queued (in_queue), one drained+failed, one shipped
        store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
        store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B"));
        store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 5, 1, "C"));
        ASSERT_NE(drainOne(q, store, /*transfer_ok=*/false), nullptr); // A: send failed
        ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);  // B: shipped
        ASSERT_EQ(q.size(), 1);                                        // C still queued
    }
    // The store forwarded A (unshipped, not queued) for a last-chance archive
    // attempt, left C to the queue that already holds it, and freed B (shipped)
    // itself. The queue now owns what remains (A and C); its own destructor
    // deletes them at end of scope. ASan/valgrind verifies: no leak of A/B/C,
    // no double-free.
    EXPECT_EQ(q.size(), 2);
}

// ---- fetchRange: the replay hot source -------------------------------------

TEST(KeeperChunkRetentionStore, FetchRangeSpansMultipleChunksAscending)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B"));
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 5, 1, "C"));
    for(int i = 0; i < 3; ++i) { ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); }

    auto response = store.fetchRange(sid, 102, 302, 1000);
    auto const& events = response.events;
    // [102, 302): A#2..A#4, all of B, C#0..C#1
    ASSERT_EQ(events.size(), 10u);
    EXPECT_EQ(events.front().time(), 102u);
    EXPECT_EQ(events.front().getRecord(), "A#2");
    EXPECT_EQ(events.back().time(), 301u);
    EXPECT_EQ(events.back().getRecord(), "C#1");
    for(std::size_t i = 1; i < events.size(); ++i) { EXPECT_LT(events[i - 1].time(), events[i].time()); }
    EXPECT_EQ(response.hot_floor, 100u); // oldest retained tick
    EXPECT_FALSE(response.truncated);
}

TEST(KeeperChunkRetentionStore, FetchRangeEmptyStoreReportsMaxFloor)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);

    auto response = store.fetchRange(42, 0, UINT64_MAX, 1000);
    EXPECT_TRUE(response.events.empty());
    EXPECT_EQ(response.hot_floor, UINT64_MAX); // nothing retained
    EXPECT_EQ(response.known_W, 0u);
    EXPECT_FALSE(response.truncated);
}

TEST(KeeperChunkRetentionStore, FetchRangeHonorsMaxEventsAndFlagsTruncation)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 3, 1, "B"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // A acknowledged, B not sent yet

    // the cap counts both lists together and cuts the newest events, not the oldest
    auto response = store.fetchRange(sid, 100, 300, 4);
    ASSERT_EQ(response.events.size(), 3u);
    EXPECT_EQ(response.events.front().time(), 100u);
    ASSERT_EQ(response.unconfirmed_events.size(), 1u);
    EXPECT_EQ(response.unconfirmed_events.front().time(), 200u);
    EXPECT_TRUE(response.truncated);
}

TEST(KeeperChunkRetentionStore, FetchRangeServesTailEvictedChunks)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 5); // tail only indexes 5 events
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B")); // evicts A from the tail

    // A is out of the tail index but still retained (not shipped/covered):
    // its events may exist nowhere else, so fetchRange must serve them (as
    // unconfirmed, since neither chunk reached the grapher) and hot_floor
    // must account for them.
    EXPECT_TRUE(store.getTailEvents(sid, {chl::EventSequence{100, 1, 0}}).empty());

    auto response = store.fetchRange(sid, 0, 1000, 1000);
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 10u);
    EXPECT_EQ(response.unconfirmed_events.front().getRecord(), "A#0");
    EXPECT_EQ(response.hot_floor, 100u);
    EXPECT_FALSE(response.truncated);
}

TEST(KeeperChunkRetentionStore, FetchRangeFloorRisesAsChunksFree)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0); // tail releases at ingest
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 5, 1, "B"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // A shipped
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr); // B shipped

    EXPECT_EQ(store.fetchRange(sid, 0, 1000, 1000).hot_floor, 100u);

    store.confirmPersisted(sid, 200); // frees A only
    auto response = store.fetchRange(sid, 0, 1000, 1000);
    ASSERT_EQ(response.events.size(), 5u);
    EXPECT_EQ(response.hot_floor, 200u); // floor rises with the free
    EXPECT_EQ(response.known_W, 200u);
}

// ---- receipts: chunks the grapher merged late -------------------------------
//
// The grapher acknowledges a chunk when it arrives and decides only later where
// its events go. A chunk that arrives after W already covers its range lands in
// a reopened past window or a salvage file, and neither moves W. So the ack
// carries a receipt, the grapher's report lists the receipts whose events are
// not written yet, and a chunk frees only once W covers it and its receipt is
// settled.

static chl::StoryWatermarkReport
watermarkReport(uint64_t w, uint64_t instance, uint64_t highest_receipt, std::vector<uint64_t> pending = {})
{
    chl::StoryWatermarkReport report;
    report.watermark = w;
    report.grapher_instance = instance;
    report.highest_receipt = highest_receipt;
    report.pending_receipts = std::move(pending);
    return report;
}

// Ship the oldest queued chunk under the receipt a grapher returned for it, as
// the RDMA extractor records it.
static void shipWithReceipt(chl::StoryChunkExtractionQueue& q,
                            chl::KeeperChunkRetentionStore& store,
                            uint64_t grapher_instance,
                            uint64_t receipt)
{
    chl::StoryChunk* chunk = q.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    chunk->setGrapherReceipt(grapher_instance, receipt);
    store.markShipped(chunk);
}

constexpr uint64_t kGrapher = 9;

TEST(KeeperChunkRetentionStore, ChunkAckedUnderACoveringWatermarkWaitsForItsReceipt)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(300, kGrapher, 4));
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    shipWithReceipt(q, store, kGrapher, 5);

    // acked and covered by W, but the grapher has not said its events are written
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    store.applyReport(sid, watermarkReport(300, kGrapher, 5, {5}));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    store.applyReport(sid, watermarkReport(300, kGrapher, 5));
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, ReceiptAboveTheReportedHighestIsNotSettled)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    shipWithReceipt(q, store, kGrapher, 5);

    // built before the grapher assigned receipt 5, delivered after the ack
    store.applyReport(sid, watermarkReport(300, kGrapher, 4));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
}

TEST(KeeperChunkRetentionStore, ReceiptFromAnotherGrapherInstanceIsNotSettled)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    shipWithReceipt(q, store, kGrapher, 5);

    // the grapher restarted: its receipts start over and say nothing about ours
    store.applyReport(sid, watermarkReport(300, kGrapher + 1, 50));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
}

TEST(KeeperChunkRetentionStore, RestartedGrapherSettlesAResentChunkBelowTheKnownWatermark)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "resent"));
    shipWithReceipt(q, store, kGrapher, 5);
    store.applyReport(sid, watermarkReport(500, kGrapher, 5, {5}));
    ASSERT_EQ(store.retainedChunkCount(sid), 1u);

    // the grapher restarts before writing it, and the keeper sends it again
    ASSERT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u);
    shipWithReceipt(q, store, kGrapher + 1, 1);

    // the new instance's W starts below the one the keeper knows; its first
    // report has receipt 1 pending, a later one has it written
    store.applyReport(sid, watermarkReport(250, kGrapher + 1, 1, {1}));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    store.applyReport(sid, watermarkReport(260, kGrapher + 1, 1));
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
    EXPECT_EQ(store.knownPersisted(sid), 500u);
}

TEST(KeeperChunkRetentionStore, DelayedReportFromTheSameGrapherDoesNotUndoANewerOne)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 10, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 5);
    store.applyReport(sid, watermarkReport(500, kGrapher, 5)); // A settled; the tail still holds it

    // sent before the report above, with receipt 5 still pending
    store.applyReport(sid, watermarkReport(300, kGrapher, 5, {5}));
    // and one sent before receipt 5 was assigned
    store.applyReport(sid, watermarkReport(200, kGrapher, 4));

    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 10, 1, "B")); // A leaves the tail
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);                            // A freed, B queued
}

// ---- shutdown -----------------------------------------------------------------
//
// A keeper frees everything it holds when it exits. An acked chunk may still
// exist only in the grapher's memory, and a send can fail after the keeper
// handed the chunk to the extraction queue. So on SIGTERM the keeper sends again
// whatever is not acked and waits, with extraction and watermark reports still
// running, until the grapher has confirmed every chunk written.

TEST(KeeperChunkRetentionStore, ShutdownWaitEndsWhenTheGrapherConfirmsEveryChunk)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1); // acked, not written yet

    std::atomic<bool> reporting{false};
    std::thread grapher(
            [&]
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                reporting = true;
                store.applyReport(sid, watermarkReport(200, kGrapher, 1));
            });
    bool const confirmed =
            store.waitUntilDurable(std::chrono::seconds(5), std::chrono::milliseconds(10), std::chrono::seconds(30));
    bool const returned_after_report = reporting;
    grapher.join();

    EXPECT_TRUE(confirmed);
    EXPECT_TRUE(returned_after_report);
    // confirmed is enough: the tail may keep the chunk
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
}

TEST(KeeperChunkRetentionStore, ShutdownWaitSendsAgainAChunkWhoseSendFails)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));

    // the drain thread: the first send fails once the wait is under way, the
    // second is acked and the grapher confirms it
    std::thread drain(
            [&]
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                int attempts = 0;
                auto const give_up = std::chrono::steady_clock::now() + std::chrono::seconds(3);
                while(attempts < 2 && std::chrono::steady_clock::now() < give_up)
                {
                    chl::StoryChunk* chunk = q.ejectStoryChunk();
                    if(chunk == nullptr)
                    {
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                        continue;
                    }
                    if(++attempts == 1)
                    {
                        store.markSendFailed(chunk);
                        continue;
                    }
                    chunk->setGrapherReceipt(kGrapher, 1);
                    store.markShipped(chunk);
                    store.applyReport(sid, watermarkReport(200, kGrapher, 1));
                }
            });
    bool const confirmed =
            store.waitUntilDurable(std::chrono::seconds(3), std::chrono::milliseconds(10), std::chrono::seconds(30));
    drain.join();

    EXPECT_TRUE(confirmed);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, ShutdownWaitSendsAgainAChunkTheGrapherNeverWrote)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    // acked, but the grapher's write failed: its receipt never settles, and no
    // report will ever confirm this delivery
    shipWithReceipt(q, store, kGrapher, 1);

    // the drain thread: the wait sends the chunk again, and this time the
    // grapher writes it and confirms
    std::thread drain(
            [&]
            {
                auto const give_up = std::chrono::steady_clock::now() + std::chrono::seconds(3);
                while(std::chrono::steady_clock::now() < give_up)
                {
                    chl::StoryChunk* chunk = q.ejectStoryChunk();
                    if(chunk == nullptr)
                    {
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                        continue;
                    }
                    chunk->setGrapherReceipt(kGrapher, 2);
                    store.markShipped(chunk);
                    store.applyReport(sid, watermarkReport(200, kGrapher, 2));
                    return;
                }
            });
    // stall age 0: in production it is watermark_resend_timeout_secs, and only a
    // delivery that old is assumed lost
    bool const confirmed =
            store.waitUntilDurable(std::chrono::seconds(3), std::chrono::milliseconds(10), std::chrono::seconds(0));
    drain.join();

    EXPECT_TRUE(confirmed);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// The grapher issues a fresh receipt for every delivery and can only settle one
// a whole write window later. So a re-send throws away the receipt the keeper is
// waiting on and replaces it with a younger one that has to settle from scratch:
// re-sending faster than the grapher writes starves the wait, and every chunk
// stays unconfirmed however long the keeper waits.
TEST(KeeperChunkRetentionStore, ShutdownWaitLeavesARecentDeliveryAloneWhileItsReceiptSettles)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));

    std::atomic<int> receipts_issued{0};
    std::atomic<bool> stop{false};
    // the grapher: acks every delivery under a new receipt and settles it one
    // write window (150ms here) later
    std::thread grapher(
            [&]
            {
                std::vector<std::pair<uint64_t, std::chrono::steady_clock::time_point>> writing;
                while(!stop)
                {
                    if(chl::StoryChunk* chunk = q.ejectStoryChunk(); chunk != nullptr)
                    {
                        uint64_t const receipt = (uint64_t)++receipts_issued;
                        chunk->setGrapherReceipt(kGrapher, receipt);
                        store.markShipped(chunk);
                        writing.emplace_back(receipt,
                                             std::chrono::steady_clock::now() + std::chrono::milliseconds(150));
                    }
                    auto const now = std::chrono::steady_clock::now();
                    for(auto it = writing.begin(); it != writing.end();)
                    {
                        if(now < it->second)
                        {
                            ++it;
                            continue;
                        }
                        store.applyReport(sid, watermarkReport(200, kGrapher, it->first));
                        it = writing.erase(it);
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(2));
                }
            });

    bool const confirmed =
            store.waitUntilDurable(std::chrono::seconds(3), std::chrono::milliseconds(10), std::chrono::seconds(30));
    stop = true;
    grapher.join();

    EXPECT_TRUE(confirmed);
    EXPECT_EQ(receipts_issued.load(), 1); // the one delivery, never sent again
}

// Same thing without the grapher: a chunk acked moments ago must not go back
// into the extraction queue on the next poll of the wait.
TEST(KeeperChunkRetentionStore, ShutdownWaitDoesNotResendADeliveryYoungerThanTheStallAge)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1); // acked; its receipt has not settled yet

    EXPECT_FALSE(store.waitUntilDurable(std::chrono::milliseconds(200),
                                        std::chrono::milliseconds(10),
                                        std::chrono::seconds(30)));
    // drains what the wait queued, if anything, so the store can free it
    EXPECT_EQ(drainOne(q, store, true), nullptr);
}

TEST(KeeperChunkRetentionStore, ShutdownWaitGivesUpAtTheTimeout)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1); // the grapher never confirms it

    auto const started = std::chrono::steady_clock::now();
    EXPECT_FALSE(store.waitUntilDurable(std::chrono::milliseconds(300),
                                        std::chrono::milliseconds(10),
                                        std::chrono::seconds(30)));
    auto const waited = std::chrono::steady_clock::now() - started;
    EXPECT_GE(waited, std::chrono::milliseconds(300));
    EXPECT_LT(waited, std::chrono::seconds(3));
}

TEST(KeeperChunkRetentionStore, ChunkShippedWithoutAReceiptFreesOnTheWatermarkAlone)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "local"));
    // an extractor that does not talk to a grapher returns no receipt
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);

    store.applyReport(sid, watermarkReport(300, kGrapher, 50));
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, RequeueStalledResendsAnUnsettledChunkUnderTheWatermark)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(300, kGrapher, 4));
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    shipWithReceipt(q, store, kGrapher, 5);
    store.applyReport(sid, watermarkReport(300, kGrapher, 5, {5}));

    // covered by W but never confirmed written: the stall re-send must not skip it
    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u);
    EXPECT_EQ(q.size(), 1);
}

// A settled receipt means the chunk's events are on disk. While W is held
// below the chunk by an earlier gap, sending it again only writes them twice.
TEST(KeeperChunkRetentionStore, RequeueStalledLeavesASettledChunkAboveAStuckWatermark)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 3, 1, "written"));
    shipWithReceipt(q, store, kGrapher, 5);
    store.applyReport(sid, watermarkReport(100, kGrapher, 5)); // receipt 5 settled, W stuck at 100

    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 0u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // still held until W covers it
}

TEST(KeeperChunkRetentionStore, FetchRangeCountsAnUnsettledChunkAsUnconfirmed)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(300, kGrapher, 4));
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    shipWithReceipt(q, store, kGrapher, 5);
    store.applyReport(sid, watermarkReport(300, kGrapher, 5, {5}));

    // below W, but not written: the archive cannot serve these yet
    auto response = store.fetchRange(sid, 0, 1000, 1000);
    EXPECT_TRUE(response.events.empty());
    EXPECT_EQ(response.unconfirmed_events.size(), 3u);
}

TEST(KeeperChunkRetentionStore, FetchRangeSeparatesEventsTheGrapherHasNotAcknowledged)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 2, 1, "B"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);  // A acknowledged
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/false), nullptr); // B's send failed

    // B never reached the grapher, so the archive cannot have it however far
    // the watermark moves: the player has to take its events from this keeper
    auto response = store.fetchRange(sid, 0, 1000, 1000);
    ASSERT_EQ(response.events.size(), 3u);
    EXPECT_EQ(response.events.front().getRecord(), "A#0");
    ASSERT_EQ(response.unconfirmed_events.size(), 2u);
    EXPECT_EQ(response.unconfirmed_events.front().getRecord(), "B#0");
    EXPECT_EQ(response.unconfirmed_events.back().getRecord(), "B#1");
    EXPECT_EQ(response.hot_floor, 100u);
}

// ---- archive visibility ------------------------------------------------------
//
// A report that a chunk is written does not mean a player can read it yet: a
// player finds new archive files only when it next scans the archive
// directory, and on a shared file system its listing can lag the grapher's
// write further. For the archive visibility delay after the keeper learns a
// chunk is written, the keeper keeps the chunk and serves its events as
// unconfirmed, so a replay takes them from the keeper.

TEST(KeeperChunkRetentionStore, WrittenChunkIsServedUnconfirmedUntilTheVisibilityDelayPasses)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100, 0, false, std::chrono::milliseconds(300));
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 200);

    auto just_written = store.fetchRange(sid, 0, 1000, 1000);
    EXPECT_TRUE(just_written.events.empty());
    EXPECT_EQ(just_written.unconfirmed_events.size(), 3u);

    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    // once the player can read the file, events below this keeper's W are left
    // to the archive: the player splits at a boundary no lower than this W
    auto visible = store.fetchRange(sid, 0, 1000, 1000);
    EXPECT_TRUE(visible.events.empty());
    EXPECT_TRUE(visible.unconfirmed_events.empty());
    EXPECT_EQ(visible.known_W, 200u);
}

// Events the archive serves are not sent: the player splits a replay at a
// boundary no lower than this keeper's W and takes everything below it from
// the archive. Sending them only used up the per-query cap, so a busy story's
// replay came back truncated with little of what it needed.
TEST(KeeperChunkRetentionStore, FetchRangeLeavesArchivedEventsBelowItsWatermarkOutOfTheCap)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 5, 1, "A")); // written, below W
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 2, 1, "B")); // not yet written
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 200);

    auto response = store.fetchRange(sid, 0, 1000, 3);
    EXPECT_FALSE(response.truncated);
    ASSERT_EQ(response.events.size(), 2u);
    EXPECT_EQ(response.events.front().getRecord(), "B#0");
    EXPECT_TRUE(response.unconfirmed_events.empty());
    EXPECT_EQ(response.known_W, 200u);
}

// Several events share one timestamp. A start identity is one of them; the
// reply begins at the next event in (time, client id, index) order.
static chl::TailPosition afterEvent(uint64_t time, chl::ClientId client, chl::chrono_index index)
{
    return chl::TailPosition::After(chl::Event(time, client, index, "position"));
}

static void ingestEqualTimeEvents(chl::KeeperChunkRetentionStore& store, chl::StoryId sid)
{
    auto* chunk = new chl::StoryChunk("chron", "story", sid, 400, 700, 64);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 400, 1, 0, "earlier")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 0, "c1i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 1, "c1i1")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 2, 0, "c2i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 3, 0, "c3i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 600, 1, 0, "later")), 1);
    store.ingestSealedChunk(sid, chunk);
}

TEST(KeeperChunkRetentionStore, FetchRangeWithAStartIdentityStartsAtTheNextEventAtThatTime)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    ingestEqualTimeEvents(store, sid);

    // after (500, client 1, index 0): the same client's next index, then the
    // larger client ids, then the later time. The identified event and the
    // event before it are not in the reply.
    auto response = store.fetchRange(sid, 0, 1000, 1000, afterEvent(500, 1, 0));
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 4u);
    EXPECT_EQ(response.unconfirmed_events[0].getRecord(), "c1i1");
    EXPECT_EQ(response.unconfirmed_events[0].time(), 500u);
    EXPECT_EQ(response.unconfirmed_events[0].getClientId(), 1u);
    EXPECT_EQ(response.unconfirmed_events[0].index(), 1u);
    EXPECT_EQ(response.unconfirmed_events[1].getRecord(), "c2i0");
    EXPECT_EQ(response.unconfirmed_events[2].getRecord(), "c3i0");
    EXPECT_EQ(response.unconfirmed_events[3].getRecord(), "later");
    EXPECT_FALSE(response.truncated);
    EXPECT_EQ(response.hot_floor, 400u);
}

// The identity sits in one chunk and the next event at that time in another.
// Events the archive already serves, below known_W, stay out of the reply and
// do not count toward max_events.
TEST(KeeperChunkRetentionStore, FetchRangeWithAStartIdentitySpansChunksAndSkipsArchivedEvents)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;

    auto* archived = new chl::StoryChunk("chron", "story", sid, 100, 200, 64);
    ASSERT_EQ(archived->insertEvent(chl::LogEvent(sid, 100, 1, 0, "arch-1")), 1);
    ASSERT_EQ(archived->insertEvent(chl::LogEvent(sid, 100, 2, 0, "arch-2")), 1);
    store.ingestSealedChunk(sid, archived);
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 150);

    auto* hot = new chl::StoryChunk("chron", "story", sid, 100, 200, 64);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 100, 3, 0, "hot-3")), 1);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 100, 4, 0, "hot-4")), 1);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 100, 4, 1, "hot-4b")), 1);
    store.ingestSealedChunk(sid, hot);

    // arch-2 is the identity. It is archive-visible and below W, so it is not
    // sent; the next event is hot-3, in the other chunk.
    auto response = store.fetchRange(sid, 0, 1000, 1000, afterEvent(100, 2, 0));
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 3u);
    EXPECT_EQ(response.unconfirmed_events[0].getRecord(), "hot-3");
    EXPECT_EQ(response.unconfirmed_events[1].getRecord(), "hot-4");
    EXPECT_EQ(response.unconfirmed_events[2].getRecord(), "hot-4b");
    EXPECT_FALSE(response.truncated);
    EXPECT_EQ(response.known_W, 150u);
    EXPECT_EQ(response.hot_floor, 100u);

    // the next index of the same client, still in the second chunk
    auto from_index = store.fetchRange(sid, 0, 1000, 1000, afterEvent(100, 4, 0));
    ASSERT_EQ(from_index.unconfirmed_events.size(), 1u);
    EXPECT_EQ(from_index.unconfirmed_events[0].getRecord(), "hot-4b");
    EXPECT_EQ(from_index.unconfirmed_events[0].index(), 1u);
    EXPECT_FALSE(from_index.truncated);
}

// The cap counts only events strictly after the identity. Events at or before
// it do not fill max_events, and the reply is still a prefix of what follows.
TEST(KeeperChunkRetentionStore, FetchRangeWithAStartIdentityTruncatesAfterThatEvent)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    ingestEqualTimeEvents(store, sid);

    auto response = store.fetchRange(sid, 0, 1000, 2, afterEvent(500, 1, 0));
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 2u);
    EXPECT_EQ(response.unconfirmed_events[0].getRecord(), "c1i1");
    EXPECT_EQ(response.unconfirmed_events[1].getRecord(), "c2i0");
    EXPECT_TRUE(response.truncated);

    // one event remains after the identity, so the cap is not what stopped
    // the reply; the four events at or before it did not count
    auto last = store.fetchRange(sid, 0, 1000, 1, afterEvent(500, 3, 0));
    ASSERT_EQ(last.unconfirmed_events.size(), 1u);
    EXPECT_EQ(last.unconfirmed_events[0].getRecord(), "later");
    EXPECT_FALSE(last.truncated);

    auto none_left = store.fetchRange(sid, 0, 1000, 1, afterEvent(600, 1, 0));
    EXPECT_TRUE(none_left.unconfirmed_events.empty());
    EXPECT_TRUE(none_left.events.empty());
    EXPECT_FALSE(none_left.truncated);
}

static void expectSameEvents(std::vector<chl::LogEvent> const& left, std::vector<chl::LogEvent> const& right)
{
    ASSERT_EQ(left.size(), right.size());
    for(std::size_t i = 0; i < left.size(); ++i)
    {
        EXPECT_EQ(left[i].getStoryId(), right[i].getStoryId());
        EXPECT_EQ(left[i].time(), right[i].time());
        EXPECT_EQ(left[i].getClientId(), right[i].getClientId());
        EXPECT_EQ(left[i].index(), right[i].index());
        EXPECT_EQ(left[i].getRecord(), right[i].getRecord());
        EXPECT_EQ(left[i].fieldsBlock, right[i].fieldsBlock);
    }
}

static void expectSameFetch(chl::HotRangeResponse const& left, chl::HotRangeResponse const& right)
{
    expectSameEvents(left.events, right.events);
    expectSameEvents(left.unconfirmed_events, right.unconfirmed_events);
    EXPECT_EQ(left.truncated, right.truncated);
    EXPECT_EQ(left.hot_floor, right.hot_floor);
    EXPECT_EQ(left.known_W, right.known_W);
    EXPECT_EQ(left.final_below, right.final_below);
    EXPECT_EQ(left.frontier_state, right.frontier_state);
    EXPECT_EQ(left.answered, right.answered);
}

TEST(KeeperChunkRetentionStore, FilterCountsMatchesNotEvents)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    auto* chunk = new chl::StoryChunk("chron", "story", story, 1, 1001);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    for(uint64_t time = 1; time <= 1000; ++time)
    {
        ASSERT_EQ(chunk->insertEvent(chl::LogEvent(story, time, 1, 0, "record", time % 100 == 0 ? block : "")), 1);
    }
    store.ingestSealedChunk(story, chunk);
    chl::EventPredicate predicate;
    predicate.kinds = {"match"};

    auto const full = store.fetchRange(story, 1, 1001, 10, {}, false, predicate);
    ASSERT_EQ(full.unconfirmed_events.size(), 10u);
    EXPECT_FALSE(full.truncated);
    for(std::size_t i = 0; i < full.unconfirmed_events.size(); ++i)
    {
        EXPECT_EQ(full.unconfirmed_events[i].time(), (i + 1) * 100);
    }
    auto const page = store.fetchRange(story, 1, 1001, 9, {}, false, predicate);
    ASSERT_EQ(page.unconfirmed_events.size(), 9u);
    EXPECT_TRUE(page.truncated);
    EXPECT_EQ(page.unconfirmed_events.back().time(), 900u);
}

TEST(KeeperChunkRetentionStore, FloorAndWatermarkIgnoreTheFilter)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 100);
    store.ingestSealedChunk(story, makeChunk(story, 10, 20, 12, 1, 1, "retained"));
    ASSERT_NE(drainOne(queue, store, true), nullptr);
    store.confirmPersisted(story, 15);
    store.ingestSealedChunk(story, makeChunk(story, 20, 30, 22, 1, 1, "unconfirmed"));
    auto const plain = store.fetchRange(story, 20, 30, 10);
    ASSERT_EQ(plain.hot_floor, 12u);
    ASSERT_EQ(plain.known_W, 15u);
    ASSERT_EQ(plain.unconfirmed_events.size(), 1u);

    chl::EventPredicate predicate;
    predicate.kinds = {"absent"};
    auto const filtered = store.fetchRange(story, 20, 30, 10, {}, false, predicate);
    EXPECT_TRUE(filtered.events.empty());
    EXPECT_TRUE(filtered.unconfirmed_events.empty());
    EXPECT_FALSE(filtered.truncated);
    EXPECT_EQ(filtered.hot_floor, plain.hot_floor);
    EXPECT_EQ(filtered.known_W, plain.known_W);
}

namespace chronolog
{
struct KeeperChunkRetentionStoreTestAccess
{
    static std::pair<HotRangeResponse, std::size_t> fetchCountingVisits(KeeperChunkRetentionStore& store,
                                                                        StoryId story_id,
                                                                        uint64_t start,
                                                                        TailPosition const& start_after)
    {
        std::size_t visits = 0;
        auto response = store.fetchRangeImpl<true>(story_id, start, UINT64_MAX, 1, start_after, {}, {}, &visits);
        return {std::move(*response), visits};
    }

    template <std::size_t slice_events = 2,
              std::chrono::milliseconds::rep slice_time_ms = kFilteredRangeSliceTime.count(),
              typename BetweenSlices>
    static HotRangeResponse fetchWithSmallSlices(KeeperChunkRetentionStore& store,
                                                 StoryId story,
                                                 uint64_t start,
                                                 uint64_t end,
                                                 std::size_t max_events,
                                                 TailPosition const& after,
                                                 EventPredicate const& predicate,
                                                 BetweenSlices between_slices)
    {
        return *store.fetchRangeImpl<false, slice_events, slice_time_ms>(story,
                                                                         start,
                                                                         end,
                                                                         max_events,
                                                                         after,
                                                                         predicate,
                                                                         {},
                                                                         nullptr,
                                                                         between_slices);
    }

    // The original two-pass fetch. Use the store's chunk iteration order so
    // copies of one identity can carry different payloads in the test.
    static HotRangeResponse referenceFetch(KeeperChunkRetentionStore& store,
                                           StoryId story_id,
                                           uint64_t start,
                                           uint64_t end,
                                           std::size_t max_events,
                                           TailPosition const& start_after)
    {
        HotRangeResponse response;
        std::lock_guard<std::mutex> lock(store.tailMutex);
        auto story_it = store.storyRetention.find(story_id);
        if(story_it == store.storyRetention.end())
        {
            return response;
        }
        response.known_W = story_it->second.known_w;
        auto const now = std::chrono::steady_clock::now();
        std::map<EventSequence, std::pair<LogEvent const*, bool>> merged;
        for(auto& chunk_entry: story_it->second.chunks)
        {
            StoryChunk const* chunk = chunk_entry.first;
            bool const acknowledged = store.visibleInArchive(story_it->second, chunk_entry.second, now);
            if(!chunk->empty() && chunk->firstEventTime() < response.hot_floor)
            {
                response.hot_floor = chunk->firstEventTime();
            }
            for(auto it = chunk->lower_bound(start); it != chunk->end() && it->second.time() < end; ++it)
            {
                auto emplaced = merged.emplace(it->first, std::make_pair(&it->second, acknowledged));
                emplaced.first->second.second = emplaced.first->second.second || acknowledged;
            }
        }
        std::size_t served = 0;
        for(auto const& entry: merged)
        {
            if(entry.second.second && entry.second.first->time() < response.known_W)
            {
                continue;
            }
            if(start_after.has_id && compareEventOrder(entry.first, eventOrderPoint(start_after)) <= 0)
            {
                continue;
            }
            if(served >= max_events)
            {
                response.truncated = true;
                break;
            }
            if(entry.second.second)
            {
                response.events.push_back(*entry.second.first);
            }
            else
            {
                response.unconfirmed_events.push_back(*entry.second.first);
            }
            ++served;
        }
        return response;
    }
};
} // namespace chronolog

TEST(KeeperChunkRetentionStore, FilteredScanPausesWhenSliceTimeExpires)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    store.ingestSealedChunk(story, makeChunk(story, 1, 130, 1, 129, 1, "retained"));
    chl::EventPredicate predicate;
    predicate.event_ids = {{1, 1, 0}, {64, 1, 63}, {65, 1, 64}, {128, 1, 127}, {129, 1, 128}};
    unsigned pauses = 0;
    auto const reply = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices<256, 0>(store,
                                                                                              story,
                                                                                              1,
                                                                                              130,
                                                                                              10,
                                                                                              {},
                                                                                              predicate,
                                                                                              [&] { ++pauses; });

    EXPECT_EQ(pauses, 2u);
    EXPECT_FALSE(reply.truncated);
    ASSERT_EQ(reply.unconfirmed_events.size(), predicate.event_ids.size());
    for(std::size_t i = 0; i < predicate.event_ids.size(); ++i)
    {
        EXPECT_EQ(reply.unconfirmed_events[i].time(), std::get<0>(predicate.event_ids[i]));
    }
}

TEST(KeeperChunkRetentionStore, CapCountsMatchesOverSlices)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    auto* chunk = new chl::StoryChunk("chron", "story", story, 1, 40);
    for(uint64_t time = 1; time < 40; ++time)
    {
        ASSERT_EQ(chunk->insertEvent(chl::LogEvent(story, time, 1, 0, "record", time % 5 == 0 ? block : "")), 1);
    }
    store.ingestSealedChunk(story, chunk);
    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    for(std::size_t cap: {0, 1, 2, 3, 6, 7, 8})
    {
        SCOPED_TRACE(cap);
        auto const reply = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices(store,
                                                                                          story,
                                                                                          0,
                                                                                          UINT64_MAX,
                                                                                          cap,
                                                                                          {},
                                                                                          predicate,
                                                                                          [] {});
        ASSERT_EQ(reply.unconfirmed_events.size(), std::min<std::size_t>(cap, 7));
        for(std::size_t i = 0; i < reply.unconfirmed_events.size(); ++i)
        {
            EXPECT_EQ(reply.unconfirmed_events[i].time(), (i + 1) * 5);
        }
        EXPECT_TRUE(reply.events.empty());
        EXPECT_EQ(reply.truncated, cap < 7);
    }
}

TEST(KeeperChunkRetentionStore, DroppedBetweenSlicesClearsMatchesAndWatermark)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    store.ingestSealedChunk(story, makeChunk(story, 10, 20, 12, 4, 1, "retained"));
    ASSERT_NE(drainOne(queue, store, true), nullptr);
    store.confirmPersisted(story, 11);
    chl::EventPredicate predicate;
    predicate.event_ids = {{12, 1, 0}, {13, 1, 1}, {14, 1, 2}, {15, 1, 3}};
    unsigned breaks = 0;
    auto const reply = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices(
            store,
            story,
            10,
            20,
            10,
            {},
            predicate,
            [&]
            {
                ++breaks;
                store.confirmPersisted(story, chl::kStoryDroppedWatermark);
            });
    EXPECT_EQ(breaks, 1u);
    expectSameFetch(chl::HotRangeResponse{}, reply);
}

TEST(KeeperChunkRetentionStore, FilteredRangeMatchesFilteringTheUnfilteredReply)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    constexpr unsigned seed = 0x4a1d5eedu;
    std::mt19937 random(seed);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    for(unsigned layout = 0; layout < 2000; ++layout)
    {
        SCOPED_TRACE(::testing::Message() << "seed " << seed << ", layout " << layout);
        chl::StoryChunkExtractionQueue queue;
        chl::KeeperChunkRetentionStore store(queue, 100);
        for(unsigned copy = 0, chunks = 2 + random() % 5; copy < chunks; ++copy)
        {
            auto* chunk = new chl::StoryChunk("chron", "story", story, 1, 20);
            auto const record = std::to_string(copy);
            for(uint64_t time = 2; time < 16; ++time)
            {
                for(chl::ClientId client = 1; client <= 2; ++client)
                {
                    if(time == 8 || random() % 3 == 0)
                    {
                        auto const index = static_cast<chl::chrono_index>(time == 8 ? 0 : random() % 3);
                        auto const encoded = random() % 2 == 0 ? block : std::string{};
                        ASSERT_EQ(chunk->insertEvent(chl::LogEvent(story, time, client, index, record, encoded)), 1);
                    }
                }
            }
            store.ingestSealedChunk(story, chunk);
            ASSERT_EQ(drainOne(queue, store, copy == 0 || (copy > 1 && random() % 2 == 0)), chunk);
        }
        store.confirmPersisted(story, 2 + random() % 18);
        uint64_t const start = 1 + random() % 8;
        uint64_t const end = 9 + random() % 12;
        auto const after = random() % 2 == 0 ? chl::TailPosition{} : afterEvent(8, 1, 0);
        auto expected = store.fetchRange(story, start, end, 100, after);
        ASSERT_FALSE(expected.truncated);
        for(auto* events: {&expected.events, &expected.unconfirmed_events})
        {
            events->erase(std::remove_if(events->begin(),
                                         events->end(),
                                         [&](auto const& event) {
                                             return !predicate.matches({event.time(), event.clientId, event.index()},
                                                                       event.fieldsBlock);
                                         }),
                          events->end());
        }
        auto const filtered = store.fetchRange(story, start, end, 100, after, false, predicate);
        expectSameFetch(expected, filtered);
        auto const small_slices = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices(store,
                                                                                                 story,
                                                                                                 start,
                                                                                                 end,
                                                                                                 100,
                                                                                                 after,
                                                                                                 predicate,
                                                                                                 [] {});
        expectSameFetch(expected, small_slices);
    }
}

TEST(KeeperChunkRetentionStore, FilteredSlicesReportWatermarkAfterChunksAreFreed)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    store.ingestSealedChunk(story, makeChunk(story, 10, 20, 11, 2, 1, "nonmatch"));
    ASSERT_NE(drainOne(queue, store, true), nullptr);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    chl::LogEvent const archived{story, 22, 1, 0, "archived match", block};
    chl::LogEvent const hot{story, 32, 1, 0, "hot match", block};
    auto* archived_chunk = new chl::StoryChunk("chron", "story", story, 20, 30);
    ASSERT_EQ(archived_chunk->insertEvent(archived), 1);
    store.ingestSealedChunk(story, archived_chunk);
    ASSERT_EQ(drainOne(queue, store, true), archived_chunk);
    auto* hot_chunk = new chl::StoryChunk("chron", "story", story, 30, 40);
    ASSERT_EQ(hot_chunk->insertEvent(hot), 1);
    store.ingestSealedChunk(story, hot_chunk);
    store.confirmPersisted(story, 10);

    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    unsigned breaks = 0;
    auto const reply = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices(
            store,
            story,
            10,
            40,
            10,
            {},
            predicate,
            [&]
            {
                EXPECT_EQ(++breaks, 1u);
                store.confirmPersisted(story, 30);
                EXPECT_EQ(store.retainedChunkCount(story), 1u);
            });
    EXPECT_EQ(breaks, 1u);
    EXPECT_EQ(reply.known_W, 30u);
    EXPECT_EQ(reply.hot_floor, 32u);
    EXPECT_FALSE(reply.truncated);
    EXPECT_TRUE(reply.events.empty());

    auto visible = reply.unconfirmed_events;
    if(archived.time() < reply.known_W)
    {
        visible.insert(visible.begin(), archived);
    }
    expectSameEvents(visible, {archived, hot});
}

TEST(KeeperChunkRetentionStore, FilteredSlicesAndArchiveCoverConfirmedMatchesAfterWatermarkRises)
{
    ensureLogger();
    constexpr chl::StoryId story = 42;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    chl::LogEvent const first{story, 12, 1, 0, "first", block};
    chl::LogEvent const second{story, 22, 1, 0, "second", block};
    chl::LogEvent const hot{story, 42, 1, 0, "hot", block};
    auto* archived_chunk = new chl::StoryChunk("chron", "story", story, 10, 30);
    ASSERT_EQ(archived_chunk->insertEvent(first), 1);
    ASSERT_EQ(archived_chunk->insertEvent(second), 1);
    store.ingestSealedChunk(story, archived_chunk);
    ASSERT_EQ(drainOne(queue, store, true), archived_chunk);
    auto* hot_chunk = new chl::StoryChunk("chron", "story", story, 40, 50);
    ASSERT_EQ(hot_chunk->insertEvent(hot), 1);
    store.ingestSealedChunk(story, hot_chunk);
    store.confirmPersisted(story, 10);

    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    unsigned breaks = 0;
    auto const reply = chl::KeeperChunkRetentionStoreTestAccess::fetchWithSmallSlices(
            store,
            story,
            0,
            UINT64_MAX,
            10,
            {},
            predicate,
            [&]
            {
                EXPECT_EQ(++breaks, 1u);
                store.confirmPersisted(story, 30);
                EXPECT_EQ(store.retainedChunkCount(story), 1u);
            });
    EXPECT_EQ(breaks, 1u);
    EXPECT_EQ(reply.known_W, 30u);
    EXPECT_EQ(reply.hot_floor, 42u);
    EXPECT_FALSE(reply.truncated);
    expectSameEvents(reply.events, {first, second});
    expectSameEvents(reply.unconfirmed_events, {hot});

    chl::HotRangeResponse other_keeper;
    other_keeper.known_W = 40;
    other_keeper.unconfirmed_events = {hot};
    std::vector<chl::HotRangeResponse> responses{reply, other_keeper};
    auto const split = chl::splitHotRange(responses, 0, UINT64_MAX);
    auto const plan = chl::planReplay(split, 0, UINT64_MAX, true, reply.truncated);
    ASSERT_TRUE(plan.archiveNeeded);
    EXPECT_TRUE(plan.complete);
    EXPECT_EQ(plan.archiveEnd, 40u);
    expectSameEvents(split.hotEvents, {hot});

    auto asEvent = [](chl::LogEvent const& event)
    { return chl::Event(event.time(), event.clientId, event.index(), event.getRecord(), event.fieldsBlock); };
    std::vector<chl::Event> archive;
    for(auto const& event: {first, second})
    {
        if(event.time() < plan.archiveEnd)
        {
            archive.push_back(asEvent(event));
        }
    }
    auto const events = chl::mergeReplayEvents(std::move(archive), {asEvent(split.hotEvents.front())});
    ASSERT_EQ(events.size(), 3u);
    EXPECT_EQ(events[0].time(), first.time());
    EXPECT_EQ(events[1].time(), second.time());
    EXPECT_EQ(events[2].time(), hot.time());
}

TEST(KeeperChunkRetentionStore, FetchRangeMatchesTheOriginalMerge)
{
    ensureLogger();
    constexpr auto seed = 0x4a1d5eedu;
    std::mt19937 random(seed);
    constexpr chl::StoryId sid = 7;
    constexpr std::array<uint64_t, 5> watermarks{0, 5, 13, 25, UINT64_MAX - 1};

    for(unsigned fixture = 0; fixture < 48; ++fixture)
    {
        SCOPED_TRACE(::testing::Message() << "seed " << seed << ", fixture " << fixture);
        chl::StoryChunkExtractionQueue q;
        chl::KeeperChunkRetentionStore store(q, 1024, 0, false, std::chrono::milliseconds(0));
        unsigned const chunk_count = 2 + random() % 6;
        for(unsigned chunk_id = 0; chunk_id < chunk_count; ++chunk_id)
        {
            auto* chunk = new chl::StoryChunk("chron", "story", sid, 0, 30, 64);
            std::string const payload = "chunk " + std::to_string(chunk_id);
            // Always retain copies of this equal-time run, including in one
            // acknowledged chunk and one unconfirmed chunk.
            for(chl::chrono_index index: {0u, 2u, 4u})
            {
                ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 13, 4, index, payload)), 1);
            }
            for(uint64_t time = 10; time <= 16; ++time)
            {
                for(chl::ClientId client = 0; client < 4; ++client)
                {
                    for(chl::chrono_index index: {0u, 2u, 4u})
                    {
                        if(random() % 3 == 0)
                        {
                            ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, time, client, index, payload)), 1);
                        }
                    }
                }
            }
            store.ingestSealedChunk(sid, chunk);
            bool const acknowledged = chunk_id == 0 || (chunk_id > 1 && random() % 2 == 0);
            ASSERT_EQ(drainOne(q, store, acknowledged), chunk);
        }
        store.confirmPersisted(sid, watermarks[fixture % watermarks.size()]);
        ASSERT_EQ(store.retainedChunkCount(sid), chunk_count);

        std::pair<uint64_t, uint64_t> const ranges[] = {{0, UINT64_MAX},
                                                        {13, 14},
                                                        {9 + random() % 10, 9 + random() % 10}};
        for(auto const& [start, end]: ranges)
        {
            chl::TailPosition const positions[] = {
                    {},
                    {UINT64_MAX, false, 4, 2},
                    afterEvent(13, 4, 2),
                    afterEvent(13, 4, 1),
                    {9 + random() % 10, true, random() % 6, static_cast<chl::chrono_index>(random() % 5)}};
            for(auto const& after: positions)
            {
                for(std::size_t cap: {0u, 1u, 4u, 1024u})
                {
                    SCOPED_TRACE(::testing::Message() << "range [" << start << ", " << end << "), after "
                                                      << chl::eventOrderPoint(after) << ", cap " << cap);
                    auto const expected = chl::KeeperChunkRetentionStoreTestAccess::referenceFetch(store,
                                                                                                   sid,
                                                                                                   start,
                                                                                                   end,
                                                                                                   cap,
                                                                                                   after);
                    expectSameFetch(expected, store.fetchRange(sid, start, end, cap, after));
                }
            }
        }
    }
}

TEST(KeeperChunkRetentionStore, FetchRangeVisitsOnlyTheEntriesNeededForASmallPage)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    constexpr chl::StoryId sid = 7;
    auto* archived = makeChunk(sid, 0, 200000, 0, 50000, 1, "archived");
    store.ingestSealedChunk(sid, archived);
    ASSERT_EQ(drainOne(q, store, true), archived);
    store.confirmPersisted(sid, 100000);

    auto* hot = new chl::StoryChunk("chron", "story", sid, 0, 200000, 64);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 0, 1, 0, "also archived")), 1);
    for(chl::chrono_index index = 0; index < 100000; ++index)
    {
        ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 100000, 1, index, "hot")), 1);
    }
    store.ingestSealedChunk(sid, hot);

    // A tail resumes in the middle of 100,000 events at one tick.
    auto const [tail_page, tail_visits] =
            chl::KeeperChunkRetentionStoreTestAccess::fetchCountingVisits(store,
                                                                          sid,
                                                                          100000,
                                                                          afterEvent(100000, 1, 49999));
    EXPECT_TRUE(tail_page.truncated);
    EXPECT_TRUE(tail_page.events.empty());
    ASSERT_EQ(tail_page.unconfirmed_events.size(), 1u);
    EXPECT_EQ(tail_page.unconfirmed_events.front().index(), 50000u);
    EXPECT_EQ(tail_visits, 2u);

    // A replay seeks past the archived prefix and checks the single hot
    // copy below W against the archived chunk before serving its page.
    auto const [replay_page, replay_visits] =
            chl::KeeperChunkRetentionStoreTestAccess::fetchCountingVisits(store, sid, 0, {});
    EXPECT_TRUE(replay_page.truncated);
    EXPECT_TRUE(replay_page.events.empty());
    ASSERT_EQ(replay_page.unconfirmed_events.size(), 1u);
    EXPECT_EQ(replay_page.unconfirmed_events.front().time(), 100000u);
    EXPECT_EQ(replay_page.unconfirmed_events.front().index(), 0u);
    EXPECT_EQ(replay_visits, 3u);
}

// No start identity, including a time with client id and index filled in but
// has_id clear, is the same reply fetchRange gave before the argument existed.
TEST(KeeperChunkRetentionStore, FetchRangeWithoutAStartIdentityMatchesTheUnfilteredRange)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    auto* chunk = new chl::StoryChunk("chron", "story", sid, 400, 700, 64);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 400, 1, 0, "earlier")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 0, 0, "zero")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 0, "c1i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 1, "c1i1")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 600, 1, 0, "later")), 1);
    store.ingestSealedChunk(sid, chunk);

    auto plain = store.fetchRange(sid, 0, 1000, 1000);
    ASSERT_EQ(plain.unconfirmed_events.size(), 5u);
    EXPECT_EQ(plain.unconfirmed_events[0].getRecord(), "earlier");
    EXPECT_EQ(plain.unconfirmed_events[1].getRecord(), "zero");
    EXPECT_EQ(plain.unconfirmed_events[2].getRecord(), "c1i0");
    EXPECT_EQ(plain.unconfirmed_events[3].getRecord(), "c1i1");
    EXPECT_EQ(plain.unconfirmed_events[4].getRecord(), "later");
    EXPECT_FALSE(plain.truncated);

    auto none = store.fetchRange(sid, 0, 1000, 1000, chl::TailPosition{});
    expectSameFetch(plain, none);

    // has_id is false, so the time and the filled-in client id and index are
    // not an identity. The event at (500, 0, 0) stays in the reply.
    chl::TailPosition idless{500, false, 0, 0};
    auto at_time = store.fetchRange(sid, 0, 1000, 1000, idless);
    expectSameFetch(plain, at_time);

    chl::TailPosition filled{500, false, 9, 3};
    auto ignored = store.fetchRange(sid, 0, 1000, 1000, filled);
    expectSameFetch(plain, ignored);
}

// The identity is not a key the store holds. The reply still starts strictly
// after it in (time, client id, index) order, as it would if that event were
// retained.
TEST(KeeperChunkRetentionStore, FetchRangeWithAStartIdentityThatIsNotHeldStartsAfterIt)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;
    auto* chunk = new chl::StoryChunk("chron", "story", sid, 400, 700, 64);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 0, "c1i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 1, 1, "c1i1")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 500, 2, 0, "c2i0")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(sid, 600, 1, 0, "later")), 1);
    store.ingestSealedChunk(sid, chunk);

    // (500, client 1, index 5) is after both of client 1's events and before
    // client 2. No retained event has that key.
    auto response = store.fetchRange(sid, 0, 1000, 1000, afterEvent(500, 1, 5));
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 2u);
    EXPECT_EQ(response.unconfirmed_events[0].time(), 500u);
    EXPECT_EQ(response.unconfirmed_events[0].getClientId(), 2u);
    EXPECT_EQ(response.unconfirmed_events[0].index(), 0u);
    EXPECT_EQ(response.unconfirmed_events[0].getRecord(), "c2i0");
    EXPECT_EQ(response.unconfirmed_events[1].getRecord(), "later");
    EXPECT_FALSE(response.truncated);
}

// A time below start cannot drop an event of [start, end). A time at or after
// end drops all of them, and the cap does not fire on events that were not
// requested.
TEST(KeeperChunkRetentionStore, FetchRangeWithAStartIdentityOutsideTheRequestedRange)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;

    auto* acknowledged = new chl::StoryChunk("chron", "story", sid, 400, 600, 64);
    ASSERT_EQ(acknowledged->insertEvent(chl::LogEvent(sid, 450, 1, 0, "before")), 1);
    ASSERT_EQ(acknowledged->insertEvent(chl::LogEvent(sid, 500, 1, 0, "ack")), 1);
    store.ingestSealedChunk(sid, acknowledged);
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);

    auto* hot = new chl::StoryChunk("chron", "story", sid, 600, 800, 64);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 600, 1, 0, "hot")), 1);
    ASSERT_EQ(hot->insertEvent(chl::LogEvent(sid, 750, 1, 0, "after")), 1);
    store.ingestSealedChunk(sid, hot);

    auto plain = store.fetchRange(sid, 500, 700, 1000);
    ASSERT_EQ(plain.events.size(), 1u);
    EXPECT_EQ(plain.events[0].getRecord(), "ack");
    ASSERT_EQ(plain.unconfirmed_events.size(), 1u);
    EXPECT_EQ(plain.unconfirmed_events[0].getRecord(), "hot");
    EXPECT_FALSE(plain.truncated);

    // identity time 400 is below start 500, so the range is unchanged
    auto below = store.fetchRange(sid, 500, 700, 1000, afterEvent(400, 9, 9));
    expectSameFetch(plain, below);

    // at end, and past end. max_events is 1: counting the in-range events the
    // identity excludes would set truncated.
    auto at_end = store.fetchRange(sid, 500, 700, 1, afterEvent(700, 0, 0));
    EXPECT_TRUE(at_end.events.empty());
    EXPECT_TRUE(at_end.unconfirmed_events.empty());
    EXPECT_FALSE(at_end.truncated);
    EXPECT_EQ(at_end.hot_floor, plain.hot_floor);

    auto past_end = store.fetchRange(sid, 500, 700, 1, afterEvent(800, 1, 0));
    EXPECT_TRUE(past_end.events.empty());
    EXPECT_TRUE(past_end.unconfirmed_events.empty());
    EXPECT_FALSE(past_end.truncated);
    EXPECT_EQ(past_end.hot_floor, plain.hot_floor);
}

// One EventSequence stored in two chunks is one event. Naming it drops that
// single copy; the next event, also stored in both chunks, is served once.
TEST(KeeperChunkRetentionStore, FetchRangeDropsAStartIdentityHeldInTwoChunksOnce)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100);
    chl::StoryId sid = 7;

    auto* first = new chl::StoryChunk("chron", "story", sid, 400, 700, 64);
    ASSERT_EQ(first->insertEvent(chl::LogEvent(sid, 500, 1, 0, "id-first")), 1);
    ASSERT_EQ(first->insertEvent(chl::LogEvent(sid, 500, 1, 1, "next-first")), 1);
    store.ingestSealedChunk(sid, first);

    auto* second = new chl::StoryChunk("chron", "story", sid, 400, 700, 64);
    ASSERT_EQ(second->insertEvent(chl::LogEvent(sid, 500, 1, 0, "id-second")), 1);
    ASSERT_EQ(second->insertEvent(chl::LogEvent(sid, 500, 1, 1, "next-second")), 1);
    store.ingestSealedChunk(sid, second);

    auto response = store.fetchRange(sid, 0, 1000, 1000, afterEvent(500, 1, 0));
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 1u);
    EXPECT_EQ(response.unconfirmed_events[0].time(), 500u);
    EXPECT_EQ(response.unconfirmed_events[0].getClientId(), 1u);
    EXPECT_EQ(response.unconfirmed_events[0].index(), 1u);
    std::string const& record = response.unconfirmed_events[0].getRecord();
    EXPECT_TRUE(record == "next-first" || record == "next-second");
    EXPECT_FALSE(response.truncated);
}

TEST(KeeperChunkRetentionStore, VisibilityDelayStartsWhenTheChunkIsWritten)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100, 0, false, std::chrono::milliseconds(300));
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    // sealed well before the grapher acknowledges it
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 200);

    auto response = store.fetchRange(sid, 0, 1000, 1000);
    EXPECT_TRUE(response.events.empty());
    EXPECT_EQ(response.unconfirmed_events.size(), 3u);
}

TEST(KeeperChunkRetentionStore, DurableChunkIsFreedOnlyOnceTheVisibilityDelayHasPassed)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 100, 0, false, std::chrono::milliseconds(300));
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    ASSERT_NE(drainOne(q, store, /*transfer_ok=*/true), nullptr);
    store.confirmPersisted(sid, 200);
    store.releaseStoryTail(sid);

    // durable, but a player may not see the file yet
    EXPECT_EQ(store.freeDurableChunks(), 0u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    // waiting out the delay is not a stall
    EXPECT_EQ(store.requeueStalled(std::chrono::seconds(0)), 0u);
    EXPECT_EQ(q.size(), 0);

    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    // no further report comes for this chunk; the sweep frees it
    EXPECT_EQ(store.freeDurableChunks(), 1u);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// ---- concurrency: seal, drain, watermark, re-send and reads at once --------
//
// In the keeper these run on different threads against one store: the seal
// path ingests, the extraction streams deliver drain outcomes, the admin
// service applies watermark reports, the data-collection loop re-sends stalled
// chunks, and recording-service threads serve tail and range reads. A chunk
// freed by one path while another still holds it is a use-after-free or a
// double free. This drives all of them together, checks that every read sees
// intact events, and that the store drains down to the tail once W covers
// everything. Run under AddressSanitizer to turn a lifetime bug into a report.

TEST(KeeperChunkRetentionStore, ConcurrentSealDrainConfirmResendAndReads)
{
    ensureLogger();
    constexpr int kStories = 2;
    constexpr int kChunksPerStory = 300;
    constexpr int kEventsPerChunk = 8;
    constexpr std::size_t kTailCapacity = 16; // the last two chunks of a story
    constexpr uint64_t kSpan = 100;
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, kTailCapacity);

    std::atomic<bool> producing{true};
    std::atomic<bool> stop{false};
    std::atomic<int> read_errors{0};
    std::atomic<uint64_t> deliveries{0};
    std::atomic<uint64_t> sealed_end[kStories];
    for(auto& end: sealed_end) { end = 0; }

    // chunk i of a story spans [i*kSpan, (i+1)*kSpan); event e sits at
    // i*kSpan + e with record "c<i>#<e>", so a read can check each event
    auto checkEvent = [&](chl::LogEvent const& event)
    {
        uint64_t const time = event.time();
        if(event.getRecord() != "c" + std::to_string(time / kSpan) + "#" + std::to_string(time % kSpan))
        {
            read_errors++;
        }
    };

    std::vector<std::thread> writers;
    for(int s = 0; s < kStories; ++s)
    {
        writers.emplace_back(
                [&, s]
                {
                    chl::StoryId const sid = 100 + s;
                    for(int i = 0; i < kChunksPerStory; ++i)
                    {
                        uint64_t const start = kSpan * i;
                        store.ingestSealedChunk(sid,
                                                makeChunk(sid,
                                                          start,
                                                          start + kSpan,
                                                          start,
                                                          kEventsPerChunk,
                                                          1,
                                                          "c" + std::to_string(i)));
                        sealed_end[s] = start + kSpan;
                    }
                });
    }

    std::vector<std::thread> workers;
    for(int d = 0; d < 2; ++d)
    {
        workers.emplace_back(
                [&]
                {
                    while(!stop)
                    {
                        chl::StoryChunk* chunk = q.ejectStoryChunk();
                        if(chunk == nullptr)
                        {
                            std::this_thread::sleep_for(std::chrono::microseconds(50));
                            continue;
                        }
                        // a third of the deliveries fail while the writers run
                        if(producing && deliveries.fetch_add(1) % 3 == 0)
                        {
                            store.markSendFailed(chunk);
                        }
                        else
                        {
                            store.markShipped(chunk);
                        }
                    }
                });
    }
    workers.emplace_back(
            [&]
            {
                // W trails the seal point; every seventh report lags behind
                // what was already reported and must be ignored
                for(uint64_t report = 1; !stop; ++report)
                {
                    for(int s = 0; s < kStories; ++s)
                    {
                        uint64_t const w = sealed_end[s];
                        store.confirmPersisted(100 + s, (report % 7 == 0) ? w / 2 : w);
                    }
                    std::this_thread::sleep_for(std::chrono::microseconds(200));
                }
            });
    workers.emplace_back(
            [&]
            {
                while(!stop)
                {
                    store.requeueStalled(std::chrono::seconds(0));
                    std::this_thread::sleep_for(std::chrono::microseconds(500));
                }
            });
    for(int r = 0; r < 2; ++r)
    {
        workers.emplace_back(
                [&, r]
                {
                    chl::StoryId const sid = 100 + r % kStories;
                    while(!stop)
                    {
                        for(auto const& event: store.getTailEvents(sid, store.getTailSequences(sid, kTailCapacity)))
                        {
                            checkEvent(event);
                        }
                        auto const response = store.fetchRange(sid, 0, UINT64_MAX, 100000);
                        auto const& events = response.events;
                        for(std::size_t i = 0; i < events.size(); ++i)
                        {
                            checkEvent(events[i]);
                            if(i > 0 && events[i - 1].time() >= events[i].time())
                            {
                                read_errors++;
                            }
                        }
                        if(!events.empty() && response.hot_floor > events.front().time())
                        {
                            read_errors++;
                        }
                    }
                });
    }

    for(auto& writer: writers) { writer.join(); }
    producing = false;

    // failed sends are re-sent and shipped, W covers every sealed chunk, and
    // all but the chunks the tail still indexes get freed
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    bool drained = false;
    while(!drained && std::chrono::steady_clock::now() < deadline)
    {
        drained = true;
        for(int s = 0; s < kStories; ++s)
        {
            drained = drained && store.retainedChunkCount(100 + s) == kTailCapacity / kEventsPerChunk;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    stop = true;
    for(auto& worker: workers) { worker.join(); }
    // hand back anything a last re-send left in the queue
    while(chl::StoryChunk* chunk = q.ejectStoryChunk()) { store.markShipped(chunk); }

    EXPECT_TRUE(drained);
    EXPECT_EQ(read_errors, 0);
    for(int s = 0; s < kStories; ++s)
    {
        EXPECT_EQ(store.retainedChunkCount(100 + s), kTailCapacity / kEventsPerChunk);
        EXPECT_EQ(store.knownPersisted(100 + s), kSpan * kChunksPerStory);
    }
}

// ---- destroyed stories ---------------------------------------------------
//
// A grapher that has destroyed a story deletes its archive files and refuses
// every chunk that arrives afterwards, so the receipts of the chunks this
// keeper holds can never settle. The grapher's last report for the story
// carries kStoryDroppedWatermark, and the keeper lets the story go.

TEST(KeeperChunkRetentionStore, DropReportFreesEveryChunkOfTheStory)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10); // a tail that still holds the events
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 3, 1, "B"));
    shipWithReceipt(q, store, kGrapher, 2);
    ASSERT_EQ(store.retainedChunkCount(sid), 2u);

    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 2, {1, 2}));

    // freed although both receipts were still pending and W never covered them
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
    EXPECT_TRUE(store.getTailSequences(sid, 10).empty());
    // the story is forgotten, not remembered at the drop watermark
    EXPECT_EQ(store.knownPersisted(sid), 0u);
}

TEST(KeeperChunkRetentionStore, DropReportLeavesOtherStoriesAlone)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId dropped = 7;
    chl::StoryId kept = 8;
    store.ingestSealedChunk(dropped, makeChunk(dropped, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.ingestSealedChunk(kept, makeChunk(kept, 100, 200, 100, 3, 2, "B"));
    shipWithReceipt(q, store, kGrapher, 1);

    store.applyReport(dropped, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 1));

    EXPECT_EQ(store.retainedChunkCount(dropped), 0u);
    EXPECT_EQ(store.retainedChunkCount(kept), 1u);
    EXPECT_EQ(store.getTailSequences(kept, 10).size(), 3u);
}

TEST(KeeperChunkRetentionStore, DropReportLeavesAChunkTheExtractionQueueStillOwns)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A")); // stashed, still queued

    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));

    // freeing it here would dangle the pointer the drain thread is about to use
    ASSERT_EQ(q.size(), 1);
    // the drain callback finds no story and disposes of the chunk itself
    EXPECT_NE(drainOne(q, store, true), nullptr);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// The queued chunk's bytes leave the retention total with the story, not with
// the pointer: once its state is erased nothing else knows how much it counted.
TEST(KeeperChunkRetentionStore, DropReportReturnsTheBytesOfAQueuedChunk)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A")); // stashed, still queued
    ASSERT_GT(store.retainedByteCount(), 0u);

    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));
    EXPECT_NE(drainOne(q, store, true), nullptr);

    EXPECT_EQ(store.retainedByteCount(), 0u);
}

TEST(KeeperChunkRetentionStore, StoryRecreatedAfterADropRetainsAgain)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 1));
    ASSERT_EQ(store.retainedChunkCount(sid), 0u);

    // the same name acquired again (start_story_recording clears the drop):
    // the keeper must hold the new chunk until the new grapher watermark
    // covers it, and must not treat the old drop watermark as covering it
    store.clearDroppedStory(sid);
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 3, 1, "C"));
    shipWithReceipt(q, store, kGrapher, 2);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(store.knownPersisted(sid), 0u);

    store.applyReport(sid, watermarkReport(400, kGrapher, 2));
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

// A keeper keeps sealing chunks of a story for as long as its own pipeline
// holds events, which outlives the destroy: the drop report routinely arrives
// while events of the destroyed story are still unsealed here. Retaining what
// seals afterwards puts the store straight back where the drop found it, since
// the grapher refuses every one of them.

TEST(KeeperChunkRetentionStore, ChunkSealedAfterADropIsNotRetained)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));

    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));

    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
    EXPECT_EQ(q.size(), 0); // and not sent: the grapher would refuse it
    EXPECT_TRUE(store.getTailSequences(sid, 10).empty());
}

TEST(KeeperChunkRetentionStore, StoryAcquiredAgainAfterADropRetainsOnceMore)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));

    // the keeper is told to record the story again: a new incarnation of the id
    store.clearDroppedStory(sid);
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 3, 1, "new"));

    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(q.size(), 1);
    drainOne(q, store, true);
}

TEST(KeeperChunkRetentionStore, ADropIsForgottenAfterItsTimeToLive)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    // a drop is remembered only long enough to cover the chunks still sealing
    chl::KeeperChunkRetentionStore store(q, 10, 0, false, std::chrono::milliseconds(0), std::chrono::milliseconds(40));
    chl::StoryId sid = 7;
    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "late"));
    ASSERT_EQ(store.retainedChunkCount(sid), 0u);

    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    store.ingestSealedChunk(sid, makeChunk(sid, 300, 400, 300, 3, 1, "after"));

    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    drainOne(q, store, true);
}

// ---- WalObserver hooks -------------------------------------------------------
//
// The keeper's WAL releases a durable event's record the first time the
// grapher confirms the chunk holding it written, not when the store frees the
// chunk: a confirmed chunk can stay retained for tail reads long after, and
// waiting for the free would tie the WAL's size to tail_capacity. A destroyed
// story, a chunk sealed after its story was destroyed and an event the
// pipeline drops release their records too.

// Records every call, copying the chunk's identities at call time: the store
// may free the chunk right after the hook returns.
struct RecordingWalObserver: public chl::WalObserver
{
    struct ChunkCall
    {
        chl::StoryId story;
        uint64_t start;
        uint64_t end;
        std::vector<chl::EventSequence> events;
    };

    static ChunkCall chunkCall(chl::StoryId story, chl::StoryChunk const& chunk)
    {
        ChunkCall call{story, chunk.getStartTime(), chunk.getEndTime(), {}};
        for(auto it = chunk.begin(); it != chunk.end(); ++it) { call.events.push_back(it->first); }
        return call;
    }

    void chunkWritten(chl::StoryId story, chl::StoryChunk const& chunk) override
    {
        written.push_back(chunkCall(story, chunk));
    }
    void chunkDiscarded(chl::StoryId story, chl::StoryChunk const& chunk) override
    {
        discarded.push_back(chunkCall(story, chunk));
    }
    void eventDiscarded(chl::StoryId story, chl::EventSequence const& event) override
    {
        discardedEvents.emplace_back(story, event);
    }
    void storyDropped(chl::StoryId story) override { dropped.push_back(story); }

    std::vector<ChunkCall> written;
    std::vector<ChunkCall> discarded;
    std::vector<std::pair<chl::StoryId, chl::EventSequence>> discardedEvents;
    std::vector<chl::StoryId> dropped;
};

TEST(KeeperChunkRetentionStore, WalHookFiresOnceAtFirstConfirmation)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10); // the tail keeps the chunk after it is written
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    EXPECT_TRUE(wal.written.empty()); // acked, but W does not cover it yet

    // the stall timer sends it again before the report that settles receipt 1
    ASSERT_EQ(store.requeueStalled(std::chrono::seconds(0)), 1u);
    store.applyReport(sid, watermarkReport(200, kGrapher, 1));
    ASSERT_EQ(wal.written.size(), 1u);
    EXPECT_EQ(wal.written[0].story, sid);
    EXPECT_EQ(wal.written[0].start, 100u);
    EXPECT_EQ(wal.written[0].end, 200u);
    EXPECT_EQ(wal.written[0].events,
              (std::vector<chl::EventSequence>{chl::EventSequence{100, 1, 0},
                                               chl::EventSequence{101, 1, 1},
                                               chl::EventSequence{102, 1, 2}}));

    // the re-send lands under a receipt that is pending, then settles: the
    // chunk is confirmed a second time, its records were already released
    shipWithReceipt(q, store, kGrapher, 2);
    store.applyReport(sid, watermarkReport(200, kGrapher, 2, {2}));
    store.applyReport(sid, watermarkReport(300, kGrapher, 2));
    store.confirmPersisted(sid, 300);
    store.freeDurableChunks();
    EXPECT_EQ(wal.written.size(), 1u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    // nor when the tail lets go of it and the store frees it
    store.releaseStoryTail(sid);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
    EXPECT_EQ(wal.written.size(), 1u);
    EXPECT_TRUE(wal.discarded.empty());
    EXPECT_TRUE(wal.dropped.empty());
}

// durable_cap_mb is checked against the unconfirmed bytes: a chunk leaves them
// when the grapher confirms it, though the tail index keeps it in memory, or
// when its story is destroyed before that.
TEST(KeeperChunkRetentionStore, UnconfirmedBytesLeaveAtConfirmationNotAtFree)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10); // the tail keeps the chunk after it is written
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    std::size_t const bytes = store.retainedByteCount();
    ASSERT_GT(bytes, 0u);
    EXPECT_EQ(store.unconfirmedByteCount(), bytes);

    shipWithReceipt(q, store, kGrapher, 1);
    EXPECT_EQ(store.unconfirmedByteCount(), bytes); // acked, but W does not cover it yet

    store.applyReport(sid, watermarkReport(200, kGrapher, 1));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(store.retainedByteCount(), bytes);
    EXPECT_EQ(store.unconfirmedByteCount(), 0u);

    store.releaseStoryTail(sid);
    EXPECT_EQ(store.retainedByteCount(), 0u);
    EXPECT_EQ(store.unconfirmedByteCount(), 0u);

    // destroyed before it was confirmed, while it was still queued
    chl::StoryId other = 8;
    store.ingestSealedChunk(other, makeChunk(other, 100, 200, 100, 3, 1, "B"));
    EXPECT_EQ(store.unconfirmedByteCount(), bytes);
    store.applyReport(other, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 0));
    EXPECT_NE(drainOne(q, store, true), nullptr);
    EXPECT_EQ(store.retainedByteCount(), 0u);
    EXPECT_EQ(store.unconfirmedByteCount(), 0u);
}

TEST(KeeperChunkRetentionStore, WalHookWaitsForReceiptSettlement)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 5);

    // W covers the chunk, but the grapher has not written receipt 5's events
    store.applyReport(sid, watermarkReport(300, kGrapher, 5, {5}));
    EXPECT_TRUE(wal.written.empty());
    // nor does a receipt view from another grapher instance settle it
    store.applyReport(sid, watermarkReport(300, kGrapher + 1, 50));
    EXPECT_TRUE(wal.written.empty());
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);

    store.applyReport(sid, watermarkReport(300, kGrapher, 5));
    EXPECT_EQ(wal.written.size(), 1u);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
}

TEST(KeeperChunkRetentionStore, WalHookWaitsForTheWatermark)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);

    // receipt settled, W short of the chunk's end
    store.applyReport(sid, watermarkReport(199, kGrapher, 1));
    EXPECT_TRUE(wal.written.empty());

    store.applyReport(sid, watermarkReport(200, kGrapher, 1));
    EXPECT_EQ(wal.written.size(), 1u);
}

TEST(KeeperChunkRetentionStore, WalHookFiresBeforeTheTailReleasesTheChunk)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    chl::StoryId sid = 7;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.applyReport(sid, watermarkReport(200, kGrapher, 1));

    // released to the WAL while the chunk is still indexed and served
    ASSERT_EQ(wal.written.size(), 1u);
    EXPECT_EQ(store.retainedChunkCount(sid), 1u);
    EXPECT_EQ(store.getTailSequences(sid, 10).size(), 3u);
    EXPECT_EQ(store.getTailEvents(sid, {chl::EventSequence{101, 1, 1}}).size(), 1u);
}

TEST(KeeperChunkRetentionStore, WalHookOnDropAndOnDiscardedSealedChunk)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    chl::StoryId sid = 7;
    chl::StoryId other = 8;
    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.ingestSealedChunk(other, makeChunk(other, 100, 200, 100, 3, 2, "B"));
    shipWithReceipt(q, store, kGrapher, 1);

    store.applyReport(sid, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 1, {1}));
    EXPECT_EQ(wal.dropped, (std::vector<chl::StoryId>{sid}));
    // the drop releases the story's records; its freed chunks were never written
    EXPECT_TRUE(wal.written.empty());
    EXPECT_TRUE(wal.discarded.empty());
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);

    // a chunk of the destroyed story that seals afterwards is deleted unwritten
    store.ingestSealedChunk(sid, makeChunk(sid, 200, 300, 200, 2, 1, "late"));
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);
    ASSERT_EQ(wal.discarded.size(), 1u);
    EXPECT_EQ(wal.discarded[0].story, sid);
    EXPECT_EQ(wal.discarded[0].start, 200u);
    EXPECT_EQ(wal.discarded[0].events,
              (std::vector<chl::EventSequence>{chl::EventSequence{200, 1, 0}, chl::EventSequence{201, 1, 1}}));

    // the other story is untouched and still releases on confirmation
    EXPECT_TRUE(wal.written.empty());
    store.applyReport(other, watermarkReport(200, kGrapher, 1));
    ASSERT_EQ(wal.written.size(), 1u);
    EXPECT_EQ(wal.written[0].story, other);
    EXPECT_EQ(wal.dropped.size(), 1u);
}

TEST(KeeperChunkRetentionStore, WalHookForwardsAPipelineDiscard)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);

    store.eventDiscarded(7, chl::EventSequence{150, 3, 4});

    ASSERT_EQ(wal.discardedEvents.size(), 1u);
    EXPECT_EQ(wal.discardedEvents[0].first, 7u);
    EXPECT_EQ(wal.discardedEvents[0].second, (chl::EventSequence{150, 3, 4}));
    EXPECT_EQ(store.retainedChunkCount(7), 0u);
}

// Every path a hook sits on, with no observer set (the WAL off): the store
// keeps and frees what it did before the hooks, and nothing reaches an
// observer that was set and then cleared.
TEST(KeeperChunkRetentionStore, NoObserverChangesNothing)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 10);
    RecordingWalObserver wal;
    store.setWalObserver(&wal);
    store.setWalObserver(nullptr);
    chl::StoryId sid = 7;
    chl::StoryId dropped = 8;

    store.ingestSealedChunk(sid, makeChunk(sid, 100, 200, 100, 3, 1, "A"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.applyReport(sid, watermarkReport(200, kGrapher, 1));
    EXPECT_EQ(store.retainedChunkCount(sid), 1u); // still indexed
    store.releaseStoryTail(sid);
    EXPECT_EQ(store.retainedChunkCount(sid), 0u);

    store.ingestSealedChunk(dropped, makeChunk(dropped, 100, 200, 100, 3, 1, "B"));
    shipWithReceipt(q, store, kGrapher, 1);
    store.applyReport(dropped, watermarkReport(chl::kStoryDroppedWatermark, kGrapher, 1, {1}));
    EXPECT_EQ(store.retainedChunkCount(dropped), 0u);
    store.ingestSealedChunk(dropped, makeChunk(dropped, 200, 300, 200, 3, 1, "late"));
    EXPECT_EQ(store.retainedChunkCount(dropped), 0u);
    EXPECT_EQ(q.size(), 0);
    store.eventDiscarded(sid, chl::EventSequence{150, 1, 0});

    EXPECT_TRUE(wal.written.empty());
    EXPECT_TRUE(wal.discarded.empty());
    EXPECT_TRUE(wal.discardedEvents.empty());
    EXPECT_TRUE(wal.dropped.empty());
    EXPECT_EQ(store.retainedByteCount(), 0u);
}
