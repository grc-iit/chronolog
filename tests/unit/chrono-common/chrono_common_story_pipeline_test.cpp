#include <gtest/gtest.h>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <vector>

#include <ReceiptTracker.h>
#include <StoryPipeline.h>
#include <StoryChunkIngestionHandle.h>
#include <StoryChunkExtractionQueue.h>

namespace chl = chronolog;

// The chunks extractDecayedStoryChunks hands out belong to the caller; this
// deletes them when the test ends, also when an assertion returns early.
struct ExtractedChunks: std::vector<chl::StoryChunk*>
{
    ExtractedChunks() = default;
    ExtractedChunks(ExtractedChunks const&) = delete;
    ExtractedChunks& operator=(ExtractedChunks const&) = delete;
    ~ExtractedChunks()
    {
        for(auto* chunk: *this) delete chunk;
    }
};

// init chronolog logger
static void initLogger()
{
    int ret = chl::chrono_monitor::initialize("console", "", chronolog::LogLevel::debug, "unit_test_logger");
    ASSERT_EQ(ret, 0);
}

static constexpr uint64_t NS = 1000000000ULL;

/* ----------------------------------
   Tests on constructor
   ---------------------------------- */

TEST(StoryPipeline_TestConstructors, testValidEmptyInit)
{
    initLogger();
    EXPECT_NO_THROW({ chl::StoryPipeline p("C", "S", 1, 0, 1, 1); });
}

// We set the starttime as the granularity boundary
// the pipeline should keep that starttime and allocate the three chunks of the expected size
TEST(StoryPipeline_TestConstructors, testOnBoundaryStartTime)
{
    initLogger();

    uint64_t startNs = 9ULL * NS; // 9s
    uint16_t granS = 3;           // seconds
    uint16_t windowS = 1;         // second

    ASSERT_NO_THROW({
        chl::StoryPipeline p("C", "S", 1, startNs, granS, windowS);

        // TimelineStart should be exactly 9e9
        EXPECT_EQ(p.TimelineStart(), startNs);

        // There should be three chunks of granS seconds each
        uint64_t spanNs = p.TimelineEnd() - p.TimelineStart();
        EXPECT_EQ(spanNs / NS, static_cast<uint64_t>(granS * 3));
    });
}

// Here we set the starttime as not the granularity boundary
// In this case the start time should be rounded to the previous boundary
// And again the three chunks of the expected size should be allocated as expected
TEST(StoryPipeline_TestConstructors, testNonBoundaryRounding)
{
    initLogger();

    uint64_t startNs = 5500000000ULL; // 5.5 s
    uint16_t granS = 3;               // seconds
    uint16_t windowS = 1;             // seconds

    ASSERT_NO_THROW({
        chl::StoryPipeline p("C", "S", 2, startNs, granS, windowS);

        // 5.5 % 3 = 2.5 should be rounded down to 3
        const uint64_t expectedStart = 3ULL * NS;
        EXPECT_EQ(p.TimelineStart(), expectedStart);

        // total span should be 3 chunks of granS seconds each
        uint64_t spanNs = p.TimelineEnd() - p.TimelineStart();
        EXPECT_EQ(spanNs / NS, static_cast<uint64_t>(granS * 3));
    });
}

// We set the start time as very large (near max)
// The pipeline should still allocate three chunks without overflow
TEST(StoryPipeline_TestConstructors, testHugeStoryStartTimeNoOverflow)
{
    initLogger();

    // pick the largest possible starttime
    uint64_t max64 = std::numeric_limits<uint64_t>::max();
    uint64_t granNs = 1ULL * NS;
    uint64_t maxIntervals = max64 / granNs;
    ASSERT_GE(maxIntervals, 3ULL);

    // set starttime duch that we have space for the added three chunks within max64 limit
    uint64_t startTime = (maxIntervals - 3) * granNs;

    chl::StoryPipeline p("C", "S", 3, startTime, 1, 1);
    EXPECT_EQ(p.TimelineStart(), startTime);

    // timelineEnd = startTime + 3 * granNs and <= max64
    uint64_t expectedEnd = startTime + 3 * granNs;
    EXPECT_EQ(p.TimelineEnd(), expectedEnd);
    EXPECT_LE(p.TimelineEnd(), max64);

    // exactly three chunks of size granNs
    uint64_t spanNs = p.TimelineEnd() - p.TimelineStart();
    EXPECT_EQ(spanNs / NS, 3ULL);
}


/* ----------------------------------
   Tests on getActiveIngestionHandle()
   ---------------------------------- */

// Test that a new storypipeline returns a non null ingestion handle with empty active and passive deques
TEST(StoryPipeline_TestGetActiveIngestionHandle, testNonNullHandleEmptyDeques)
{
    initLogger();

    chl::StoryPipeline pipeline("C", "S", 1, 0, 1, 1);

    auto* handle = pipeline.getActiveIngestionHandle();
    ASSERT_NE(handle, nullptr);
    EXPECT_TRUE(handle->getActiveDeque().empty());
    EXPECT_TRUE(handle->getPassiveDeque().empty());
}

/* ----------------------------------
  Tests on collectIngestedEvents()
  ---------------------------------- */

// test when there is no chunk we have all empty valid queues
TEST(StoryPipeline_TestCollectIngestedEvents, testNoChunkValid)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    ASSERT_TRUE(h->getActiveDeque().empty());
    EXPECT_NO_THROW(p.collectIngestedEvents());
    EXPECT_TRUE(h->getActiveDeque().empty());
    EXPECT_TRUE(h->getPassiveDeque().empty());
}

// A pipeline destroyed without finalize() frees its ingestion handle and the
// chunks still queued in it (one per deque here). Under AddressSanitizer a
// leak of either fails this test; the owners in the grapher and the player
// always unhook the handle and call finalize() first.
TEST(StoryPipeline_TestDestructor, testDestroyWithoutFinalizeFreesQueuedChunks)
{
    initLogger();
    auto* p = new chl::StoryPipeline("C", "S", 1, 0, 1, 1);
    auto* h = p->getActiveIngestionHandle();
    auto* active = new chl::StoryChunk("C", "S", 1, 0, NS);
    active->insertEvent(chl::LogEvent(1, 500, 1, 0, "queued active"));
    h->getActiveDeque().push_back(active);
    auto* passive = new chl::StoryChunk("C", "S", 1, 0, NS);
    passive->insertEvent(chl::LogEvent(1, 600, 1, 1, "queued passive"));
    h->getPassiveDeque().push_back(passive);
    EXPECT_NO_THROW(delete p);
}

// Insert an empty storychunk, collectIngestedEvents should remove and delete the chunk without action
// Both the dequeues should be empty
TEST(StoryPipeline_TestCollectIngestedEvents, testSingleEmptyChunk)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* chunk = new chl::StoryChunk("C", "S", 1, 0, 1);
    h->getActiveDeque().push_back(chunk);

    p.collectIngestedEvents();
    EXPECT_TRUE(h->getActiveDeque().empty());
    EXPECT_TRUE(h->getPassiveDeque().empty());
}

// Insert a non empty story chunk
// collectIngestedEvents should merge the event into the pipeline and delete the chunk
TEST(StoryPipeline_TestCollectIngestedEvents, testSingleNonEmptyChunk)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 14, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* chunk = new chl::StoryChunk("C", "S", 14, 0, 1);
    chunk->insertEvent(chl::LogEvent(14, 0, 0, 0, "test"));
    ASSERT_FALSE(chunk->empty());
    h->getActiveDeque().push_back(chunk);

    EXPECT_NO_THROW(p.collectIngestedEvents());
    EXPECT_TRUE(h->getActiveDeque().empty());
    EXPECT_TRUE(h->getPassiveDeque().empty());
}

// Try to push a nullptr to active queue
// Ensure that collectIngestedEvents ignores it
TEST(StoryPipeline_TestCollectIngestedEvents, testNullptrInActiveDeque)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 15, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    h->getActiveDeque().push_back(nullptr);

    EXPECT_NO_THROW(p.collectIngestedEvents());
    EXPECT_TRUE(h->getActiveDeque().empty());
    EXPECT_TRUE(h->getPassiveDeque().empty());
}

/* ----------------------------------
  Tests on extractDecayedStoryChunks()
  ---------------------------------- */

// We will call extract before the decay threshold and confirm that no chunks are extracted
TEST(StoryPipeline_TestExtractDecayedChunks, testEmptyExtract)
{
    initLogger();
    // gran 1s, window 1s, the timeline of the pipeline is [0,3*NS)
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    ExtractedChunks q;
    p.extractDecayedStoryChunks(2 * NS - 1, q);
    EXPECT_EQ(q.size(), 0);
}

// We create a pipeline that will group the log events into 1s time windows
// then create a small chunk with a single event
// Now we call extractdecayedchunks at the time when it would have expired so it gets put in the extraction queue
TEST(StoryPipeline_TestExtractDecayedChunks, testExtractSmallAfterDecay)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    chl::StoryChunk c("C", "S", 1, 0, 1000);
    c.insertEvent(chl::LogEvent(1, 500, 1, 0, "test"));
    p.mergeEvents(c);

    ExtractedChunks q;
    p.extractDecayedStoryChunks(2 * NS + 1, q);
    EXPECT_EQ(q.size(), 1);
}


// We call extract at exactly the decay boundary
// BUG -> Gets stuck indefinitely
// TEST(StoryPipeline_TestExtractDecayedChunks, testExtractAtBoundary) {
//     initLogger();
//     chl::StoryPipeline p(q, "C", "S", 1, 0, 1, 1);

//     chl::StoryChunk c("C","S",1, 0, 1000);
//     c.insertEvent(chl::LogEvent(1, 500, 1, 0, "boundary"));
//     p.mergeEvents(c);

//     // call at boundary
//     p.extractDecayedStoryChunks(2*NS); // BUG-> code gets stuck here indefinitely, should ideally return something?

//     EXPECT_EQ(q.size(), 1);
// }

// We merge two separate chunks and then extract both at once
TEST(StoryPipeline_TestExtractDecayedChunks, testExtractMultiple)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    chl::StoryChunk c1("C", "S", 1, 0, NS);
    c1.insertEvent(chl::LogEvent(1, 500'000'000, 1, 0, "first"));
    p.mergeEvents(c1);

    chl::StoryChunk c2("C", "S", 1, NS, 2 * NS);
    c2.insertEvent(chl::LogEvent(1, 1'500'000'000, 1, 1, "second"));
    p.mergeEvents(c2);

    ExtractedChunks q;
    p.extractDecayedStoryChunks(3 * NS + 1, q);
    EXPECT_EQ(q.size(), 2);
}

// We first extract one non empty chunk after its decay and ensure it is stashed
// Then ensure that we have two chunks left with no append so the timeline should remain the same after this
TEST(StoryPipeline_TestExtractDecayedChunks, testNoAppendAfterSingleDecay)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 2, 0, 1, 1);

    // merge one non empty chunk to ensure stash would occur if extracted
    chl::StoryChunk nonEmpty("C", "S", 2, 0, 500'000'000);
    nonEmpty.insertEvent(chl::LogEvent(2, 250'000'000, 0, 0, "test"));
    p.mergeEvents(nonEmpty);
    // move to just past that chunks decay point
    ExtractedChunks q;
    p.extractDecayedStoryChunks(2 * NS + 1, q);
    // we should have stashed exactly 1 chunk
    EXPECT_EQ(q.size(), 1);

    // pipeline was size 3, now 2 and since no append happened expect timelineStart=1s and timelineEnd=3s
    EXPECT_EQ(p.TimelineStart(), 1 * NS);
    EXPECT_EQ(p.TimelineEnd(), 3 * NS);
}

// We try to remove two decayed chunks at once and ensure both are stashed
// Now since the pipeline keeps at least two active chunks, it should automatically append a new empty chunk at the end
TEST(StoryPipeline_TestExtractDecayedChunks, testAppendBehaviorAfterMultiDecay)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 3, 0, 1, 1);

    // merge two small non empty chunks so they will be stashed
    chl::StoryChunk c1("C", "S", 3, 0, NS);
    c1.insertEvent(chl::LogEvent(3, 500'000'000, 0, 0, "first"));
    p.mergeEvents(c1);
    chl::StoryChunk c2("C", "S", 3, NS, 2 * NS);
    c2.insertEvent(chl::LogEvent(3, NS + 500'000'000, 0, 1, "second"));
    p.mergeEvents(c2);
    // now we move beyond the second's threshold
    // first removal threshold = 2s, second = 3s so we use 3s + 1ns
    ExtractedChunks q;
    p.extractDecayedStoryChunks(3 * NS + 1, q);
    // confirm that both chunks got stashed
    EXPECT_EQ(q.size(), 2);

    // now after the first removal: pipeline size went from 3 to 2 and no append
    // after second removal: pipeline size went from 2 to 1 and so there should be a new chunk appended at TimelineEnd automatically
    // so the resulting pipeline has two chunks, the original third chunk at start=2s and the appended chunk at start=3s giving endtime as 4
    EXPECT_EQ(p.TimelineStart(), 2 * NS);
    EXPECT_EQ(p.TimelineEnd(), 4 * NS);
}


// We call extract just after a future chunks starttime
// Ensure that only the decayed head chunks are removed and the pipeline keeps exactly two chunks without appending new.
// Empty decayed windows now travel too (they extend the grapher's persisted
// watermark vacuously), so they appear in the extracted vector.
TEST(StoryPipeline_TestExtractDecayedChunks, testExtractLeavesTwo)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    // push a chunk at a future time [3s,4s)
    chl::StoryChunk c("C", "S", 1, 3 * NS, 4 * NS);
    c.insertEvent(chl::LogEvent(1, 3 * NS + NS / 2, 0, 0, "futurePush"));
    p.mergeEvents(c);

    // now we have 4 chunks where only the last one is non empty
    // we extract at just after 3s, it should remove the first two and stop before the third
    uint64_t extractTime = 3 * NS + 1;
    std::vector<chl::StoryChunk*> q;
    p.extractDecayedStoryChunks(extractTime, q);
    // the two decayed head windows are empty but still extracted
    ASSERT_EQ(q.size(), 2);
    for(auto* chunk: q)
    {
        EXPECT_TRUE(chunk->empty());
        delete chunk;
    }

    // the timeline must now be [2,4)
    EXPECT_EQ(p.TimelineStart(), 2 * NS);
    EXPECT_EQ(p.TimelineEnd(), 4 * NS);
}


/* ----------------------------------
  Tests on mergeEvents()
  ---------------------------------- */

// Merge an empty StoryChunk and ensure the pipelines time span remains same and the chunk stays empty
TEST(StoryPipeline_MergeEvents, testEmptyMerge)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 100, 0, 1, 1);
    chl::StoryChunk c("C", "S", 100, 0, NS);
    EXPECT_TRUE(c.empty());

    auto span0 = p.TimelineEnd() - p.TimelineStart();
    p.mergeEvents(c);
    EXPECT_TRUE(c.empty());
    EXPECT_EQ(p.TimelineEnd() - p.TimelineStart(), span0);
}

// We will have a chunk with the firsteventtime < timelinestarttime
// In this case the event should be succesfully prepended and timelinestart should move back to cover the event
TEST(StoryPipeline_MergeEvents, testPrependSuccess)
{
    initLogger();
    // start pipeline at 2s so we can prepend back to 0
    chl::StoryPipeline p("C", "S", 1, 2 * NS, 1, 1);
    EXPECT_EQ(p.TimelineStart(), 2 * NS);

    // chunk has the timeline [0,1s)
    chl::StoryChunk c("C", "S", 1, 0, NS);
    // add event at 0.5s
    c.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "test"));
    ASSERT_FALSE(c.empty());

    p.mergeEvents(c);

    // after merging a chunk that starts before TimelineStart the pipeline should have prepended back to 0
    EXPECT_EQ(p.TimelineStart(), 0);
    EXPECT_TRUE(c.empty());
}

// We have the firsteventtime > timelineend time
// in this case the event should be appended and the timelineend time should be extended
TEST(StoryPipeline_MergeEvents, testSingleAppend)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    // the chunk covers [3s, 4s)
    chl::StoryChunk c("C", "S", 1, 3 * NS, 4 * NS);
    // insert event at 3.5 s
    bool inserted = c.insertEvent(chl::LogEvent(1, 3 * NS + NS / 2, 0, 0, "test"));
    ASSERT_TRUE(inserted);
    ASSERT_FALSE(c.empty());

    p.mergeEvents(c);

    // TimelineEnd should be changed from 3 to 4
    EXPECT_EQ(p.TimelineEnd(), 4 * NS);
    EXPECT_TRUE(c.empty());
}

// We will merge multiple events and ensure the timeline increases as we append future events
TEST(StoryPipeline_MergeEvents, testMultipleAppend)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    // chunk covers [5s,6s)
    chl::StoryChunk c("C", "S", 1, 5 * NS, 6 * NS);
    bool ok = c.insertEvent(chl::LogEvent(1, 5 * NS + 200'000'000, 0, 0, "test"));
    ASSERT_TRUE(ok);
    ASSERT_FALSE(c.empty());

    p.mergeEvents(c);

    // after the merge the pipeline should be extended to 6
    EXPECT_EQ(p.TimelineEnd(), 6 * NS);
    EXPECT_TRUE(c.empty());
}

/* ----------------------------------
  Tests on the prepend-failure path of mergeEvents()
  ---------------------------------- */

// mergeEvents() falls back to salvaging (or, with no queue attached,
// discarding) events below the timeline only when prependStoryChunk() fails,
// i.e. when the key TimelineStart() - granularity is already taken. Every
// window key is a multiple of the granularity, so that happens only once the
// timeline wraps past 2^64: a pipeline started two windows below the largest
// representable window start has its third window wrap to a start below one
// granularity, which becomes TimelineStart(), and prepending below it wraps
// onto the second window's key.
static uint64_t wrappingPipelineStart()
{
    uint64_t const last_window_start = (std::numeric_limits<uint64_t>::max() / NS) * NS;
    return last_window_start - NS;
}

// The salvage chunk must be watermark-exempt: it holds one keeper's rescued
// events, not a merged timeline window, so the grapher's HDF5 extractor must
// not advance the persisted watermark W over its interval.
TEST(StoryPipeline_PrependFailure, testSalvagedEventsAreStashedWatermarkExempt)
{
    initLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::StoryPipeline p("C", "S", 7, wrappingPipelineStart(), 1, 1);
    p.attachExtractionQueue(&queue);
    uint64_t const timeline_start = p.TimelineStart();
    ASSERT_GT(timeline_start, 0u);
    ASSERT_LT(timeline_start, NS);

    chl::StoryChunk late("C", "S", 7, 0, NS);
    late.insertEvent(chl::LogEvent(7, timeline_start / 2, 0, 0, "late"));
    p.mergeEvents(late);

    EXPECT_TRUE(late.empty());
    ASSERT_EQ(queue.size(), 1);
    chl::StoryChunk* salvage = queue.ejectStoryChunk();
    ASSERT_NE(salvage, nullptr);
    EXPECT_TRUE(salvage->isWatermarkExempt());
    EXPECT_EQ(salvage->getEventCount(), 1);
    EXPECT_EQ(salvage->firstEventTime(), timeline_start / 2);
    delete salvage;
}

// With no queue attached the events are discarded; the merge must still
// return once the incoming chunk has been drained.
TEST(StoryPipeline_PrependFailure, testDiscardDrainsIncomingChunkAndReturns)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 7, wrappingPipelineStart(), 1, 1);
    uint64_t const timeline_start = p.TimelineStart();
    ASSERT_LT(timeline_start, NS);

    chl::StoryChunk late("C", "S", 7, 0, NS);
    late.insertEvent(chl::LogEvent(7, timeline_start / 2, 0, 0, "late"));
    p.mergeEvents(late);

    EXPECT_TRUE(late.empty());
    EXPECT_EQ(p.TimelineStart(), timeline_start);
}

/* ----------------------------------
  Tests on the receipts mergeEvents() carries
  ---------------------------------- */

// A grapher gives every chunk a keeper delivers a receipt, which settles only
// once every chunk holding its events is written. mergeEvents has to put the
// receipt on each window or salvage chunk the events go to, and must not
// report the merge complete if it discarded any of them.

struct RecordingReceiptTracker: public chl::ReceiptTracker
{
    std::map<uint64_t, int> holds;
    std::set<uint64_t> merged;

    void holdReceipt(chl::StoryId const&, uint64_t receipt) override { holds[receipt]++; }

    void releaseReceipt(chl::StoryId const&, uint64_t) override {}

    void receiptMerged(chl::StoryId const&, uint64_t receipt) override { merged.insert(receipt); }
};

// Finalizes the pipeline and counts the windows that carry the receipt.
static int windowsCarrying(chl::StoryPipeline& p, uint64_t receipt)
{
    std::vector<chl::StoryChunk*> windows;
    p.finalize(windows);
    int carrying = 0;
    for(chl::StoryChunk* window: windows)
    {
        carrying += static_cast<int>(window->carriedReceipts().count(receipt));
        delete window;
    }
    return carrying;
}

TEST(StoryPipeline_Receipts, testWindowTakingTheEventsHoldsTheReceipt)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);
    p.attachReceiptTracker(&tracker);

    chl::StoryChunk c("C", "S", 1, 0, NS);
    c.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "e"));
    c.carryReceipt(4);
    p.mergeEvents(c);

    EXPECT_EQ(tracker.holds[4], 1);
    EXPECT_EQ(tracker.merged.count(4), 1u);
    EXPECT_EQ(windowsCarrying(p, 4), 1);
}

TEST(StoryPipeline_Receipts, testEventsSpanningTwoWindowsHoldTheReceiptTwice)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);
    p.attachReceiptTracker(&tracker);

    chl::StoryChunk c("C", "S", 1, 0, 2 * NS);
    c.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "first"));
    c.insertEvent(chl::LogEvent(1, NS + NS / 2, 0, 1, "second"));
    c.carryReceipt(4);
    p.mergeEvents(c);

    EXPECT_EQ(tracker.holds[4], 2);
    EXPECT_EQ(tracker.merged.count(4), 1u);
    EXPECT_EQ(windowsCarrying(p, 4), 2);
}

TEST(StoryPipeline_Receipts, testLateChunkIsHeldByTheReopenedWindow)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryPipeline p("C", "S", 1, 2 * NS, 1, 1);
    p.attachReceiptTracker(&tracker);

    chl::StoryChunk c("C", "S", 1, 0, NS);
    c.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "late"));
    c.carryReceipt(4);
    p.mergeEvents(c);

    EXPECT_EQ(tracker.holds[4], 1);
    EXPECT_EQ(tracker.merged.count(4), 1u);
    EXPECT_EQ(windowsCarrying(p, 4), 1);
}

TEST(StoryPipeline_Receipts, testSalvageChunkHoldsTheReceipt)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryChunkExtractionQueue queue;
    chl::StoryPipeline p("C", "S", 7, wrappingPipelineStart(), 1, 1);
    p.attachExtractionQueue(&queue);
    p.attachReceiptTracker(&tracker);
    uint64_t const timeline_start = p.TimelineStart();

    chl::StoryChunk late("C", "S", 7, 0, NS);
    late.insertEvent(chl::LogEvent(7, timeline_start / 2, 0, 0, "late"));
    late.carryReceipt(4);
    p.mergeEvents(late);

    EXPECT_EQ(tracker.holds[4], 1);
    EXPECT_EQ(tracker.merged.count(4), 1u);
    ASSERT_EQ(queue.size(), 1);
    chl::StoryChunk* salvage = queue.ejectStoryChunk();
    ASSERT_NE(salvage, nullptr);
    EXPECT_EQ(salvage->carriedReceipts().count(4), 1u);
    delete salvage;
    // the salvage chunk holds the events, not a timeline window
    EXPECT_EQ(windowsCarrying(p, 4), 0);
}

TEST(StoryPipeline_Receipts, testDiscardedEventsLeaveTheReceiptUnmerged)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryPipeline p("C", "S", 7, wrappingPipelineStart(), 1, 1);
    p.attachReceiptTracker(&tracker);
    uint64_t const timeline_start = p.TimelineStart();

    // no extraction queue attached: the late event is discarded
    chl::StoryChunk late("C", "S", 7, 0, NS);
    late.insertEvent(chl::LogEvent(7, timeline_start / 2, 0, 0, "late"));
    late.carryReceipt(4);
    p.mergeEvents(late);

    EXPECT_EQ(tracker.merged.count(4), 0u);
    EXPECT_EQ(windowsCarrying(p, 4), 0);
}

TEST(StoryPipeline_Receipts, testEventAlreadyInTheWindowStillHoldsItForTheResend)
{
    initLogger();
    RecordingReceiptTracker tracker;
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);
    p.attachReceiptTracker(&tracker);

    chl::StoryChunk first("C", "S", 1, 0, NS);
    first.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "e"));
    first.carryReceipt(4);
    p.mergeEvents(first);

    // the keeper re-sends the same chunk before the window is written: nothing
    // new is inserted, but the window still has to be written for receipt 5
    chl::StoryChunk resent("C", "S", 1, 0, NS);
    resent.insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "e"));
    resent.carryReceipt(5);
    p.mergeEvents(resent);

    EXPECT_EQ(tracker.holds[5], 1);
    EXPECT_EQ(tracker.merged.count(5), 1u);
    EXPECT_EQ(windowsCarrying(p, 5), 1);
}

/* ----------------------------------
  Tests on prependStoryChunk()
  ---------------------------------- */

// Basic test where there is no chunk at start and we insert valid
TEST(StoryPipeline_TestPrependStoryChunk, testSuccess)
{
    initLogger();

    chl::StoryPipeline p("C", "S", 200, 5 * NS, 1, 1);
    EXPECT_EQ(p.TimelineStart(), 5 * NS);

    uint64_t beforeStart = p.TimelineStart();
    auto it = p.prependStoryChunk();

    // now start should be 4s
    EXPECT_EQ(p.TimelineStart(), beforeStart - NS);
    // the returned iterator should match 4s
    EXPECT_EQ(it->first, beforeStart - NS);
}

/* ----------------------------------
  Tests on appendStoryChunk() 
  ---------------------------------- */

// Test a valid scenario where there is no existing chunk and we append and get valid iterator and increase pipeline size
TEST(StoryPipeline_TestAppendStoryChunk, testSuccess)
{
    initLogger();

    chl::StoryPipeline p("C", "S", 100, 0, 1, 1);

    uint64_t beforeEnd = p.TimelineEnd();
    // call the private appendStoryChunk()
    auto it = p.appendStoryChunk();

    // timelineend should move from 3 to 4 after succesful append
    EXPECT_EQ(p.TimelineEnd(), beforeEnd + NS);
    // the iterator should now point to the inserted chunk
    EXPECT_EQ(it->first, beforeEnd);
}

/* ----------------------------------
  Tests on finalize()
  ---------------------------------- */

// finalize() (like extractDecayedStoryChunks) now hands out EVERY timeline
// window, empty ones included: an empty window still extends the grapher's
// persisted watermark (vacuously). The payload assertions below therefore
// count and inspect the non-empty chunks, and every returned chunk is freed.
static std::size_t countNonEmpty(std::vector<chl::StoryChunk*> const& q)
{
    std::size_t n = 0;
    for(auto* chunk: q)
    {
        if(chunk != nullptr && !chunk->empty())
        {
            n++;
        }
    }
    return n;
}

static void freeChunks(std::vector<chl::StoryChunk*>& q)
{
    for(auto* chunk: q) { delete chunk; }
    q.clear();
}

// Call finalize on a fresh pipeline with no pending chunks
// Ensure no stash/actions/errors; only empty windows come out
TEST(StoryPipeline_TestFinalize, testNoPendingChunks)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);
    std::vector<chl::StoryChunk*> q;
    EXPECT_NO_THROW(p.finalize(q));
    EXPECT_EQ(countNonEmpty(q), 0);
    freeChunks(q);
}

// Test if finalize processes the chunk in the passive deque
// It should merge and stash exactly that chunk
TEST(StoryPipeline_TestFinalize, testOnlyPassiveDeque)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* pass = new chl::StoryChunk("C", "S", 1, 0, NS);
    pass->insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "passive"));
    h->getPassiveDeque().push_back(pass);

    std::vector<chl::StoryChunk*> q;
    p.finalize(q);
    EXPECT_EQ(countNonEmpty(q), 1);
    freeChunks(q);
}

// Test if finalize processes the chunk in the active deque
// It should merge and stash exactly that chunk
TEST(StoryPipeline_TestFinalize, testOnlyActiveDeque)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* act = new chl::StoryChunk("C", "S", 1, 0, NS);
    act->insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "active"));
    h->getActiveDeque().push_back(act);

    std::vector<chl::StoryChunk*> q;
    p.finalize(q);
    EXPECT_EQ(countNonEmpty(q), 1);
    freeChunks(q);
}

// Test if finalize handles both passive and active deques in FIFO
// It should stash the non empty chunks from passive first then active and preserve the insertion order
TEST(StoryPipeline_TestFinalize, testMixedDeques)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* pass = new chl::StoryChunk("C", "S", 1, 0, NS);
    pass->insertEvent(chl::LogEvent(1, NS / 3, 0, 0, "passive"));
    h->getPassiveDeque().push_back(pass);
    auto* act = new chl::StoryChunk("C", "S", 1, NS, 2 * NS);
    act->insertEvent(chl::LogEvent(1, NS + NS / 3, 0, 0, "active"));
    h->getActiveDeque().push_back(act);

    std::vector<chl::StoryChunk*> q;
    p.finalize(q);
    ASSERT_EQ(countNonEmpty(q), 2);

    // Now validate the order by checking payload of the events of the
    // non-empty chunks (windows come out in start-time order)
    std::vector<std::string> records;
    for(auto* chunk: q)
    {
        if(chunk == nullptr || chunk->empty())
        {
            continue;
        }
        std::vector<chl::Event> ev;
        chunk->extractEventSeries(ev);
        ASSERT_EQ(ev.size(), 1);
        records.push_back(ev[0].log_record());
    }
    ASSERT_EQ(records.size(), 2);
    EXPECT_EQ(records[0], "passive");
    EXPECT_EQ(records[1], "active");
    freeChunks(q);
}

// Test if finalize drains the whole timeline and stashes the one non empty chunk
TEST(StoryPipeline_TestFinalize, testEmptyVsNonTimeline)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    // merge a chunk at [1s–2s) so the pipeline has one non empty chunk
    chl::StoryChunk c("C", "S", 1, NS, 2 * NS);
    c.insertEvent(chl::LogEvent(1, NS + NS / 2, 0, 0, "test"));
    p.mergeEvents(c);

    std::vector<chl::StoryChunk*> q;
    p.finalize(q);
    EXPECT_EQ(countNonEmpty(q), 1);
    freeChunks(q);
}

// Test calling finalize safely twice
// The first call stashes the pending chunk and second call does nothing
TEST(StoryPipeline_TestFinalize, testFinalizeDoubleCall)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    auto* h = p.getActiveIngestionHandle();
    auto* chunk = new chl::StoryChunk("C", "S", 1, 0, NS);
    chunk->insertEvent(chl::LogEvent(1, NS / 2, 0, 0, "test"));
    h->getActiveDeque().push_back(chunk);

    std::vector<chl::StoryChunk*> q;
    // first finalize should stash the one non-empty chunk
    EXPECT_NO_THROW(p.finalize(q));
    EXPECT_EQ(countNonEmpty(q), 1);
    std::size_t const after_first = q.size();

    // second finalize should not stash anything new
    EXPECT_NO_THROW(p.finalize(q));
    EXPECT_EQ(q.size(), after_first);
    freeChunks(q);
}

// finalize should stash all the non empty chunks
TEST(StoryPipeline_TestFinalize, testFinalizeWithMixedTimeline)
{
    initLogger();
    std::vector<chl::StoryChunk*> q;
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);

    // merge event in the [0–1s) chunk
    chl::StoryChunk c1("C", "S", 1, 0, NS);
    c1.insertEvent(chl::LogEvent(1, NS / 4, 0, 0, "t0"));
    p.mergeEvents(c1);

    // merge event in the [1–2s) chunk
    chl::StoryChunk c2("C", "S", 1, NS, 2 * NS);
    c2.insertEvent(chl::LogEvent(1, NS + NS / 4, 1, 0, "t1"));
    p.mergeEvents(c2);

    // merge event in the [3–4s) chunk
    chl::StoryChunk c3("C", "S", 1, 3 * NS, 4 * NS);
    c3.insertEvent(chl::LogEvent(1, 3 * NS + NS / 4, 2, 0, "t3"));
    p.mergeEvents(c3);

    // all three non empty chunks should be stashed
    p.finalize(q);
    EXPECT_EQ(countNonEmpty(q), 3);
    freeChunks(q);
}

// A story destroyed and created again gets a new pipeline, numbered above every
// earlier one, and the chunks a pipeline makes carry its number: that is how a
// destroy tells the old story's files from the new one's.
TEST(StoryPipeline_TestIncarnation, EachPipelineIsNumberedAboveTheLastAndStampsItsChunks)
{
    initLogger();
    chl::StoryPipeline first("C", "S", 1, 0, 1, 1);
    EXPECT_EQ(chl::StoryPipeline::currentIncarnation(), first.getIncarnation());
    chl::StoryPipeline second("C", "S", 1, 0, 1, 1);
    EXPECT_GT(second.getIncarnation(), first.getIncarnation());
    EXPECT_EQ(chl::StoryPipeline::currentIncarnation(), second.getIncarnation());
    for(auto const& [start, chunk]: second.storyTimelineMap)
    {
        EXPECT_EQ(chunk->getIncarnation(), second.getIncarnation());
    }

    // finalize frees the pipelines' ingestion handles
    std::vector<chl::StoryChunk*> q;
    first.finalize(q);
    second.finalize(q);
    freeChunks(q);
}

// A pass whose time equals a chunk's end plus the acceptance window exactly
// must extract that chunk and return. The loop tested >= while the locked
// check tested >, so such a pass looped forever holding the data store lock.
TEST(StoryPipeline_TestExtractDecayed, PassAtExactDecayTimeExtractsTheHeadChunkAndReturns)
{
    initLogger();
    chl::StoryPipeline p("C", "S", 1, 0, 1, 1);
    ExtractedChunks extracted;
    auto pass = std::async(std::launch::async, [&] { p.extractDecayedStoryChunks(2 * NS, extracted); });
    if(pass.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
    {
        std::fprintf(stderr, "extractDecayedStoryChunks did not return at the exact decay time\n");
        std::_Exit(1);
    }
    pass.get();
    ASSERT_EQ(extracted.size(), 1u);
    EXPECT_EQ(extracted.front()->getStartTime(), 0u);
    EXPECT_EQ(extracted.front()->getEndTime(), NS);
}
