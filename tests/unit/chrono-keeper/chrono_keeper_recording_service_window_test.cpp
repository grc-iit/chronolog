// The admission check in the keeper's record_event handler: an event outside
// the ingest window is answered CL_ERR_EVENT_TOO_LATE or CL_ERR_EVENT_TOO_EARLY
// and never queued, an admitted event keeps its registration until it is
// queued, orphans are checked the same way, and mode Off admits everything.
//
// The handler runs behind a real recording service on 127.0.0.1, over each
// transport. The service's before-enqueue observer records the lowest
// registration the window reports and can hold the handler there until the
// test lets it go; record_event then queues into a real IngestionQueue whose
// story handle has test-owned deques. The window's clock is fixed.

#include <gtest/gtest.h>
#include <thread>
#include <atomic>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <abt.h>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>

#include <AdmissionWindow.h>
#include <EventFields.h>
#include <IngestionQueue.h>
#include <HotRangeSplit.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperRecordingService.h>
#include <KeeperStoryPipeline.h>
#include <StoryChunkExtractionQueue.h>
#include <StoryIngestionHandle.h>

namespace chl = chronolog;
namespace tl = thallium;

namespace chronolog
{
struct KeeperStoryPipelineTestAccess
{
    static bool scanExpiredSlice(KeeperStoryPipeline& pipeline,
                                 uint64_t start,
                                 uint64_t end,
                                 ActiveRangeScan& scan,
                                 EventPredicate const& predicate)
    {
        return pipeline.scanActiveRangeSlice(start, end, 10, scan, predicate, std::chrono::milliseconds{0});
    }
};
struct KeeperChunkRetentionStoreTestAccess
{
    static auto retainedSliceEnd(KeeperChunkRetentionStore const& store) { return store.lastRetainedSliceEnd.load(); }
    static auto openSliceEnd(KeeperChunkRetentionStore const& store) { return store.lastOpenSliceEnd.load(); }

    static void scanOpen(KeeperChunkRetentionStore& store, StoryId story, EventPredicate const& predicate)
    {
        store.getActiveRange(story, 1, 1000, 10, predicate);
    }

    template <typename ObserveSlice = std::nullptr_t>
    static HotRangeResponse scanRetained(KeeperChunkRetentionStore& store,
                                         StoryId story,
                                         EventPredicate const& predicate,
                                         std::size_t& pauses,
                                         ObserveSlice observe_slice = nullptr)
    {
        return *store.fetchRangeImpl<false, 1>(
                story,
                1,
                1000,
                10,
                {},
                predicate,
                {},
                nullptr,
                [&] { ++pauses; },
                observe_slice);
    }

    template <typename BetweenSlices>
    static std::optional<HotRangeResponse> scanRetainedWithBudget(KeeperChunkRetentionStore& store,
                                                                  StoryId story,
                                                                  EventPredicate const& predicate,
                                                                  FilteredRangeBudget const& budget,
                                                                  BetweenSlices between_slices)
    {
        return store.fetchRangeImpl<false, 1>(story, 1, 1000, 10, {}, predicate, budget, nullptr, between_slices);
    }
};
} // namespace chronolog

namespace
{
void ensureLogger() // and Argobots
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "recording_window_test_logger");
        // Never finalized, so margo leaves Argobots alone at engine finalize.
        ABT_init(0, nullptr);
        done = true;
    }
}

constexpr uint64_t kSecond = 1000000000ull;
constexpr uint64_t kNow = 1000 * kSecond;
constexpr uint64_t kLate = 5 * kSecond;
constexpr uint64_t kEarly = 30 * kSecond;
constexpr uint64_t kFloor = kNow - kLate;
constexpr uint64_t kNoRegistration = std::numeric_limits<uint64_t>::max();
constexpr uint16_t kProvider = 37;
chl::StoryId const kStory = 11;
chl::StoryId const kOrphanStory = 12; // no handle: its events become orphans

chl::LogEvent eventAt(chl::StoryId story, uint64_t time, uint32_t index)
{
    return chl::LogEvent(story, time, /*client=*/9, index, "payload");
}

// The observer's gate. While closed, the handler that reaches the observer
// signals its entry and waits there, before it queues the event.
class EnqueueGate
{
public:
    void close()
    {
        std::lock_guard<std::mutex> lock(mutex);
        closed = true;
        entered = false;
    }

    void open()
    {
        std::lock_guard<std::mutex> lock(mutex);
        closed = false;
        changed.notify_all();
    }

    // Called by the handler, on the keeper's RPC stream.
    void pass()
    {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;
        changed.notify_all();
        changed.wait(lock, [this] { return !closed; });
    }

    bool enteredWithin(std::chrono::seconds limit)
    {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, limit, [this] { return entered; });
    }

private:
    std::mutex mutex;
    std::condition_variable changed;
    bool closed = false;
    bool entered = false;
};

// One keeper recording service and the client engine that calls it.
struct RecordingKeeper
{
    RecordingKeeper(chl::IngestWindowMode mode, std::string const& transport, bool live_tail_read = false)
        : window(mode, kLate, kEarly, [] { return kNow; })
        , retained(extraction, 1024, 0, live_tail_read)
    {
        ensureLogger();
        queue.addStoryIngestionHandle(kStory, &handle);
        keeperEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        clientEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        chl::KeeperRecordingService::CreateKeeperRecordingService(
                *keeperEngine,
                kProvider,
                queue,
                retained,
                window,
                {},
                [this](chl::LogEvent const&)
                {
                    {
                        std::lock_guard<std::mutex> lock(seenMutex);
                        registeredAtEnqueue.push_back(window.lowestRegistered());
                    }
                    gate.pass();
                },
                [](chl::StoryId) { return chl::SealedFrontier{kNow + 1, chl::FrontierState::CLAIM}; });
        recordEvent.emplace(clientEngine->define("record_event"));
        keeperHandle.emplace(clientEngine->lookup(keeperEngine->self()), kProvider);
    }

    ~RecordingKeeper()
    {
        gate.open();
        // the handle frees its address on the client engine, so before it goes
        keeperHandle.reset();
        recordEvent.reset();
        clientEngine->finalize();
        // deletes the recording service before the queue and the window
        keeperEngine->finalize();
        queue.removeIngestionHandle(kStory);
    }

    int record(chl::LogEvent const& event) { return recordEvent->on(*keeperHandle)(event); }

    // Sends the event with the gate closed, so its handler stops right before
    // the enqueue with its ticket in hand. The destructor opens the gate and
    // collects the answer, also when an assertion returns early.
    class HeldRecord
    {
    public:
        HeldRecord(RecordingKeeper& keeper, chl::LogEvent const& event)
            : gate(closed(keeper.gate))
            , answer(keeper.recordEvent->on(*keeper.keeperHandle).async(event))
        {}
        ~HeldRecord() { finish(); }

        bool answered() { return answer.received(); }

        int finish()
        {
            gate.open();
            if(!result)
                result = answer.wait();
            return *result;
        }

    private:
        static EnqueueGate& closed(EnqueueGate& gate)
        {
            gate.close();
            return gate;
        }

        EnqueueGate& gate;
        tl::async_response answer;
        std::optional<int> result;
    };

    std::size_t queued()
    {
        std::lock_guard<std::mutex> lock(handleMutex);
        return active.size();
    }

    std::size_t orphans(chl::StoryId story) { return queue.extractOrphansForStory(story).size(); }

    std::vector<uint64_t> registrationsSeenAtEnqueue()
    {
        std::lock_guard<std::mutex> lock(seenMutex);
        return registeredAtEnqueue;
    }

    chl::AdmissionWindow window;
    std::mutex handleMutex;
    chl::EventDeque active, passive;
    chl::StoryIngestionHandle handle{handleMutex, &active, &passive};
    chl::IngestionQueue queue;
    chl::StoryChunkExtractionQueue extraction;
    chl::KeeperChunkRetentionStore retained;
    EnqueueGate gate;
    std::mutex seenMutex;
    std::vector<uint64_t> registeredAtEnqueue;
    std::unique_ptr<tl::engine> keeperEngine, clientEngine;
    std::optional<tl::remote_procedure> recordEvent;
    std::optional<tl::provider_handle> keeperHandle;
};

class KeeperRecordingServiceWindow: public ::testing::TestWithParam<char const*>
{
};

class SlicedSource: public chl::ActiveTailSource
{
public:
    std::vector<chl::EventSequence> activeTailSequences(std::size_t) override { return {}; }
    bool findActiveEvent(chl::EventSequence const&, chl::LogEvent&) override { return false; }
    std::vector<chl::LogEvent> activeRange(uint64_t, uint64_t, std::size_t, chl::EventPredicate const&) override
    {
        ADD_FAILURE() << "expected a sliced read";
        return {};
    }
    bool
    activeRangeSlice(uint64_t, uint64_t, std::size_t, chl::ActiveRangeScan& scan, chl::EventPredicate const&) override
    {
        return slice(scan);
    }

    std::function<bool(chl::ActiveRangeScan&)> slice;
};

void runOnStreams(std::size_t stream_count, std::vector<std::function<void()>> work)
{
    ABT_pool pool = ABT_POOL_NULL;
    ASSERT_EQ(ABT_pool_create_basic(ABT_POOL_FIFO_WAIT, ABT_POOL_ACCESS_MPMC, ABT_FALSE, &pool), ABT_SUCCESS);
    std::vector<ABT_thread> threads(work.size(), ABT_THREAD_NULL);
    for(std::size_t i = 0; i < work.size(); ++i)
    {
        ASSERT_EQ(ABT_thread_create(
                          pool,
                          [](void* fn) { (*static_cast<std::function<void()>*>(fn))(); },
                          &work[i],
                          ABT_THREAD_ATTR_NULL,
                          &threads[i]),
                  ABT_SUCCESS);
    }
    std::vector<ABT_xstream> streams(stream_count, ABT_XSTREAM_NULL);
    for(auto& stream: streams)
    {
        ASSERT_EQ(ABT_xstream_create_basic(ABT_SCHED_BASIC_WAIT, 1, &pool, ABT_SCHED_CONFIG_NULL, &stream),
                  ABT_SUCCESS);
    }
    for(auto& thread: threads) { EXPECT_EQ(ABT_thread_free(&thread), ABT_SUCCESS); }
    for(auto& stream: streams)
    {
        EXPECT_EQ(ABT_xstream_join(stream), ABT_SUCCESS);
        EXPECT_EQ(ABT_xstream_free(&stream), ABT_SUCCESS);
    }
    EXPECT_EQ(ABT_pool_free(&pool), ABT_SUCCESS);
}

using RetentionAccess = chl::KeeperChunkRetentionStoreTestAccess;
using SliceClock = std::chrono::steady_clock;

void ingestRetainedEvents(chl::KeeperChunkRetentionStore& store, uint32_t event_count)
{
    auto chunk = std::make_unique<chl::StoryChunk>("chron", "story", kStory, 1, 1000);
    for(uint32_t i = 0; i < event_count; ++i) { ASSERT_EQ(chunk->insertEvent(eventAt(kStory, i + 1, 0)), 1); }
    store.ingestSealedChunk(kStory, chunk.release());
}

void expectNoScanClaim(chl::HotRangeResponse const& reply)
{
    EXPECT_TRUE(reply.answered);
    EXPECT_TRUE(reply.events.empty());
    EXPECT_TRUE(reply.unconfirmed_events.empty());
    EXPECT_TRUE(reply.truncated);
    EXPECT_EQ(reply.final_below, 0u);
    EXPECT_EQ(reply.frontier_state, chl::FrontierState::NONE);
}

void expectPauseBetweenRetainedSlices(std::size_t stream_count)
{
    ensureLogger();
    constexpr uint32_t events = 64;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024);
    ingestRetainedEvents(store, events);
    chl::EventPredicate predicate;
    predicate.kinds = {"absent"};
    std::vector<std::pair<SliceClock::time_point, SliceClock::time_point>> slices;
    slices.reserve(stream_count * events);
    auto const observe_slice = [&](bool starting)
    {
        if(starting)
        {
            auto const start = SliceClock::now();
            slices.emplace_back(start, SliceClock::time_point{});
            // Give another reader time to pass the pause and queue on tailMutex.
            while(SliceClock::now() < start + std::chrono::microseconds{300}) {}
        }
        else
        {
            slices.back().second = SliceClock::now();
        }
    };
    auto const fetch = [&]
    {
        std::size_t boundaries = 0;
        auto const response = RetentionAccess::scanRetained(store, kStory, predicate, boundaries, observe_slice);
        EXPECT_TRUE(response.unconfirmed_events.empty());
        ASSERT_EQ(boundaries, events - 1);
    };
    runOnStreams(stream_count, std::vector<std::function<void()>>(stream_count, fetch));
    ASSERT_EQ(slices.size(), stream_count * events);
    // Neighboring slices share the same pause, including slices from different readers.
    for(std::size_t i = 1; i < slices.size(); ++i)
    {
        auto const gap = std::chrono::duration<double, std::micro>(slices[i].first - slices[i - 1].second);
        ASSERT_GE(gap.count(), 100.0) << "before slice " << i;
    }
}

void expectPauseBetweenOpenSlices(std::size_t stream_count, std::size_t scan_count)
{
    ensureLogger();
    using Clock = std::chrono::steady_clock;
    constexpr uint32_t slices_per_scan = 10;
    std::vector<std::pair<Clock::time_point, Clock::time_point>> slices;
    slices.reserve(scan_count * slices_per_scan);
    SlicedSource source;
    source.slice = [&](chl::ActiveRangeScan& scan)
    {
        auto const start = Clock::now();
        // Keep each slice longer than the pause so a queued scan can outwait it.
        while(Clock::now() < start + std::chrono::microseconds{300}) {}
        uint32_t const count = scan.after ? std::get<2>(*scan.after) + 1 : 1;
        scan.after.emplace(kNow, 9, count);
        slices.emplace_back(start, Clock::now());
        return count == slices_per_scan;
    };

    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0, 0, true);
    store.registerActiveSource(kStory, &source);
    auto fetch = [&]
    {
        chl::EventPredicate predicate;
        predicate.kinds = {"match"};
        store.fetchRange(kStory, kNow, kNow + 1, 10, {}, true, predicate);
    };
    runOnStreams(stream_count, std::vector<std::function<void()>>(scan_count, fetch));
    store.unregisterActiveSource(kStory, &source);

    ASSERT_EQ(slices.size(), scan_count * slices_per_scan);
    for(std::size_t i = 1; i < slices.size(); ++i)
    {
        SCOPED_TRACE(i);
        auto const gap = std::chrono::duration<double, std::micro>(slices[i].first - slices[i - 1].second);
        EXPECT_GE(gap.count(), 100.0);
    }
}

} // namespace

TEST(KeeperRecordingService, FilteredOpenSlicesPauseOnOneStream) { expectPauseBetweenOpenSlices(1, 2); }

TEST(KeeperRecordingService, FilteredOpenSlicesPauseOnFourStreams) { expectPauseBetweenOpenSlices(4, 4); }

TEST(KeeperRecordingService, FilteredRetainedSlicesPauseOnOneStream) { expectPauseBetweenRetainedSlices(1); }

TEST(KeeperRecordingService, FilteredRetainedSlicesPauseOnFourStreams) { expectPauseBetweenRetainedSlices(4); }

TEST(KeeperRecordingService, FilteredRetainedScansShareThePause)
{
    ensureLogger();
    constexpr uint32_t events = 20;
    constexpr std::size_t scans = 8;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024);
    ingestRetainedEvents(store, events);
    chl::EventPredicate predicate;
    predicate.kinds = {"absent"};
    std::size_t boundaries = 0;
    SliceClock::time_point end;
    auto const start = SliceClock::now();
    runOnStreams(
            1,
            std::vector<std::function<void()>>(scans,
                                               [&]
                                               {
                                                   RetentionAccess::scanRetained(store, kStory, predicate, boundaries);
                                                   end = SliceClock::now();
                                               }));
    ASSERT_EQ(boundaries, scans * (events - 1));
    EXPECT_GE(end - start, std::chrono::microseconds{100 * (scans * events - 1)});
}

TEST(KeeperRecordingService, FilteredReadDoesNotPauseBetweenOpenAndRetainedSlices)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024, 0, true);
    ingestRetainedEvents(store, 1);
    chl::EventPredicate predicate;
    predicate.event_ids = {{1, 9, 0}};

    // A second task on this stream can run between the scans only if the read yields.
    std::size_t turns = 0;
    std::optional<std::size_t> turnsAtOpen;
    bool finished = false;
    SlicedSource source;
    source.slice = [&](chl::ActiveRangeScan&)
    {
        turnsAtOpen = turns;
        return true;
    };
    store.registerActiveSource(kStory, &source);
    runOnStreams(1,
                 {[&]
                  {
                      auto const response = store.fetchRange(kStory, 1, 1000, 10, {}, true, predicate);
                      finished = true;
                      EXPECT_EQ(turnsAtOpen, turns);
                      EXPECT_EQ(response.unconfirmed_events.size(), 1u);
                  },
                  [&]
                  {
                      while(!finished)
                      {
                          ++turns;
                          ABT_self_yield();
                      }
                  }});
    store.unregisterActiveSource(kStory, &source);
}

TEST(KeeperRecordingService, FilteredOpenAndRetainedScansKeepSeparateTimes)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024, 0, true);
    ingestRetainedEvents(store, 1);
    chl::EventPredicate predicate;
    predicate.kinds = {"absent"};
    SlicedSource source;
    source.slice = [](chl::ActiveRangeScan&) { return true; };
    store.registerActiveSource(kStory, &source);

    store.fetchRange(kStory, 1, 1000, 10, {}, false, predicate);
    auto const retainedEnd = RetentionAccess::retainedSliceEnd(store);
    EXPECT_NE(retainedEnd, SliceClock::time_point::min());
    EXPECT_EQ(RetentionAccess::openSliceEnd(store), SliceClock::time_point::min());

    RetentionAccess::scanOpen(store, kStory, predicate);
    EXPECT_NE(RetentionAccess::openSliceEnd(store), SliceClock::time_point::min());
    EXPECT_EQ(RetentionAccess::retainedSliceEnd(store), retainedEnd);
    store.unregisterActiveSource(kStory, &source);
}

TEST(KeeperRecordingService, FilteredMissingStorySetsNoSliceEnd)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024, 0, true);
    chl::EventPredicate predicate;
    predicate.kinds = {"absent"};

    store.fetchRange(kOrphanStory, 1, 1000, 10, {}, true, predicate);
    EXPECT_EQ(RetentionAccess::openSliceEnd(store), SliceClock::time_point::min());
    EXPECT_EQ(RetentionAccess::retainedSliceEnd(store), SliceClock::time_point::min());
}

TEST(KeeperRecordingService, OpenScanPausesWhenSliceTimeExpires)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0, 0, true);
    chl::KeeperStoryPipeline pipeline(queue, store, "chron", "story", kStory, kNow, 1);
    chl::EventDeque events;
    for(uint32_t index = 0; index < 129; ++index) { events.emplace_back(kStory, kNow, 9, index, "record"); }
    pipeline.mergeEvents(events);

    chl::EventPredicate predicate;
    predicate.event_ids = {{kNow, 9, 0}, {kNow, 9, 63}, {kNow, 9, 64}, {kNow, 9, 127}, {kNow, 9, 128}};
    chl::ActiveRangeScan scan;
    auto read = [&]
    { return chl::KeeperStoryPipelineTestAccess::scanExpiredSlice(pipeline, kNow, kNow + 1, scan, predicate); };
    ASSERT_FALSE(read());
    EXPECT_EQ(scan.after, predicate.event_ids[1]);
    ASSERT_FALSE(read());
    EXPECT_EQ(scan.after, predicate.event_ids[3]);
    EXPECT_TRUE(read());
    ASSERT_EQ(scan.events.size(), predicate.event_ids.size());
    for(std::size_t i = 0; i < predicate.event_ids.size(); ++i)
    {
        EXPECT_EQ(scan.events[i].index(), std::get<2>(predicate.event_ids[i]));
    }
}

TEST_P(KeeperRecordingServiceWindow, InvalidPredicateMakesNoClaim)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam());
    chl::EventFields fields;
    fields.attributes.emplace("last", "value");
    auto* chunk = new chl::StoryChunk("chron", "story", kStory, kFloor, kNow + 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, kNow, 9, 0, "record", chl::encodeEventFields(fields))), 1);
    keeper.retained.ingestSealedChunk(kStory, chunk);
    auto rpc = keeper.clientEngine->define("story_range_fetch").on(*keeper.keeperHandle);
    chl::HotRangeResponse const valid = rpc(kStory,
                                            kFloor,
                                            kNow + 1,
                                            uint64_t{10},
                                            chl::TailPosition{},
                                            false,
                                            chl::EventPredicate{},
                                            uint64_t{5000});
    ASSERT_EQ(valid.frontier_state, chl::FrontierState::CLAIM);
    ASSERT_EQ(valid.unconfirmed_events.size(), 1u);

    chl::EventPredicate invalid;
    for(unsigned i = 0; i < 256; ++i) { invalid.attributes.push_back({"other" + std::to_string(i), "value"}); }
    invalid.attributes.push_back({"last", "value"});
    ASSERT_EQ(invalid.validate(), chl::CL_ERR_INVALID_ARG);
    chl::HotRangeResponse const rejected =
            rpc(kStory, kFloor, kNow + 1, uint64_t{10}, chl::TailPosition{}, false, invalid, uint64_t{5000});
    expectNoScanClaim(rejected);
    std::vector<chl::HotRangeResponse> replies{rejected};
    auto const split = chl::splitHotRange(replies, kFloor, kNow + 1);
    auto const plan = chl::planReplay(split, kFloor, kNow + 1, rejected.answered, rejected.truncated);
    EXPECT_FALSE(plan.complete);
}

TEST_P(KeeperRecordingServiceWindow, UnfinishedOpenScanExpires)
{
    SliceClock::time_point guard;
    bool reached_guard = false;
    SlicedSource source;
    source.slice = [&](chl::ActiveRangeScan& scan)
    {
        if(scan.events.empty())
        {
            guard = SliceClock::now() + std::chrono::seconds(2);
            scan.events.push_back(eventAt(kStory, 50, 0));
        }
        // Bound the test even if the scan never checks its budget.
        reached_guard = SliceClock::now() >= guard;
        return reached_guard;
    };
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam(), true);
    keeper.retained.registerActiveSource(kStory, &source);
    chl::EventPredicate predicate;
    predicate.event_ids = {{50, 9, 0}};
    auto rpc = keeper.clientEngine->define("story_range_fetch").on(*keeper.keeperHandle);
    chl::HotRangeResponse const reply = rpc.timed(std::chrono::seconds(5),
                                                  kStory,
                                                  uint64_t{1},
                                                  uint64_t{1000},
                                                  uint64_t{10},
                                                  chl::TailPosition{},
                                                  true,
                                                  predicate,
                                                  uint64_t{20});
    keeper.retained.unregisterActiveSource(kStory, &source);
    expectNoScanClaim(reply);
    EXPECT_FALSE(reached_guard);
}

TEST(KeeperRecordingService, RetainedScanExpiresBetweenSlices)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 1024);
    ingestRetainedEvents(store, 64);
    chl::EventPredicate predicate;
    predicate.event_ids = {{1, 9, 0}, {64, 9, 0}};
    chl::FilteredRangeBudget budget;
    unsigned pauses = 0;
    auto const reply = RetentionAccess::scanRetainedWithBudget(
            store,
            kStory,
            predicate,
            budget,
            [&]
            {
                if(++pauses == 1)
                {
                    std::thread writer([&] { store.confirmPersisted(kStory, 2); });
                    writer.join();
                    budget.scan_ms = 0;
                }
            });
    EXPECT_FALSE(reply);
    EXPECT_EQ(pauses, 1u);
    EXPECT_EQ(store.fetchRange(kStory, 1, 1000, 10).known_W, 2u);
}

TEST_P(KeeperRecordingServiceWindow, OpenAndRetainedScansShareTheBudget)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam(), true);
    ingestRetainedEvents(keeper.retained, 64);
    SlicedSource source;
    source.slice = [&](chl::ActiveRangeScan& scan)
    {
        scan.events.push_back(eventAt(kStory, 50, 0));
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        return true;
    };
    keeper.retained.registerActiveSource(kStory, &source);
    chl::EventPredicate predicate;
    predicate.event_ids = {{50, 9, 0}};
    auto rpc = keeper.clientEngine->define("story_range_fetch").on(*keeper.keeperHandle);
    chl::HotRangeResponse const reply = rpc.timed(std::chrono::seconds(5),
                                                  kStory,
                                                  uint64_t{1},
                                                  uint64_t{1000},
                                                  uint64_t{10},
                                                  chl::TailPosition{},
                                                  true,
                                                  predicate,
                                                  uint64_t{20});
    keeper.retained.unregisterActiveSource(kStory, &source);
    expectNoScanClaim(reply);
    EXPECT_EQ(RetentionAccess::retainedSliceEnd(keeper.retained), SliceClock::time_point::min());
}

TEST_P(KeeperRecordingServiceWindow, RecordEventAnswersBetweenSlicesOnOneStream)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam(), true);
    SlicedSource source;
    std::optional<tl::async_response> record;
    unsigned slices = 0;
    bool answered_during_scan = false;
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    source.slice = [&](chl::ActiveRangeScan&)
    {
        if(++slices == 1)
        {
            ABT_pool pool = ABT_POOL_NULL;
            EXPECT_EQ(ABT_self_get_last_pool(&pool), ABT_SUCCESS);
            record.emplace(keeper.recordEvent->on(*keeper.keeperHandle).async(eventAt(kStory, kNow, 0)));
            // The progress stream can queue the RPC while this stream is
            // inside the first slice. Wait for it before testing the pause.
            std::size_t ready = 0;
            while(ready == 0 && std::chrono::steady_clock::now() < deadline)
            {
                if(ABT_pool_get_size(pool, &ready) != ABT_SUCCESS)
                {
                    break;
                }
                std::this_thread::yield();
            }
            EXPECT_EQ(ready, 1u);
        }
        if(slices < 8)
        {
            return false;
        }
        answered_during_scan = record->received();
        return answered_during_scan || keeper.queued() == 0 || std::chrono::steady_clock::now() >= deadline;
    };
    keeper.retained.registerActiveSource(kStory, &source);
    chl::EventPredicate predicate;
    predicate.kinds = {"match"};
    auto rpc = keeper.clientEngine->define("story_range_fetch").on(*keeper.keeperHandle);
    chl::HotRangeResponse const reply =
            rpc(kStory, kFloor, kNow + 1, uint64_t{10}, chl::TailPosition{}, true, predicate, uint64_t{5000});
    keeper.retained.unregisterActiveSource(kStory, &source);
    ASSERT_TRUE(record);
    int const result = record->wait();
    EXPECT_EQ(result, chl::CL_SUCCESS);
    EXPECT_GE(slices, 8u);
    EXPECT_TRUE(answered_during_scan);
    EXPECT_FALSE(reply.truncated);
}

TEST_P(KeeperRecordingServiceWindow, PipelineUnregistersAfterSealingBetweenOpenSlices)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam(), true);
    auto pipeline = std::make_unique<chl::KeeperStoryPipeline>(keeper.extraction,
                                                               keeper.retained,
                                                               "chron",
                                                               "story",
                                                               kStory,
                                                               kNow,
                                                               1);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    chl::EventDeque events;
    events.emplace_back(kStory, kNow, 9, 0, "first", block);
    events.emplace_back(kStory, kNow, 9, 1, "second", block);
    pipeline->mergeEvents(events);
    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};

    SlicedSource source;
    unsigned slices = 0;
    ABT_thread retirement = ABT_THREAD_NULL;
    auto retire = [&]
    {
        pipeline.reset();
        keeper.retained.unregisterActiveSource(kStory, &source);
    };
    source.slice = [&](chl::ActiveRangeScan& scan)
    {
        if(++slices != 1)
        {
            ADD_FAILURE() << "the source should be gone before the next slice";
            return true;
        }
        scan.events = pipeline->activeRange(0, UINT64_MAX, 1, predicate);
        ABT_pool pool = ABT_POOL_NULL;
        EXPECT_EQ(ABT_self_get_last_pool(&pool), ABT_SUCCESS);
        EXPECT_EQ(ABT_thread_create(
                          pool,
                          [](void* fn) { (*static_cast<decltype(retire)*>(fn))(); },
                          &retire,
                          ABT_THREAD_ATTR_NULL,
                          &retirement),
                  ABT_SUCCESS);
        return false;
    };
    keeper.retained.registerActiveSource(kStory, &source);
    auto rpc = keeper.clientEngine->define("story_range_fetch").on(*keeper.keeperHandle);
    chl::HotRangeResponse const reply =
            rpc(kStory, uint64_t{0}, UINT64_MAX, uint64_t{3}, chl::TailPosition{}, true, predicate, uint64_t{5000});
    ASSERT_NE(retirement, ABT_THREAD_NULL);
    EXPECT_EQ(ABT_thread_free(&retirement), ABT_SUCCESS);
    EXPECT_EQ(slices, 1u);
    EXPECT_EQ(reply.final_below, kNow + 1);
    EXPECT_EQ(reply.frontier_state, chl::FrontierState::CLAIM);
    EXPECT_FALSE(reply.truncated);
    ASSERT_EQ(reply.unconfirmed_events.size(), 2u);
    EXPECT_EQ(reply.unconfirmed_events[0].index(), 0u);
    EXPECT_EQ(reply.unconfirmed_events[1].index(), 1u);
}

TEST(KeeperRecordingService, OpenEventsAreFilteredBeforeTheCap)
{
    ensureLogger();
    constexpr std::size_t cap = 3;
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0, 0, true);
    chl::KeeperStoryPipeline pipeline(queue, store, "chron", "story", kStory, kNow, 1);
    chl::EventDeque events;
    for(std::size_t i = 0; i <= cap; ++i) { events.push_back(eventAt(kStory, kNow + i, static_cast<uint32_t>(i))); }
    chl::EventFields fields;
    fields.kind = "match";
    events.emplace_back(kStory, kNow + cap + 1, 9, 0, "match", chl::encodeEventFields(fields));
    pipeline.mergeEvents(events);

    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    auto const reply = store.fetchRange(kStory, kNow, kNow + kSecond, cap, {}, true, predicate);
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), kNow + cap + 1);
    EXPECT_TRUE(reply.events.empty());
    EXPECT_FALSE(reply.truncated);
}

TEST(KeeperRecordingService, OpenRangeContinuesPastAnEmptySliceAtTheSameTime)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue queue;
    chl::KeeperChunkRetentionStore store(queue, 0, 0, true);
    chl::KeeperStoryPipeline pipeline(queue, store, "chron", "story", kStory, kNow, 1);
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    constexpr auto last = static_cast<uint32_t>(2 * chl::kFilteredRangeSliceEvents);
    chl::EventDeque events;
    for(uint32_t index = 0; index <= last; ++index)
    {
        events.emplace_back(kStory, kNow, 9, index, "record", index == 0 || index == last ? block : "");
    }
    pipeline.mergeEvents(events);

    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};
    auto const full = store.fetchRange(kStory, kNow, kNow + 1, 2, {}, true, predicate);
    ASSERT_EQ(full.unconfirmed_events.size(), 2u);
    EXPECT_EQ(full.unconfirmed_events.front().index(), 0u);
    EXPECT_EQ(full.unconfirmed_events.back().index(), last);
    EXPECT_FALSE(full.truncated);

    auto const page = store.fetchRange(kStory, kNow, kNow + 1, 1, {}, true, predicate);
    ASSERT_EQ(page.unconfirmed_events.size(), 1u);
    EXPECT_EQ(page.unconfirmed_events.front().index(), 0u);
    EXPECT_TRUE(page.truncated);
}

// One nanosecond below the admission floor is refused and nothing is queued.
TEST_P(KeeperRecordingServiceWindow, LateEventIsRefusedAndNotQueued)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    EXPECT_EQ(keeper.record(eventAt(kStory, kFloor - 1, 0)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.record(eventAt(kStory, 1, 1)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_TRUE(keeper.registrationsSeenAtEnqueue().empty());
    auto const counts = keeper.queue.ingestCounters().counts(kStory);
    EXPECT_EQ(counts.too_late, 2u);
    EXPECT_EQ(counts.admitted, 0u);
    EXPECT_EQ(keeper.window.lowestRegistered(), kNoRegistration);
}

// One nanosecond beyond now + early bound is refused and nothing is queued.
TEST_P(KeeperRecordingServiceWindow, EarlyEventIsRefusedAndNotQueued)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow + kEarly + 1, 0)), chl::CL_ERR_EVENT_TOO_EARLY);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_TRUE(keeper.registrationsSeenAtEnqueue().empty());
    EXPECT_EQ(keeper.queue.ingestCounters().counts(kStory).too_early, 1u);
    EXPECT_EQ(keeper.window.lowestRegistered(), kNoRegistration);
}

// The floor itself, the clock and now + early bound are all admitted and
// queued, in order, each with its registration live just before its enqueue; refusals
// in between change nothing.
TEST_P(KeeperRecordingServiceWindow, EventsInsideTheWindowAreQueued)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    EXPECT_EQ(keeper.record(eventAt(kStory, kFloor, 0)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kStory, kFloor - 1, 1)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow, 2)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow + kEarly + 1, 3)), chl::CL_ERR_EVENT_TOO_EARLY);
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow + kEarly, 4)), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.queued(), 3u);
    EXPECT_EQ(keeper.active[0].time(), kFloor);
    EXPECT_EQ(keeper.active[1].time(), kNow);
    EXPECT_EQ(keeper.active[2].time(), kNow + kEarly);
    EXPECT_EQ(keeper.registrationsSeenAtEnqueue(), std::vector<uint64_t>(3, kFloor));
    EXPECT_EQ(keeper.queue.ingestCounters().counts(kStory).admitted, 3u);
    EXPECT_EQ(keeper.window.lowestRegistered(), kNoRegistration);
}

TEST_P(KeeperRecordingServiceWindow, InvalidFieldsBlockIsRefusedBeforeAdmission)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    auto event = eventAt(kStory, kNow, 0);
    event.fieldsBlock = "\x01"; // version byte without any fields

    EXPECT_EQ(keeper.record(event), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_TRUE(keeper.registrationsSeenAtEnqueue().empty());
    EXPECT_EQ(keeper.queue.ingestCounters().counts(kStory).admitted, 0u);
}

// A story chunk does not take an event with an empty record, so an
// acknowledged one would lose its fields.
TEST_P(KeeperRecordingServiceWindow, FieldsWithAnEmptyRecordAreRefusedBeforeAdmission)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    chl::EventFields fields;
    fields.kind = "failure";
    chl::LogEvent event(kStory, kNow, /*client=*/9, 0, "");
    event.fieldsBlock = chl::encodeEventFields(fields);
    ASSERT_FALSE(event.fieldsBlock.empty());

    EXPECT_EQ(keeper.record(event), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_TRUE(keeper.registrationsSeenAtEnqueue().empty());
    EXPECT_EQ(keeper.queue.ingestCounters().counts(kStory).admitted, 0u);
}

// While the handler is held at the observer, before the event is queued,
// the admitted event's registration is visible to a seal pass's scan at the
// floor it checked against. It is released once the event is queued, before
// the answer reaches the client.
TEST_P(KeeperRecordingServiceWindow, RegistrationIsLiveUntilTheEventIsQueued)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    RecordingKeeper::HeldRecord held(keeper, eventAt(kStory, kNow, 0));
    ASSERT_TRUE(keeper.gate.enteredWithin(std::chrono::seconds(10)));
    EXPECT_EQ(keeper.window.lowestRegistered(), kFloor);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_FALSE(held.answered());

    EXPECT_EQ(held.finish(), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.queued(), 1u);
    EXPECT_EQ(keeper.window.lowestRegistered(), kNoRegistration);
}

// An event for a story without a pipeline goes through ingestLogEvent to the
// orphan queue only if the window admits it, with its registration live.
TEST_P(KeeperRecordingServiceWindow, OrphanEventsAreChecked)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    EXPECT_EQ(keeper.record(eventAt(kOrphanStory, kFloor - 1, 0)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.record(eventAt(kOrphanStory, kNow + kEarly + 1, 1)), chl::CL_ERR_EVENT_TOO_EARLY);
    EXPECT_TRUE(keeper.queue.orphanStoryIds().empty());
    EXPECT_EQ(keeper.record(eventAt(kOrphanStory, kNow, 2)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.orphans(kOrphanStory), 1u);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_EQ(keeper.registrationsSeenAtEnqueue(), std::vector<uint64_t>(1, kFloor));
    auto const story_counts = keeper.queue.ingestCounters().counts(kOrphanStory);
    EXPECT_EQ(story_counts.admitted, 1u);
    EXPECT_EQ(story_counts.too_late, 1u);
    EXPECT_EQ(story_counts.too_early, 1u);
}

// Mode Off admits and queues every event, orphans included, holds no
// registration before the enqueue, and counts what Reject would have refused.
TEST_P(KeeperRecordingServiceWindow, OffAdmitsEverything)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam());
    EXPECT_EQ(keeper.record(eventAt(kStory, kFloor - 1, 0)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kStory, 1, 1)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow, 2)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kStory, kNow + kEarly + 1, 3)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.record(eventAt(kOrphanStory, kFloor - 1, 4)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.queued(), 4u);
    EXPECT_EQ(keeper.orphans(kOrphanStory), 1u);
    EXPECT_EQ(keeper.registrationsSeenAtEnqueue(), std::vector<uint64_t>(5, kNoRegistration));
    auto const story = keeper.queue.ingestCounters().counts(kStory);
    auto const orphan = keeper.queue.ingestCounters().counts(kOrphanStory);
    EXPECT_EQ(story.admitted + orphan.admitted, 5u);
    EXPECT_EQ(story.too_late + orphan.too_late, 3u);
    EXPECT_EQ(story.too_early + orphan.too_early, 1u);
}

TEST_P(KeeperRecordingServiceWindow, AggregatesWouldBeRefusalsAndDiscardsByStory)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam());
    ASSERT_EQ(keeper.record(eventAt(kStory, kFloor - 1, 0)), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.record(eventAt(kStory, kNow, 1)), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.record(eventAt(kOrphanStory, kNow + kEarly + 1, 2)), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.record(eventAt(kOrphanStory, kNow, 3)), chl::CL_SUCCESS);

    keeper.queue.shutDown();
    keeper.queue.shutDown();
    auto snapshot = keeper.queue.ingestCounters().snapshot();
    EXPECT_EQ(snapshot.totals.admitted, 4u);
    EXPECT_EQ(snapshot.totals.too_late, 1u);
    EXPECT_EQ(snapshot.totals.too_early, 1u);
    EXPECT_EQ(snapshot.totals.late_merges, 0u);
    EXPECT_EQ(snapshot.totals.discards, 2u);
    EXPECT_EQ(snapshot.stories.size(), 2u);

    auto const active = keeper.queue.ingestCounters().counts(kStory);
    EXPECT_EQ(active.admitted, 2u);
    EXPECT_EQ(active.too_late, 1u);
    EXPECT_EQ(active.too_early, 0u);
    EXPECT_EQ(active.discards, 0u);
    auto const orphan = keeper.queue.ingestCounters().counts(kOrphanStory);
    EXPECT_EQ(orphan.admitted, 2u);
    EXPECT_EQ(orphan.too_late, 0u);
    EXPECT_EQ(orphan.too_early, 1u);
    EXPECT_EQ(orphan.discards, 2u);
}

TEST(KeeperIngestCounters, ConcurrentFirstWritesShareOneCounterPerStory)
{
    chl::KeeperIngestCounters counters;
    constexpr unsigned writer_count = 8;
    constexpr unsigned story_count = 32;
    std::atomic<unsigned> ready{0};
    std::vector<std::thread> writers;
    for(unsigned i = 0; i < writer_count; ++i)
    {
        writers.emplace_back(
                [&]
                {
                    ++ready;
                    while(ready.load() < writer_count) std::this_thread::yield();
                    for(chl::StoryId story = 0; story < story_count; ++story)
                        counters.recordAdmission(story * 128, chl::Admission::Admitted, chl::Admission::TooLate);
                });
    }
    for(auto& writer: writers) writer.join();

    for(chl::StoryId story = 0; story < story_count; ++story)
    {
        EXPECT_EQ(counters.counts(story * 128).admitted, writer_count);
        EXPECT_EQ(counters.counts(story * 128).too_late, writer_count);
    }
    auto const snapshot = counters.snapshot();
    EXPECT_EQ(snapshot.totals.admitted, writer_count * story_count);
    EXPECT_EQ(snapshot.totals.too_late, writer_count * story_count);
    EXPECT_EQ(snapshot.stories.size(), story_count);
    EXPECT_EQ(snapshot.summaryStories().size(), 8u);
}


TEST(KeeperIngestCounters, FullBucketCountsOverflowAndKeepsOtherBucketsAvailable)
{
    chl::KeeperIngestCounters counters;
    for(chl::StoryId i = 0; i < 16; ++i)
        counters.recordAdmission(i * 256, chl::Admission::Admitted, chl::Admission::Admitted);

    constexpr chl::StoryId overflow = 16 * 256;
    counters.recordAdmission(overflow, chl::Admission::Admitted, chl::Admission::TooLate);
    counters.recordAdmission(overflow + 256, chl::Admission::TooEarly, chl::Admission::TooEarly);
    counters.recordDiscard(overflow, 2);
    counters.recordLateMergeDiscard(overflow);
    counters.recordAdmission(1, chl::Admission::TooLate, chl::Admission::TooLate);

    auto const snapshot = counters.snapshot();
    EXPECT_EQ(snapshot.totals.admitted, 17u);
    EXPECT_EQ(snapshot.totals.too_late, 2u);
    EXPECT_EQ(snapshot.totals.too_early, 1u);
    EXPECT_EQ(snapshot.totals.late_merges, 1u);
    EXPECT_EQ(snapshot.totals.discards, 3u);
    EXPECT_EQ(snapshot.other_stories.admitted, 1u);
    EXPECT_EQ(snapshot.other_stories.too_late, 1u);
    EXPECT_EQ(snapshot.other_stories.too_early, 1u);
    EXPECT_EQ(snapshot.other_stories.late_merges, 1u);
    EXPECT_EQ(snapshot.other_stories.discards, 3u);
    EXPECT_EQ(counters.counts(overflow), chl::IngestCounts{});
    auto const selected = snapshot.summaryStories();
    ASSERT_EQ(selected.size(), 1u);
    EXPECT_EQ(selected.front().first, 1u);
}

TEST(KeeperIngestCounters, PeriodicSummaryRanksNewProblemsAndExitRanksCumulativeTotals)
{
    chl::KeeperIngestCounters counters;
    for(chl::StoryId story = 0; story < 8; ++story) counters.recordDiscard(story, 20);
    auto const previous = counters.snapshot();

    counters.recordDiscard(7, 1);
    counters.recordDiscard(9, 2);
    counters.recordAdmission(9, chl::Admission::TooEarly, chl::Admission::TooEarly);
    counters.recordAdmission(6, chl::Admission::Admitted, chl::Admission::Admitted);
    auto const current = counters.snapshot();

    auto const recent = current.summaryStories(&previous);
    ASSERT_EQ(recent.size(), 8u);
    EXPECT_EQ(recent[0].first, 9u);
    EXPECT_EQ(recent[1].first, 7u);
    EXPECT_EQ(recent[2].first, 6u);

    auto const cumulative = current.summaryStories();
    ASSERT_EQ(cumulative.size(), 8u);
    EXPECT_EQ(cumulative[0].first, 7u);
    EXPECT_EQ(cumulative[1].first, 0u);
    EXPECT_EQ(cumulative.back().first, 6u);
}

// Under Off the ticket is already released when check() returns, so a
// handler held right before the enqueue holds no registration.
TEST_P(KeeperRecordingServiceWindow, OffHoldsNoRegistrationWhileQueueing)
{
    RecordingKeeper keeper(chl::IngestWindowMode::Off, GetParam());
    RecordingKeeper::HeldRecord held(keeper, eventAt(kStory, kFloor - 1, 0));
    ASSERT_TRUE(keeper.gate.enteredWithin(std::chrono::seconds(10)));
    EXPECT_EQ(keeper.window.lowestRegistered(), kNoRegistration);
    EXPECT_EQ(keeper.queued(), 0u);
    EXPECT_FALSE(held.answered());

    EXPECT_EQ(held.finish(), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.queued(), 1u);
}

INSTANTIATE_TEST_SUITE_P(Transports, KeeperRecordingServiceWindow, ::testing::Values("ofi+sockets", "ofi+tcp"));
