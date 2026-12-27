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
#include <KeeperChunkRetentionStore.h>
#include <KeeperRecordingService.h>
#include <StoryChunkExtractionQueue.h>
#include <StoryIngestionHandle.h>

namespace chl = chronolog;
namespace tl = thallium;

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
    RecordingKeeper(chl::IngestWindowMode mode, std::string const& transport)
        : window(mode, kLate, kEarly, [] { return kNow; })
    {
        ensureLogger();
        queue.addStoryIngestionHandle(kStory, &handle);
        keeperEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        clientEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        chl::KeeperRecordingService::CreateKeeperRecordingService(*keeperEngine,
                                                                  kProvider,
                                                                  queue,
                                                                  retained,
                                                                  window,
                                                                  {},
                                                                  [this](chl::LogEvent const&)
                                                                  {
                                                                      {
                                                                          std::lock_guard<std::mutex> lock(seenMutex);
                                                                          registeredAtEnqueue.push_back(
                                                                                  window.lowestRegistered());
                                                                      }
                                                                      gate.pass();
                                                                  });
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
    chl::KeeperChunkRetentionStore retained{extraction, 1024, 0};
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

} // namespace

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
