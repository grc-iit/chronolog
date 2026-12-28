#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <future>
#include <thread>
#include <vector>

#include <KeeperDataStore.h>
#include <WalObserver.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>

namespace
{
namespace chl = chronolog;

constexpr uint64_t second = 1'000'000'000;
constexpr uint64_t start = 100 * second;
constexpr uint64_t late = 5 * second;
constexpr uint64_t early = 30 * second;
constexpr uint32_t chunkSeconds = 10;
constexpr uint64_t chunkDuration = chunkSeconds * second;
constexpr chl::StoryId story = 42;

class KeeperFrontierSeal: public testing::Test
{
protected:
    explicit KeeperFrontierSeal(uint32_t grace = 60)
        : store(queue, extraction, tail, 4096, chunkSeconds, grace, 300, 300, &window, [this] { return now.load(); })
    {}

    static void SetUpTestSuite()
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "frontier_seal_test");
    }

    void TearDown() override
    {
        if(queue.hasStoryIngestionHandle(story))
        {
            store.stopStoryRecording(story);
            now += 100 * second;
            store.collectIngestedEvents();
            store.retireDecayedPipelines();
        }
    }

    void startStory(uint64_t time = start)
    {
        ASSERT_EQ(store.startStoryRecording("chronicle", "story", story, time), chl::CL_SUCCESS);
    }

    void admit(uint64_t time, uint32_t index = 0)
    {
        auto [decision, ticket] = window.check(time);
        ASSERT_EQ(decision, chl::Admission::Admitted);
        queue.ingestLogEvent({story, time, 1, index, "event"});
    }

    void expectChunk(uint64_t begin, uint64_t end, chl::EventSequence const& sequence)
    {
        auto* chunk = extraction.ejectStoryChunk();
        ASSERT_NE(chunk, nullptr);
        EXPECT_EQ(chunk->getStartTime(), begin);
        EXPECT_EQ(chunk->getEndTime(), end);
        EXPECT_EQ(chunk->getEventCount(), 1);
        EXPECT_NE(chunk->findEvent(sequence), nullptr);
        tail.markShipped(chunk);
        extraction.chunkProcessed();
    }

    thallium::abt argobots;
    std::atomic<uint64_t> now{start};
    chl::AdmissionWindow window{chl::IngestWindowMode::Reject, late, early, [this] { return now.load(); }};
    chl::IngestionQueue queue;
    chl::StoryChunkExtractionQueue extraction;
    chl::KeeperChunkRetentionStore tail{extraction, 32, 0, true};
    chl::KeeperDataStore store;
};

TEST_F(KeeperFrontierSeal, IdlePassSealsAtTheExactBoundInOrder)
{
    startStory();
    admit(start + 1);
    admit(start + chunkDuration, 1);
    admit(start + 2 * chunkDuration, 2);
    store.collectIngestedEvents();

    now = start + chunkDuration + late - 1;
    store.extractDecayedStoryChunks();
    EXPECT_TRUE(extraction.empty());

    now += 1;
    store.extractDecayedStoryChunks();
    EXPECT_EQ(window.floor(), start + chunkDuration);
    expectChunk(start, start + chunkDuration, {start + 1, 1, 0});
    EXPECT_TRUE(extraction.empty());

    now = start + 3 * chunkDuration + late;
    store.extractDecayedStoryChunks();
    expectChunk(start + chunkDuration, start + 2 * chunkDuration, {start + chunkDuration, 1, 1});
    expectChunk(start + 2 * chunkDuration, start + 3 * chunkDuration, {start + 2 * chunkDuration, 1, 2});
    EXPECT_TRUE(extraction.empty());
}

TEST_F(KeeperFrontierSeal, ConcurrentReplaysKeepEveryEventDuringSealing)
{
    using namespace std::chrono_literals;
    startStory();
    std::atomic<uint64_t> published{0};
    std::atomic<bool> done{false};
    std::atomic<unsigned> misses{0};
    std::atomic<unsigned> archive_only{0};
    std::array<unsigned, 8> fetches{};
    std::vector<std::thread> readers;
    for(std::size_t i = 0; i < fetches.size(); ++i)
    {
        readers.emplace_back(
                [&, i]
                {
                    while(!done.load())
                    {
                        auto const time = published.load();
                        if(time == 0)
                        {
                            std::this_thread::yield();
                            continue;
                        }
                        auto const reply = tail.fetchRange(story, time, time + 1, 4, {}, true);
                        auto const count = reply.events.size() + reply.unconfirmed_events.size();
                        auto const& events = reply.events.empty() ? reply.unconfirmed_events : reply.events;
                        if(reply.truncated || count > 1 || (count == 1 && events.front().time() != time) ||
                           (count == 0 && reply.known_W <= time))
                        {
                            ++misses;
                        }
                        if(count == 0 && reply.known_W > time)
                        {
                            ++archive_only;
                        }
                        ++fetches[i];
                    }
                });
    }

    auto const deadline = std::chrono::steady_clock::now() + 2s;
    unsigned shipped = 0;
    for(auto time = start; std::chrono::steady_clock::now() < deadline; time += chunkDuration)
    {
        now = time + late;
        admit(time + 1);
        store.collectIngestedEvents();
        published = time + 1;
        std::this_thread::sleep_for(3ms);
        now = time + chunkDuration + late;
        store.extractDecayedStoryChunks();
        auto* chunk = extraction.ejectStoryChunk();
        EXPECT_NE(chunk, nullptr);
        if(chunk == nullptr)
        {
            break;
        }
        auto const end = chunk->getEndTime();
        tail.markShipped(chunk);
        extraction.chunkProcessed();
        tail.confirmPersisted(story, end + 1);
        tail.releaseStoryTail(story);
        ++shipped;
        std::this_thread::sleep_for(1ms);
    }
    done = true;
    for(auto& reader: readers) { reader.join(); }
    EXPECT_GE(shipped, 2u);
    EXPECT_EQ(tail.retainedChunkCount(story), 0u);
    EXPECT_GT(archive_only.load(), 0u);
    for(auto count: fetches) { EXPECT_GT(count, 0u); }
    EXPECT_EQ(misses.load(), 0u);
}

TEST_F(KeeperFrontierSeal, ReplayKeepsOpenEventWhilePipelineRetires)
{
    using namespace std::chrono_literals;
    std::promise<void> final_merge_entered;
    std::promise<void> resume_final_merge;
    auto resume = resume_final_merge.get_future();
    bool retiring = false;
    unsigned retirement_clock_reads = 0;
    auto retirement_clock = [&]
    {
        // The first clock read sets the retirement time. The second comes
        // from merging the queued event before finalization moves the chunks.
        if(retiring && ++retirement_clock_reads == 2)
        {
            final_merge_entered.set_value();
            resume.wait();
        }
        return now.load();
    };
    chl::KeeperDataStore
            retiring_store{queue, extraction, tail, 4096, chunkSeconds, 60, 300, 300, &window, retirement_clock};
    auto const event = start + 1;
    ASSERT_EQ(retiring_store.startStoryRecording("chronicle", "story", story, start), chl::CL_SUCCESS);
    admit(event);
    retiring_store.collectIngestedEvents();
    auto const before = tail.fetchRange(story, event, event + 1, 4, {}, true);
    ASSERT_EQ(before.unconfirmed_events.size(), 1u);
    EXPECT_LE(retiring_store.sealedFrontier(story).value, event);
    ASSERT_EQ(retiring_store.stopStoryRecording(story), chl::CL_SUCCESS);
    now += 61 * second;
    admit(now + 1, 1);

    auto entered = final_merge_entered.get_future();
    retiring = true;
    auto retirement = std::async(std::launch::async, [&] { retiring_store.retireDecayedPipelines(); });
    auto const paused = entered.wait_for(2s);
    if(paused != std::future_status::ready)
    {
        resume_final_merge.set_value();
    }
    ASSERT_EQ(paused, std::future_status::ready);

    std::promise<void> fetch_started;
    auto started = fetch_started.get_future();
    auto fetch = std::async(std::launch::async,
                            [&]
                            {
                                fetch_started.set_value();
                                return tail.fetchRange(story, event, event + 1, 4, {}, true);
                            });
    started.wait();
    // An unregistered source lets the fetch finish before the seal and miss
    // the event. A registered source waits for the timeline lock.
    auto const fetch_while_paused = fetch.wait_for(100ms);
    resume_final_merge.set_value();
    auto const reply = fetch.get();
    retirement.get();

    EXPECT_EQ(fetch_while_paused, std::future_status::timeout);
    EXPECT_TRUE(reply.events.empty());
    EXPECT_EQ(reply.unconfirmed_events, before.unconfirmed_events);
    EXPECT_FALSE(reply.truncated);
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
}

TEST_F(KeeperFrontierSeal, RegistrationAndPendingEventBlockPeriodicSealing)
{
    startStory();
    admit(start + 1);
    store.collectIngestedEvents();
    auto [decision, ticket] = window.check(start + 2);
    ASSERT_EQ(decision, chl::Admission::Admitted);

    now = start + chunkDuration + late;
    store.extractDecayedStoryChunks();
    EXPECT_TRUE(extraction.empty());

    queue.ingestLogEvent({story, start + 2, 1, 1, "registered event"});
    ticket.release();
    store.extractDecayedStoryChunks();
    EXPECT_TRUE(extraction.empty());

    store.collectIngestedEvents();
    store.extractDecayedStoryChunks();
    auto* chunk = extraction.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(chunk->getStartTime(), start);
    EXPECT_EQ(chunk->getEventCount(), 2);
    tail.markShipped(chunk);
    extraction.chunkProcessed();
}

TEST_F(KeeperFrontierSeal, FourSecondOldOrphanMergesAfterTheFloorAdvances)
{
    const uint64_t orphan = start - 4 * second;
    admit(orphan);
    window.raiseFloor(start);
    startStory();
    store.extractDecayedStoryChunks();
    EXPECT_TRUE(extraction.empty());

    store.collectIngestedEvents();
    store.extractDecayedStoryChunks();
    expectChunk(start - chunkDuration, start, {orphan, 1, 0});
    EXPECT_TRUE(extraction.empty());
}

TEST_F(KeeperFrontierSeal, DurablePipelineStartsBelowARegisteredEvent)
{
    const uint64_t event = start - 4 * second;
    auto [decision, ticket] = window.check(event);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    window.raiseFloor(start);
    ASSERT_EQ(store.ensureStoryPipeline("chronicle", "story", story), chl::CL_SUCCESS);
    queue.ingestLogEvent({story, event, 1, 0, "registered event"});
    ticket.release();

    store.collectIngestedEvents();
    store.extractDecayedStoryChunks();
    expectChunk(start - chunkDuration, start, {event, 1, 0});
    EXPECT_EQ(queue.ingestCounters().counts(story).late_merges, 0u);
    EXPECT_EQ(queue.ingestCounters().counts(story).discards, 0u);
    EXPECT_TRUE(extraction.empty());
}

TEST_F(KeeperFrontierSeal, StoppedPipelineKeepsAFutureEventThroughEnqueueAndMerge)
{
    startStory();
    const uint64_t event = start + early;
    auto [decision, ticket] = window.check(event);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);

    now += 61 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    queue.ingestLogEvent({story, event, 1, 0, "queued after stop"});
    ticket.release();
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));
    EXPECT_TRUE(extraction.empty());

    store.collectIngestedEvents();
    store.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
    expectChunk(event, event + chunkDuration, {event, 1, 0});

    const uint64_t orphan = now;
    admit(orphan, 1);
    store.sealOrphanedEvents();
    expectChunk(orphan, orphan + 1, {orphan, 1, 1});
    EXPECT_TRUE(extraction.empty());
}

TEST_F(KeeperFrontierSeal, RetirementKeepsTheExistingExitDelay)
{
    startStory();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    window.raiseFloor(start + early + 1);
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));
    now += 60 * second;
    store.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
}

TEST_F(KeeperFrontierSeal, AdmissionBeforeClockRollbackCanBeRescuedAfterRetirement)
{
    startStory();
    now = start + 100 * second;
    window.raiseToClock();
    const uint64_t event = now + early;
    auto [decision, ticket] = window.check(event);
    ASSERT_EQ(decision, chl::Admission::Admitted);

    now = start;
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    now += 60 * second;
    store.retireDecayedPipelines();
    ASSERT_FALSE(queue.hasStoryIngestionHandle(story));

    queue.ingestLogEvent({story, event, 1, 0, "queued after clock rollback"});
    ticket.release();
    store.sealOrphanedEvents();
    expectChunk(event, event + 1, {event, 1, 0});
}

TEST_F(KeeperFrontierSeal, ShutdownFinalizesWithoutWaitingForTheSealBound)
{
    chl::KeeperDataStore immediateStore{queue, extraction, tail, 4096, chunkSeconds, 0, 300, 300, &window, [this] {
                                            return now.load();
                                        }};
    ASSERT_EQ(immediateStore.startStoryRecording("chronicle", "story", story, start), chl::CL_SUCCESS);
    admit(start + early);
    ASSERT_EQ(immediateStore.stopStoryRecording(story), chl::CL_SUCCESS);
    immediateStore.startDataCollection(1);
    auto shutdown = std::async(std::launch::async, [&] { immediateStore.shutdownDataCollection(); });
    auto status = shutdown.wait_for(std::chrono::seconds(15));
    EXPECT_EQ(status, std::future_status::ready);
    if(status != std::future_status::ready)
        window.raiseFloor(start + early + 1); // Let the join finish even if shutdown waited on the bound.
    shutdown.get();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
    EXPECT_EQ(immediateStore.nativeHandleCount(), 0u);
    auto const reply = tail.fetchRange(story, start + early, start + early + 1, 4, {}, true);
    EXPECT_TRUE(reply.events.empty());
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), start + early);
    expectChunk(start + early, start + early + chunkDuration, {start + early, 1, 0});
}

class KeeperDurableFrontierSeal: public KeeperFrontierSeal
{
protected:
    KeeperDurableFrontierSeal()
        : KeeperFrontierSeal(15)
    {}
};

TEST_F(KeeperDurableFrontierSeal, IdlePipelineWaitsForExitDelayAndLapseBound)
{
    ASSERT_EQ(store.ensureStoryPipeline("chronicle", "story", story), chl::CL_SUCCESS);
    now = 114 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now = 115 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now = 150 * second; // The floor equals the lapse time plus early.
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now += 1;
    store.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
}

TEST_F(KeeperDurableFrontierSeal, NewMergeExtendsTheLapseAndProtectsTheNextRegisteredWrite)
{
    ASSERT_EQ(store.ensureStoryPipeline("chronicle", "story", story), chl::CL_SUCCESS);
    now = 115 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    constexpr uint64_t first = 155 * second;
    constexpr uint64_t secondEvent = 156 * second;
    now = 125 * second;
    admit(first);
    store.collectIngestedEvents();
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now = 139 * second;
    window.raiseToClock();
    auto [decision, ticket] = window.check(secondEvent);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    EXPECT_EQ(window.lowestRegistered(), 134 * second);

    now = 140 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));
    now = 141 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));
    EXPECT_TRUE(extraction.empty());

    queue.ingestLogEvent({story, secondEvent, 1, 1, "registered during durable keepalive"});
    ticket.release();
    store.collectIngestedEvents();
    now = 156 * second;
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now = 175 * second + 1; // The old lapse cutoff (170 s) has passed.
    store.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));

    now = 191 * second + 1;
    store.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
    auto* chunk = extraction.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    EXPECT_EQ(chunk->getStartTime(), 150 * second);
    EXPECT_EQ(chunk->getEndTime(), 160 * second);
    EXPECT_EQ(chunk->getEventCount(), 2);
    EXPECT_NE(chunk->findEvent({first, 1, 0}), nullptr);
    EXPECT_NE(chunk->findEvent({secondEvent, 1, 1}), nullptr);
    tail.markShipped(chunk);
    extraction.chunkProcessed();
    EXPECT_TRUE(extraction.empty());
}

class DiscardObserver: public chl::WalObserver
{
public:
    void chunkWritten(chl::StoryId, chl::StoryChunk const&) override {}
    void chunkDiscarded(chl::StoryId, chl::StoryChunk const&) override {}
    void storyDropped(chl::StoryId) override {}
    void eventDiscarded(chl::StoryId id, chl::EventSequence const& sequence) override
    {
        discarded.emplace_back(id, sequence);
    }

    std::vector<std::pair<chl::StoryId, chl::EventSequence>> discarded;
};

TEST_F(KeeperFrontierSeal, RejectDiscardsBeforeTimelineStartAndCountsTheEvent)
{
    DiscardObserver observer;
    tail.setWalObserver(&observer);
    chl::KeeperStoryPipeline pipeline(extraction,
                                      tail,
                                      "chronicle",
                                      "story",
                                      story,
                                      start,
                                      chunkSeconds,
                                      60,
                                      chl::IngestWindowMode::Reject,
                                      {},
                                      &queue.ingestCounters());
    std::deque<chl::LogEvent> events{{story, start - 1, 1, 0, "late"}};
    pipeline.mergeEvents(events);
    tail.setWalObserver(nullptr);

    EXPECT_TRUE(events.empty());
    EXPECT_EQ(pipeline.TimelineStart(), start);
    EXPECT_EQ(pipeline.getAcceptanceWindow(), 60 * second);
    auto const story_counts = queue.ingestCounters().counts(story);
    EXPECT_EQ(story_counts.late_merges, 1u);
    EXPECT_EQ(story_counts.discards, 1u);
    auto const totals = queue.ingestCounters().snapshot().totals;
    EXPECT_EQ(totals.late_merges, 1u);
    EXPECT_EQ(totals.discards, 1u);
    EXPECT_TRUE(pipeline.activeTailSequences(1).empty());
    EXPECT_EQ(observer.discarded,
              (std::vector<std::pair<chl::StoryId, chl::EventSequence>>{{story, {start - 1, 1, 0}}}));
}

TEST_F(KeeperFrontierSeal, OffStillPrependsWidensAndRetires)
{
    chl::AdmissionWindow off(chl::IngestWindowMode::Off, late, early, [this] { return now.load(); });
    chl::KeeperDataStore offStore{queue, extraction, tail, 4096, chunkSeconds, 0, 300, 300, &off, [this] {
                                      return now.load();
                                  }};
    ASSERT_EQ(offStore.startStoryRecording("chronicle", "story", story, start), chl::CL_SUCCESS);
    // This timestamp is late even for the ingest window and lies a full
    // chunk before the start Off received from the visor.
    const uint64_t event = start - chunkDuration + 1;
    queue.ingestLogEvent({story, event, 1, 0, "late under off"});
    offStore.collectIngestedEvents();
    auto const open = tail.fetchRange(story, event, event + 1, 4, {}, true);
    ASSERT_EQ(open.unconfirmed_events.size(), 1u);
    ASSERT_EQ(offStore.stopStoryRecording(story), chl::CL_SUCCESS);
    now += chunkDuration;
    offStore.retireDecayedPipelines();
    ASSERT_TRUE(queue.hasStoryIngestionHandle(story));
    now += 3000;
    offStore.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
    auto const retired = tail.fetchRange(story, event, event + 1, 4, {}, true);
    EXPECT_TRUE(retired.events.empty());
    EXPECT_EQ(retired.unconfirmed_events, open.unconfirmed_events);
    expectChunk(start - chunkDuration, start, {event, 1, 0});
    EXPECT_EQ(queue.ingestCounters().counts(story).late_merges, 0u);
    EXPECT_EQ(queue.ingestCounters().counts(story).discards, 0u);
}

// Off counts what reject would refuse. Reject raises its floor on every seal
// pass, so after an idle minute and a clock step back it still refuses an
// event stamped before that minute. Off must count that event as too late.
TEST_F(KeeperFrontierSeal, OffRaisesTheFloorOnIdlePassesAsRejectDoes)
{
    chl::AdmissionWindow off(chl::IngestWindowMode::Off, late, early, [this] { return now.load(); });
    chl::KeeperDataStore offStore{queue, extraction, tail, 4096, chunkSeconds, 15, 300, 300, &off, [this] {
                                      return now.load();
                                  }};
    // The fixture's store records story on the shared queue; this one records another.
    chl::StoryId const offStory = story + 1;
    ASSERT_EQ(offStore.startStoryRecording("chronicle", "off story", offStory, start), chl::CL_SUCCESS);
    startStory();

    now = start + 60 * second + 1;
    offStore.extractDecayedStoryChunks();
    store.extractDecayedStoryChunks();
    EXPECT_EQ(window.floor(), start + 60 * second + 1 - late);
    EXPECT_EQ(off.floor(), window.floor());

    now = start + 10 * second;
    uint64_t const stamped = start + 20 * second;
    chl::Admission classification = chl::Admission::Admitted;
    auto [decision, ticket] = off.check(stamped, &classification);
    EXPECT_EQ(decision, chl::Admission::Admitted);
    EXPECT_EQ(classification, chl::Admission::TooLate);
    auto [rejected, rejectTicket] = window.check(stamped);
    EXPECT_EQ(rejected, chl::Admission::TooLate);

    ASSERT_EQ(offStore.stopStoryRecording(offStory), chl::CL_SUCCESS);
    now = start + 200 * second;
    offStore.retireDecayedPipelines();
    EXPECT_FALSE(queue.hasStoryIngestionHandle(offStory));
}

// Off seals by decay time. A pass at exactly a chunk's end plus the grace
// must seal it and return: the loop tested >= while the locked check tested
// >, so such a pass spun forever holding dataStoreMutex.
TEST_F(KeeperFrontierSeal, OffPassAtExactDecayTimeSealsTheHeadChunkAndReturns)
{
    constexpr uint32_t graceSeconds = 15;
    chl::KeeperStoryPipeline pipeline(extraction,
                                      tail,
                                      "chronicle",
                                      "story",
                                      story,
                                      start,
                                      chunkSeconds,
                                      graceSeconds,
                                      chl::IngestWindowMode::Off,
                                      {},
                                      &queue.ingestCounters());
    std::deque<chl::LogEvent> events{{story, start + 1, 1, 0, "event"}};
    pipeline.mergeEvents(events);

    auto pass = std::async(std::launch::async,
                           [&] { pipeline.extractDecayedStoryChunks(start + chunkDuration + graceSeconds * second); });
    if(pass.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
    {
        std::fprintf(stderr, "extractDecayedStoryChunks did not return at the exact decay time\n");
        std::_Exit(1);
    }
    pass.get();
    expectChunk(start, start + chunkDuration, {start + 1, 1, 0});
    EXPECT_TRUE(extraction.empty());
}
} // namespace
