#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include <thallium.hpp>

#include <AdmissionWindow.h>
#include <KeeperDataStore.h>
#include <WalObserver.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>

namespace
{
namespace chl = chronolog;
using namespace std::chrono_literals;

constexpr uint64_t second = 1000000000ULL;
constexpr uint64_t start = 100 * second;
constexpr uint64_t late = 3 * second;
constexpr uint64_t early = 30 * second;
constexpr uint64_t noPending = std::numeric_limits<uint64_t>::max();
constexpr chl::StoryId story = 42;
constexpr chl::StoryId otherStory = 43;

class KeeperPendingEvents: public testing::Test
{
protected:
    static void SetUpTestSuite()
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "pending_events_test");
    }

    void TearDown() override
    {
        for(auto id: {story, otherStory})
        {
            if(queue.hasStoryIngestionHandle(id))
                store.stopStoryRecording(id);
        }
        now.fetch_add(early + late + second);
        store.collectIngestedEvents();
        store.retireDecayedPipelines();
    }

    void startStory(chl::StoryId id = story)
    {
        ASSERT_EQ(store.startStoryRecording("chronicle", std::to_string(id), id, start), chl::CL_SUCCESS);
    }

    void admit(chl::LogEvent const& event)
    {
        auto [admission, ticket] = window.check(event.time());
        ASSERT_EQ(admission, chl::Admission::Admitted);
        queue.ingestLogEvent(event);
    }

    void checkConcurrentCollection(bool startWithOrphans);

    thallium::abt argobots;
    std::atomic<uint64_t> now{start + late};
    chl::AdmissionWindow window{chl::IngestWindowMode::Reject, late, early, [this] { return now.load(); }};
    chl::IngestionQueue queue;
    chl::StoryChunkExtractionQueue extraction;
    chl::KeeperChunkRetentionStore tail{extraction, 2048, 0, true};
    chl::KeeperDataStore store{queue, extraction, tail, 4096, 1, 0, 300, 300, &window, [this] { return now.load(); }};
};

// Pause the native thread that holds the production merge or retention lock.
// The test only samples the seal bound while paused.
class PausedDiscard: public chl::WalObserver
{
public:
    void chunkWritten(chl::StoryId, chl::StoryChunk const&) override {}
    void storyDropped(chl::StoryId) override {}
    void eventDiscarded(chl::StoryId, chl::EventSequence const&) override { pause(); }
    void chunkDiscarded(chl::StoryId, chl::StoryChunk const&) override { pause(); }

    std::promise<void> entered;
    std::promise<void> resume;

private:
    void pause()
    {
        entered.set_value();
        resume.get_future().wait();
    }
};

TEST_F(KeeperPendingEvents, DisabledWindowHasNoSealBound)
{
    chl::KeeperDataStore withoutWindow(queue, extraction, tail);
    EXPECT_EQ(withoutWindow.sealBound(story), 0u);
    chl::AdmissionWindow off(chl::IngestWindowMode::Off, late, 30 * second, [&] { return now.load(); });
    chl::KeeperDataStore withoutFrontier(queue, extraction, tail, 4096, 1, 0, 300, 300, &off);
    EXPECT_EQ(withoutFrontier.sealBound(story), 0u);
}

TEST_F(KeeperPendingEvents, RegistrationThenActiveQueueHoldBoundOnStoppedStory)
{
    startStory();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);

    const uint64_t eventTime = start + 1;
    auto [admission, ticket] = window.check(eventTime);
    ASSERT_EQ(admission, chl::Admission::Admitted);
    now.store(start + 10 * second);
    EXPECT_EQ(store.sealBound(story), start);

    queue.ingestLogEvent({story, eventTime, 1, 0, "event"});
    ticket.release();
    EXPECT_EQ(store.sealBound(story), eventTime);

    store.collectIngestedEvents();
    EXPECT_EQ(store.sealBound(story), start + 7 * second);
    EXPECT_EQ(tail.getTailSequences(story, 1), (std::vector<chl::EventSequence>{{eventTime, 1, 0}}));
}

TEST_F(KeeperPendingEvents, PassiveMinimumSurvivesUntilMergeReturns)
{
    startStory();
    const uint64_t oldest = start + 1;
    admit({story, oldest, 1, 0, "oldest"});
    admit({story, start + 2, 1, 1, ""}); // Forces a discard after the oldest event was popped.
    now.store(start + 10 * second);

    PausedDiscard pause;
    tail.setWalObserver(&pause);
    auto entered = pause.entered.get_future();
    std::thread collector([&] { store.collectIngestedEvents(); });
    const auto status = entered.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    if(status == std::future_status::ready)
    {
        EXPECT_EQ(store.sealBound(story), oldest);
        admit({story, start + 10 * second, 1, 2, "next active batch"});
    }
    pause.resume.set_value();
    collector.join();
    tail.setWalObserver(nullptr);

    now.store(start + 20 * second);
    if(status == std::future_status::ready)
        EXPECT_EQ(store.sealBound(story), start + 10 * second);
    store.collectIngestedEvents();
    EXPECT_EQ(store.sealBound(story), start + 17 * second);
}

TEST_F(KeeperPendingEvents, UndrainedOrphanOnlyHoldsItsOwnStory)
{
    startStory(otherStory);
    const uint64_t oldest = start + 1;
    admit({story, oldest, 1, 0, "orphan of a story never started here"});
    now.store(start + 10 * second);

    store.collectIngestedEvents();
    store.sealOrphanedEvents();
    EXPECT_EQ(store.sealBound(otherStory), start + 7 * second);
    EXPECT_EQ(store.sealBound(story), oldest);
}

TEST_F(KeeperPendingEvents, OrphanDrainMovesTheBoundToTheHandle)
{
    const uint64_t oldest = start + 1;
    admit({story, oldest, 1, 0, "first orphan"});
    admit({otherStory, start + 2, 1, 1, "second orphan"});
    now.store(start + 10 * second);
    EXPECT_EQ(store.sealBound(otherStory), start + 2);

    startStory();
    queue.drainOrphanEvents();
    EXPECT_EQ(queue.oldestOrphanTime(story), noPending);
    EXPECT_EQ(queue.oldestOrphanTime(otherStory), start + 2);
    EXPECT_EQ(store.sealBound(story), oldest);

    startStory(otherStory);
    store.collectIngestedEvents();
    EXPECT_EQ(queue.oldestOrphanTime(story), noPending);
    EXPECT_EQ(store.sealBound(story), start + 7 * second);
    EXPECT_EQ(tail.getTailSequences(story, 1), (std::vector<chl::EventSequence>{{oldest, 1, 0}}));
}

TEST_F(KeeperPendingEvents, OrphanRescueRemainsPendingUntilRetentionCompletes)
{
    startStory();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    now.fetch_add(early + late + second);
    store.retireDecayedPipelines();
    ASSERT_FALSE(queue.hasStoryIngestionHandle(story));
    tail.confirmPersisted(story, chl::kStoryDroppedWatermark);

    const uint64_t oldest = window.floor() + 1;
    admit({story, oldest, 1, 0, "retired story orphan"});
    const uint64_t new_floor = now.fetch_add(10 * second) + 10 * second - late;

    PausedDiscard pause;
    tail.setWalObserver(&pause);
    auto entered = pause.entered.get_future();
    std::thread rescuer([&] { store.sealOrphanedEvents(); });
    const auto status = entered.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    if(status == std::future_status::ready)
    {
        EXPECT_EQ(queue.oldestOrphanTime(story), oldest);
        EXPECT_EQ(store.sealBound(story), oldest);
        EXPECT_EQ(store.sealBound(otherStory), new_floor);
    }
    pause.resume.set_value();
    rescuer.join();
    tail.setWalObserver(nullptr);

    EXPECT_EQ(queue.oldestOrphanTime(story), noPending);
    EXPECT_EQ(store.sealBound(otherStory), new_floor);
}

void KeeperPendingEvents::checkConcurrentCollection(bool startWithOrphans)
{
    if(!startWithOrphans)
        startStory();
    constexpr unsigned writerCount = 16;
    constexpr unsigned eventsPerWriter = 64;
    constexpr unsigned eventCount = writerCount * eventsPerWriter;
    std::atomic<bool> go{false};
    std::atomic<bool> pipelineStarted{!startWithOrphans};
    std::atomic<bool> scannedOrphans{false};
    std::atomic<unsigned> liveWriters{writerCount};
    std::atomic<unsigned> admitted{0};
    std::mutex collectionAndSeal; // Model the production store lock around merge and seal.
    uint64_t sealedThrough = start;
    std::set<chl::EventSequence> merged;

    auto collect = [&]
    {
        std::lock_guard lock(collectionAndSeal);
        store.collectIngestedEvents();
        for(auto const& sequence: tail.getTailSequences(story, eventCount))
        {
            if(merged.insert(sequence).second)
                EXPECT_GE(std::get<0>(sequence), sealedThrough);
        }
    };

    std::vector<std::thread> writers;
    for(unsigned writer = 0; writer < writerCount; ++writer)
    {
        writers.emplace_back(
                [&, writer]
                {
                    while(!go.load()) { std::this_thread::yield(); }
                    for(unsigned i = 0; i < eventsPerWriter; ++i)
                    {
                        if(i == 1)
                        {
                            while(!pipelineStarted.load()) { std::this_thread::yield(); }
                        }
                        auto time = now.fetch_add(second / writerCount);
                        auto [admission, ticket] = window.check(time);
                        if(admission == chl::Admission::Admitted)
                        {
                            std::this_thread::yield();
                            queue.ingestLogEvent({story, time, writer + 1, i, "concurrent event"});
                            admitted.fetch_add(1);
                        }
                        else
                        {
                            EXPECT_EQ(admission, chl::Admission::TooLate);
                        }
                    }
                    liveWriters.fetch_sub(1);
                });
    }

    std::thread collector(
            [&]
            {
                while(liveWriters.load() != 0)
                {
                    // Production drains orphans before taking the store lock.
                    if(startWithOrphans)
                        queue.drainOrphanEvents();
                    collect();
                    std::this_thread::yield();
                }
            });
    std::thread sealer(
            [&]
            {
                while(liveWriters.load() != 0)
                {
                    {
                        std::lock_guard lock(collectionAndSeal);
                        const bool firstOrphans = !pipelineStarted.load() && !scannedOrphans.load() &&
                                                  queue.oldestOrphanTime(story) != noPending;
                        if(firstOrphans)
                            now.fetch_add(2 * late);
                        auto bound = store.sealBound(story);
                        sealedThrough = std::max(sealedThrough, bound - bound % second);
                        if(firstOrphans)
                            scannedOrphans.store(true);
                    }
                    std::this_thread::yield();
                }
            });
    go.store(true);
    if(startWithOrphans)
    {
        // Let the seal thread observe an orphan before creating its handle.
        while(!scannedOrphans.load()) { std::this_thread::yield(); }
        std::lock_guard lock(collectionAndSeal);
        startStory();
        pipelineStarted.store(true);
    }

    for(auto& writer: writers) writer.join();
    collector.join();
    sealer.join();
    collect();

    EXPECT_GT(sealedThrough, start);
    EXPECT_GE(admitted.load(), writerCount);
    EXPECT_EQ(merged.size(), admitted.load());
    EXPECT_EQ(queue.oldestOrphanTime(story), noPending);
}

TEST_F(KeeperPendingEvents, ConcurrentCollectionDoesNotMergeIntoSealedChunks)
{
    checkConcurrentCollection(/*startWithOrphans=*/false);
}

TEST_F(KeeperPendingEvents, ConcurrentOrphanDrainDoesNotMergeIntoSealedChunks)
{
    checkConcurrentCollection(/*startWithOrphans=*/true);
}

} // namespace
