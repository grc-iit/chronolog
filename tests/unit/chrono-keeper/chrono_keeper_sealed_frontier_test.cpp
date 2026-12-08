#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <limits>
#include <thread>
#include <utility>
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
constexpr uint64_t chunk = 10 * second;
constexpr chl::StoryId story = 42;
constexpr chl::StoryId otherStory = 43;

class KeeperSealedFrontier: public testing::Test
{
protected:
    static void SetUpTestSuite()
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "sealed_frontier_test");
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

    void startRecording() { ASSERT_EQ(store.startStoryRecording("chronicle", "story", story, start), chl::CL_SUCCESS); }

    void admit(uint64_t time, uint32_t index = 0)
    {
        auto [decision, ticket] = window.check(time);
        ASSERT_EQ(decision, chl::Admission::Admitted);
        queue.ingestLogEvent({story, time, 1, index, "event"});
    }

    chl::HotRangeResponse fetch(chl::StoryId id = story)
    {
        return tail.fetchRange(id, 0, std::numeric_limits<uint64_t>::max(), 4096);
    }

    thallium::abt argobots;
    std::atomic<uint64_t> now{start + late};
    chl::AdmissionWindow window{chl::IngestMode::Reject, late, early, [this] { return now.load(); }};
    chl::IngestionQueue queue;
    chl::StoryChunkExtractionQueue extraction;
    chl::KeeperChunkRetentionStore tail{extraction, 1};
    chl::KeeperDataStore store{queue, extraction, tail, 4096, 10, 0, 300, 300, &window, [this] { return now.load(); }};
};

TEST_F(KeeperSealedFrontier, RegistrationAndQueuedWriteHoldRecordedFrontier)
{
    startRecording();
    auto [decision, ticket] = window.check(start + 1);
    ASSERT_EQ(decision, chl::Admission::Admitted);

    now = start + chunk + late;
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story), start);
    EXPECT_EQ(store.sealedFrontier(otherStory), start);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());

    queue.ingestLogEvent({story, start + 1, 1, 0, "event"});
    ticket.release();
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story), start);
    EXPECT_EQ(store.sealedFrontier(otherStory), start + chunk);

    store.collectIngestedEvents();
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story), start + chunk);
    auto events = fetch().unconfirmed_events;
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().time(), start + 1);
}

TEST_F(KeeperSealedFrontier, UnknownStoryUsesItsOldestOrphanOrTheSealBound)
{
    admit(start + 1);
    now = start + chunk + late;
    EXPECT_EQ(store.sealedFrontier(story), start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory), start + chunk);

    now = start;
    EXPECT_EQ(store.sealedFrontier(story), start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory), start + chunk);
}

TEST_F(KeeperSealedFrontier, FirstAcquirePreservesPreviouslyReportedBound)
{
    now = start + late + 5 * second;
    ASSERT_EQ(store.sealedFrontier(story), start + 5 * second);

    startRecording();
    EXPECT_EQ(store.sealedFrontier(story), start + 5 * second);
    EXPECT_EQ(window.check(start + 5 * second - 1).first, chl::Admission::TooLate);
    EXPECT_EQ(window.check(start + 5 * second).first, chl::Admission::Admitted);
}

TEST_F(KeeperSealedFrontier, RetiredStoryUsesSealBoundAndKeepsItOnReacquire)
{
    startRecording();
    admit(start + 1);
    store.collectIngestedEvents();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    now = start + late + early + chunk + 1;
    store.retireDecayedPipelines();
    ASSERT_FALSE(queue.hasStoryIngestionHandle(story));
    auto bound = start + early + chunk + 1;
    EXPECT_EQ(store.sealedFrontier(story), bound);
    ASSERT_EQ(fetch().unconfirmed_events.size(), 1u);

    startRecording();
    EXPECT_EQ(store.sealedFrontier(story), bound);
    EXPECT_EQ(window.check(bound - 1).first, chl::Admission::TooLate);
}

TEST_F(KeeperSealedFrontier, RetiredOrphanHoldsBoundUntilRescued)
{
    startRecording();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    now = start + late + early + chunk;
    store.retireDecayedPipelines();
    ASSERT_FALSE(queue.hasStoryIngestionHandle(story));

    const auto orphanTime = start + early + chunk + 1;
    admit(orphanTime);
    now += chunk;
    EXPECT_EQ(store.sealedFrontier(story), orphanTime);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());

    store.sealOrphanedEvents();
    EXPECT_EQ(store.sealedFrontier(story), start + early + 2 * chunk);
    auto events = fetch().unconfirmed_events;
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().time(), orphanTime);
}

TEST_F(KeeperSealedFrontier, StartupReplayIsFetchableWithoutAPipeline)
{
    chl::RecoveredState recovered;
    auto& recoveredStory = recovered.stories[story];
    recoveredStory.wal_story_id = story;
    recoveredStory.has_names = true;
    recoveredStory.chronicle = "chronicle";
    recoveredStory.story = "recovered";
    recoveredStory.events.emplace(chl::EventSequence{start - 1, 1, 0},
                                  chl::LogEvent{story, start - 1, 1, 0, "recovered event"});
    auto id = chl::recoveredStoryId(recoveredStory);
    ASSERT_EQ(store.replayRecoveredEvents(recovered), 1u);
    EXPECT_FALSE(queue.hasStoryIngestionHandle(id));
    EXPECT_EQ(store.sealedFrontier(id), start);
    auto events = fetch(id).unconfirmed_events;
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().time(), start - 1);
}

TEST_F(KeeperSealedFrontier, DestroyDropsRetainedEventsAndKeepsReportedBound)
{
    startRecording();
    admit(start + 1);
    store.collectIngestedEvents();
    now = start + chunk + late;
    store.extractDecayedStoryChunks();
    ASSERT_EQ(store.sealedFrontier(story), start + chunk);
    ASSERT_EQ(fetch().unconfirmed_events.size(), 1u);

    store.applyWatermarkReport(story, chl::kStoryDroppedWatermark);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());
    EXPECT_EQ(store.sealedFrontier(story), start + chunk);
    EXPECT_TRUE(queue.hasStoryIngestionHandle(story));
}

TEST_F(KeeperSealedFrontier, OffReturnsNoClaim)
{
    chl::AdmissionWindow off(chl::IngestMode::Off, late, early, [this] { return now.load(); });
    chl::KeeperDataStore offStore(queue, extraction, tail, 4096, 10, 0, 300, 300, &off, [this] { return now.load(); });
    EXPECT_EQ(offStore.sealedFrontier(story), 0u);
}

TEST_F(KeeperSealedFrontier, CeilingCapsClaimsAndZeroSkipsTheBoundRead)
{
    startRecording();
    store.setFrontierCeiling(start - 1);
    EXPECT_EQ(store.sealedFrontier(story), start - 1);
    store.setFrontierCeiling(start);
    EXPECT_EQ(store.sealedFrontier(story), start);

    store.setFrontierCeiling(0);
    now = start + chunk + late;
    EXPECT_EQ(store.sealedFrontier(story), 0u);
    EXPECT_EQ(store.sealedFrontier(otherStory), 0u);
    EXPECT_EQ(window.floor(), start);

    store.extractDecayedStoryChunks();
    store.setFrontierCeiling(start + chunk);
    EXPECT_EQ(store.sealedFrontier(story), start + chunk);
    EXPECT_EQ(store.sealedFrontier(otherStory), start + chunk);
}

TEST_F(KeeperSealedFrontier, RegistrationAcrossFloorRaiseDoesNotLowerUnknownClaim)
{
    ASSERT_EQ(store.sealedFrontier(story), start);
    auto [decision, ticket] = window.check(start + 1);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    now = start + chunk + late;
    EXPECT_EQ(store.sealedFrontier(story), start);
    EXPECT_EQ(window.floor(), start + chunk);

    queue.ingestLogEvent({story, start + 1, 1, 0, "event"});
    ticket.release();
    EXPECT_EQ(store.sealedFrontier(story), start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory), start + chunk);
}

TEST_F(KeeperSealedFrontier, SamplesUnknownClaimDuringInitialRegistration)
{
    std::function<void()> duringCheck;
    chl::AdmissionWindow probeWindow(chl::IngestMode::Reject,
                                     late,
                                     early,
                                     [&]
                                     {
                                         auto probe = std::exchange(duringCheck, {});
                                         if(probe)
                                             probe();
                                         return now.load();
                                     });
    chl::KeeperDataStore probeStore(queue, extraction, tail, 4096, 10, 0, 300, 300, &probeWindow);
    now = start + chunk + late;
    ASSERT_EQ(probeStore.sealedFrontier(story), start + chunk);

    duringCheck = [&] { EXPECT_EQ(probeStore.sealedFrontier(story), start + chunk); };
    EXPECT_EQ(probeWindow.check(start + chunk + 1).first, chl::Admission::Admitted);
    EXPECT_FALSE(duringCheck);
}

class PausedChunkDiscard: public chl::WalObserver
{
public:
    void chunkWritten(chl::StoryId, chl::StoryChunk const&) override {}
    void storyDropped(chl::StoryId) override {}
    void eventDiscarded(chl::StoryId, chl::EventSequence const&) override {}
    void chunkDiscarded(chl::StoryId, chl::StoryChunk const&) override
    {
        entered.set_value();
        resume.get_future().wait();
    }

    std::promise<void> entered;
    std::promise<void> resume;
};

TEST_F(KeeperSealedFrontier, TimelineStartWaitsForSealedChunkHandoff)
{
    using namespace std::chrono_literals;
    chl::KeeperStoryPipeline pipeline(extraction, tail, "chronicle", "story", story, start, 10, 0);
    chl::EventDeque batch{{story, start + 1, 1, 0, "event"}};
    pipeline.mergeEvents(batch);
    tail.confirmPersisted(story, chl::kStoryDroppedWatermark);

    // The discard callback pauses the retention store before the handoff
    // returns. The timeline must stay unreadable until that call finishes.
    PausedChunkDiscard pause;
    tail.setWalObserver(&pause);
    auto entered = pause.entered.get_future();
    std::thread sealer([&] { pipeline.sealStoryChunksThrough(start + chunk); });
    const auto status = entered.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    if(status == std::future_status::ready)
    {
        std::promise<void> reading;
        auto reader = std::async(std::launch::async,
                                 [&]
                                 {
                                     reading.set_value();
                                     return pipeline.TimelineStart();
                                 });
        reading.get_future().wait();
        EXPECT_EQ(reader.wait_for(20ms), std::future_status::timeout);
        pause.resume.set_value();
        EXPECT_EQ(reader.get(), start + chunk);
    }
    else
    {
        pause.resume.set_value();
    }
    sealer.join();
    tail.setWalObserver(nullptr);
}

TEST_F(KeeperSealedFrontier, ConcurrentSealAndRetireKeepSampledFrontierFetchable)
{
    startRecording();
    std::vector<uint64_t> times;
    for(uint32_t index = 0; index < 300; ++index)
    {
        auto time = start + 1 + index * (second / 10);
        times.push_back(time);
        admit(time, index);
    }
    store.collectIngestedEvents();
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);

    std::promise<void> firstRead;
    std::atomic<bool> finished{false};
    std::thread reader(
            [&]
            {
                uint64_t previous = 0;
                bool first = true;
                do {
                    const auto frontier = store.sealedFrontier(story);
                    const auto response = fetch();
                    EXPECT_GE(frontier, previous);
                    EXPECT_FALSE(response.truncated);
                    for(auto it = times.begin(); it != times.end() && *it < frontier; ++it)
                    {
                        const auto present = std::any_of(response.unconfirmed_events.begin(),
                                                         response.unconfirmed_events.end(),
                                                         [it](auto const& event) { return event.time() == *it; });
                        EXPECT_TRUE(present) << "missing event " << *it << " below frontier " << frontier;
                    }
                    if(std::exchange(first, false))
                        firstRead.set_value();
                    previous = frontier;
                } while(!finished.load());
            });
    firstRead.get_future().wait();
    now = start + late + chunk;
    store.extractDecayedStoryChunks();
    now = start + late + early + chunk;
    store.retireDecayedPipelines();
    finished = true;
    reader.join();

    EXPECT_FALSE(queue.hasStoryIngestionHandle(story));
    EXPECT_EQ(store.sealedFrontier(story), start + early + chunk);
    EXPECT_EQ(fetch().unconfirmed_events.size(), times.size());
}
} // namespace
