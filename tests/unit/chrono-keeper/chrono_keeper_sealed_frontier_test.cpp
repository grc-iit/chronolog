#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <limits>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include <KeeperDataStore.h>
#include <WalObserver.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>

namespace chronolog
{
struct AdmissionWindowTestPeer
{
    static bool overwriteProvisionalFloor(AdmissionWindow& window, uint64_t floor)
    {
        auto slot = std::find_if(window.slots.begin(),
                                 window.slots.end(),
                                 [](auto const& registration) { return registration.claimed.load(); });
        if(slot == window.slots.end())
            return false;
        slot->floorSeen.store(floor);
        return true;
    }
};
} // namespace chronolog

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
        for(auto id: {story, otherStory})
            if(queue.hasStoryIngestionHandle(id))
                store.stopStoryRecording(id);
        now += 100 * second;
        store.collectIngestedEvents();
        store.retireDecayedPipelines();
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
    chl::AdmissionWindow window{chl::IngestWindowMode::Reject, late, early, [this] { return now.load(); }};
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
    EXPECT_EQ(store.sealedFrontier(story).value, start);
    EXPECT_EQ(store.sealedFrontier(otherStory).value, start);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());

    queue.ingestLogEvent({story, start + 1, 1, 0, "event"});
    ticket.release();
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story).value, start);
    EXPECT_EQ(store.sealedFrontier(otherStory).value, start + chunk);

    store.collectIngestedEvents();
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story).value, start + chunk);
    EXPECT_EQ(store.sealedFrontier(story).state, chl::FrontierState::CLAIM);
    auto events = fetch().unconfirmed_events;
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().time(), start + 1);
}

TEST_F(KeeperSealedFrontier, UnknownStoryUsesItsOldestOrphanOrTheSealBound)
{
    admit(start + 1);
    now = start + chunk + late;
    EXPECT_EQ(store.sealedFrontier(story).value, start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory).value, start + chunk);

    now = start;
    EXPECT_EQ(store.sealedFrontier(story).value, start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory).value, start + chunk);
}

TEST_F(KeeperSealedFrontier, FirstAcquirePreservesPreviouslyReportedBound)
{
    now = start + late + 5 * second;
    ASSERT_EQ(store.sealedFrontier(story).value, start + 5 * second);

    startRecording();
    EXPECT_EQ(store.sealedFrontier(story).value, start + 5 * second);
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
    EXPECT_EQ(store.sealedFrontier(story).value, bound);
    ASSERT_EQ(fetch().unconfirmed_events.size(), 1u);

    startRecording();
    EXPECT_EQ(store.sealedFrontier(story).value, bound);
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
    EXPECT_EQ(store.sealedFrontier(story).value, orphanTime);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());

    store.sealOrphanedEvents();
    EXPECT_EQ(store.sealedFrontier(story).value, start + early + 2 * chunk);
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
    EXPECT_EQ(store.sealedFrontier(id).value, start);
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
    ASSERT_EQ(store.sealedFrontier(story).value, start + chunk);
    ASSERT_EQ(fetch().unconfirmed_events.size(), 1u);

    store.applyWatermarkReport(story, chl::kStoryDroppedWatermark);
    EXPECT_TRUE(fetch().unconfirmed_events.empty());
    EXPECT_EQ(store.sealedFrontier(story).value, start + chunk);
    EXPECT_TRUE(queue.hasStoryIngestionHandle(story));
}

TEST_F(KeeperSealedFrontier, OffReturnsNoClaim)
{
    chl::AdmissionWindow off(chl::IngestWindowMode::Off, late, early, [this] { return now.load(); });
    chl::KeeperDataStore offStore(queue, extraction, tail, 4096, 10, 0, 300, 300, &off, [this] { return now.load(); });
    const auto frontier = offStore.sealedFrontier(story);
    EXPECT_EQ(frontier.value, 0u);
    EXPECT_EQ(frontier.state, chl::FrontierState::MODE_OFF);

    // A store without an admission window admits as Off does.
    chl::KeeperDataStore windowless(queue, extraction, tail, 4096, 10, 0, 300, 300);
    const auto windowlessFrontier = windowless.sealedFrontier(story);
    EXPECT_EQ(windowlessFrontier.value, 0u);
    EXPECT_EQ(windowlessFrontier.state, chl::FrontierState::MODE_OFF);
}

// A keeper clock at most the late bound past the epoch gives an admission
// floor of 0, so with the gate open the computed frontier is 0. It is still
// a claim, of nothing: NONE stays for a missing frontier source and for the
// player's stand-in for a keeper that did not answer.
TEST_F(KeeperSealedFrontier, ComputedZeroIsAClaim)
{
    std::atomic<uint64_t> nearEpoch{late};
    chl::AdmissionWindow nearEpochWindow(chl::IngestWindowMode::Reject,
                                         late,
                                         early,
                                         [&nearEpoch] { return nearEpoch.load(); });
    chl::KeeperDataStore nearEpochStore(queue,
                                        extraction,
                                        tail,
                                        4096,
                                        10,
                                        0,
                                        300,
                                        300,
                                        &nearEpochWindow,
                                        [&nearEpoch] { return nearEpoch.load(); });
    for(uint64_t clock: {late, late - 1, uint64_t{0}})
    {
        nearEpoch = clock;
        const auto frontier = nearEpochStore.sealedFrontier(story);
        EXPECT_EQ(frontier.value, 0u) << "clock " << clock;
        EXPECT_EQ(frontier.state, chl::FrontierState::CLAIM) << "clock " << clock;
    }
}

TEST_F(KeeperSealedFrontier, CeilingCapsClaimsAndZeroSkipsTheBoundRead)
{
    startRecording();
    store.setFrontierCeiling(start - 1);
    EXPECT_EQ(store.sealedFrontier(story).value, start - 1);
    EXPECT_EQ(store.sealedFrontier(story).state, chl::FrontierState::CLAIM);
    store.setFrontierCeiling(start);
    EXPECT_EQ(store.sealedFrontier(story).value, start);

    store.setFrontierCeiling(0);
    now = start + chunk + late;
    for(auto id: {story, otherStory})
    {
        const auto gated = store.sealedFrontier(id);
        EXPECT_EQ(gated.value, 0u);
        EXPECT_EQ(gated.state, chl::FrontierState::RESTART_GATE);
    }
    EXPECT_EQ(window.floor(), start);

    store.extractDecayedStoryChunks();
    store.setFrontierCeiling(start + chunk);
    for(auto id: {story, otherStory})
    {
        const auto open = store.sealedFrontier(id);
        EXPECT_EQ(open.value, start + chunk);
        EXPECT_EQ(open.state, chl::FrontierState::CLAIM);
    }
}

TEST_F(KeeperSealedFrontier, RegistrationAcrossFloorRaiseDoesNotLowerUnknownClaim)
{
    ASSERT_EQ(store.sealedFrontier(story).value, start);
    auto [decision, ticket] = window.check(start + 1);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    now = start + chunk + late;
    EXPECT_EQ(store.sealedFrontier(story).value, start);
    EXPECT_EQ(window.floor(), start + chunk);

    queue.ingestLogEvent({story, start + 1, 1, 0, "event"});
    ticket.release();
    EXPECT_EQ(store.sealedFrontier(story).value, start + 1);
    EXPECT_EQ(store.sealedFrontier(otherStory).value, start + chunk);
}

struct SealBoundProbe
{
    SealBoundProbe(std::atomic<uint64_t>& now,
                   chl::IngestionQueue& queue,
                   chl::StoryChunkExtractionQueue& extraction,
                   chl::KeeperChunkRetentionStore& tail)
        : window(chl::IngestWindowMode::Reject,
                 late,
                 early,
                 [&]
                 {
                     auto callback = std::exchange(onNextClockRead, {});
                     if(callback)
                         callback();
                     return now.load();
                 })
        , store(queue, extraction, tail, 4096, 10, 0, 300, 300, &window)
    {}

    std::function<void()> onNextClockRead;
    chl::AdmissionWindow window;
    chl::KeeperDataStore store;
};

TEST_F(KeeperSealedFrontier, StaleInitialRegistrationDoesNotLowerUnknownFrontier)
{
    SealBoundProbe probe(now, queue, extraction, tail);
    const auto staleFloor = probe.window.floor();
    now = start + chunk + late;
    ASSERT_EQ(probe.store.sealedFrontier(story).value, start + chunk);

    probe.onNextClockRead = [&]
    {
        // Model a slot that loaded the old floor, published after the fetch
        // above scanned it, and has yet to read its authoritative floor.
        ASSERT_TRUE(chl::AdmissionWindowTestPeer::overwriteProvisionalFloor(probe.window, staleFloor));
        EXPECT_EQ(probe.window.lowestRegistered(), staleFloor);
        EXPECT_EQ(probe.store.sealedFrontier(story).value, start + chunk);
    };
    EXPECT_EQ(probe.window.check(start + chunk + 1).first, chl::Admission::Admitted);
    EXPECT_FALSE(probe.onNextClockRead);
}

TEST_F(KeeperSealedFrontier, ScansAdmissionsAfterRaisingTheFloor)
{
    SealBoundProbe probe(now, queue, extraction, tail);
    std::optional<chl::AdmissionWindow::Ticket> inFlight;
    // Admit just before raiseToClock raises the floor. The ticket must be
    // seen by the ensuing scan, while its event is still outside the queue.
    probe.onNextClockRead = [&]
    {
        auto [decision, ticket] = probe.window.check(start + 1);
        EXPECT_EQ(decision, chl::Admission::Admitted);
        inFlight.emplace(std::move(ticket));
        now = start + chunk + late;
    };
    EXPECT_EQ(probe.store.sealedFrontier(story).value, start);
    EXPECT_EQ(probe.window.floor(), start + chunk);
}

TEST_F(KeeperSealedFrontier, ReadsPendingAfterTheFloorRaise)
{
    SealBoundProbe probe(now, queue, extraction, tail);
    const auto stamp = start + 1;
    auto [decision, ticket] = probe.window.check(stamp);
    ASSERT_EQ(decision, chl::Admission::Admitted);
    now = start + chunk + late;
    probe.onNextClockRead = [&]
    {
        queue.ingestLogEvent({story, stamp, 1, 0, "event"});
        ticket.release();
    };
    EXPECT_EQ(probe.store.sealedFrontier(story).value, stamp);
    EXPECT_EQ(probe.window.floor(), start + chunk);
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

class PausedEventDiscard: public chl::WalObserver
{
public:
    void chunkWritten(chl::StoryId, chl::StoryChunk const&) override {}
    void storyDropped(chl::StoryId) override {}
    void chunkDiscarded(chl::StoryId, chl::StoryChunk const&) override {}
    void eventDiscarded(chl::StoryId, chl::EventSequence const&) override
    {
        entered.set_value();
        resume.get_future().wait();
    }

    std::promise<void> entered;
    std::promise<void> resume;
};

TEST_F(KeeperSealedFrontier, ReadsWhileCollectionMergesAnotherStory)
{
    using namespace std::chrono_literals;
    startRecording();
    ASSERT_EQ(store.startStoryRecording("chronicle", "other", otherStory, start), chl::CL_SUCCESS);
    // The empty record forces a discard callback during the other story's merge.
    queue.ingestLogEvent({otherStory, start + 1, 1, 0, ""});

    PausedEventDiscard pause;
    tail.setWalObserver(&pause);
    auto entered = pause.entered.get_future();
    std::thread collector([&] { store.collectIngestedEvents(); });
    const auto status = entered.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    if(status == std::future_status::ready)
    {
        auto reader = std::async(std::launch::async, [&] { return store.sealedFrontier(story).value; });
        EXPECT_EQ(reader.wait_for(1s), std::future_status::ready);
        pause.resume.set_value();
        EXPECT_EQ(reader.get(), start);
    }
    else
    {
        pause.resume.set_value();
    }
    collector.join();
    tail.setWalObserver(nullptr);
}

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

TEST_F(KeeperSealedFrontier, FrontierWaitsForTheRetiringPipelineHandoff)
{
    using namespace std::chrono_literals;
    startRecording();
    admit(start + 1);
    store.collectIngestedEvents();
    ASSERT_EQ(store.sealedFrontier(story).value, start);
    ASSERT_EQ(store.stopStoryRecording(story), chl::CL_SUCCESS);
    now = start + late + early + chunk;
    tail.confirmPersisted(story, chl::kStoryDroppedWatermark);

    // The retention callback pauses finalize after the pipeline has left the
    // map and before it has finished handing off the open chunk.
    PausedChunkDiscard pause;
    tail.setWalObserver(&pause);
    auto entered = pause.entered.get_future();
    std::thread retiree([&] { store.retireDecayedPipelines(); });
    const auto status = entered.wait_for(5s);
    EXPECT_EQ(status, std::future_status::ready);
    if(status == std::future_status::ready)
    {
        std::promise<void> reading;
        auto reader = std::async(std::launch::async,
                                 [&]
                                 {
                                     reading.set_value();
                                     return store.sealedFrontier(story).value;
                                 });
        reading.get_future().wait();
        EXPECT_EQ(reader.wait_for(20ms), std::future_status::timeout);
        pause.resume.set_value();
        EXPECT_EQ(reader.get(), start + early + chunk);
    }
    else
    {
        pause.resume.set_value();
    }
    retiree.join();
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
                    const auto frontier = store.sealedFrontier(story).value;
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
    EXPECT_EQ(store.sealedFrontier(story).value, start + early + chunk);
    EXPECT_EQ(fetch().unconfirmed_events.size(), times.size());
}
} // namespace
