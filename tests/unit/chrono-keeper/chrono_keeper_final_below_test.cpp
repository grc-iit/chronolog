// Unit tests for HotRangeResponse::final_below and frontier_state and
// KeeperRecordingService's story_range_fetch sampling order:
//   - a default-constructed reply makes no claim (frontier_state NONE);
//   - wire serialization round trip with final_below serialized after
//     truncated, frontier_state (one byte) after final_below, and answered
//     left off the wire;
//   - sealedFrontier sampled before the retention snapshot is taken (a test
//     that fails if the order is reversed);
//   - a truncated reply carries the sampled final_below with CLAIM;
//   - ingest mode Off and a closed restart gate (ceiling 0) report
//     final_below = 0 with MODE_OFF and RESTART_GATE, truncated or not, and
//     an empty frontier callback reports 0 with NONE;
//   - sealing and retirement on another thread while story_range_fetch runs
//     never claim an unreturned event: below final_below for a full reply,
//     and below final_below and up to the last served key for a truncated
//     one, and an uncapped fetch after retirement returns every event;
//   - a late chunk below known_W and final_below is in unconfirmed_events until
//     the grapher has written it and the archive visibility delay has passed.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <abt.h>
#include <cereal/archives/binary.hpp>
#include <thallium.hpp>

#include <ChunkReceipt.h>
#include <HotRangeResponse.h>
#include <TailPosition.h>
#include <StoryChunk.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>

#include <AdmissionWindow.h>
#include <IngestionQueue.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperDataStore.h>
#include <KeeperRecordingService.h>
#include <StoryChunkExtractionQueue.h>

namespace chl = chronolog;
namespace tl = thallium;

namespace
{
void ensureLoggerAndArgobots()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "final_below_test_logger");
        // Never finalized, so margo leaves Argobots alone at engine finalize.
        ABT_init(0, nullptr);
        done = true;
    }
}

constexpr uint64_t kSecond = 1'000'000'000ull;
constexpr uint64_t kStart = 100 * kSecond;
constexpr uint64_t kChunk = 10 * kSecond;
constexpr uint64_t kLate = 5 * kSecond;
constexpr uint64_t kEarly = 30 * kSecond;
constexpr uint32_t kChunkSecs = 10;
constexpr uint32_t kDecaySecs = 15;
constexpr uint16_t kProvider = 41;
constexpr uint16_t kEmptyFrontierProvider = 42;
constexpr chl::StoryId kStory = 77;

struct FetchKeeper
{
    FetchKeeper(chl::IngestWindowMode mode,
                std::string const& transport,
                chl::SealedFrontierFunction custom_frontier = {},
                std::size_t tail_capacity = 1024,
                std::chrono::milliseconds archive_visibility_delay = std::chrono::milliseconds(0),
                bool live_tail_read = false)
        : window(mode, kLate, kEarly, [this] { return now.load(); })
        , retained(extraction, tail_capacity, 0, live_tail_read, archive_visibility_delay)
        , store(queue,
                extraction,
                retained,
                4096,
                kChunkSecs,
                kDecaySecs,
                300,
                300,
                &window,
                [this] { return now.load(); })
    {
        ensureLoggerAndArgobots();
        keeperEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        clientEngine = std::make_unique<tl::engine>(transport + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);

        chl::SealedFrontierFunction frontier =
                custom_frontier
                        ? std::move(custom_frontier)
                        : chl::SealedFrontierFunction{[this](chl::StoryId id) { return store.sealedFrontier(id); }};

        chl::KeeperRecordingService::CreateKeeperRecordingService(*keeperEngine,
                                                                  kProvider,
                                                                  queue,
                                                                  retained,
                                                                  window,
                                                                  {},
                                                                  {},
                                                                  std::move(frontier));
        chl::KeeperRecordingService::CreateKeeperRecordingService(*keeperEngine,
                                                                  kEmptyFrontierProvider,
                                                                  queue,
                                                                  retained,
                                                                  window);

        fetchRpc.emplace(clientEngine->define("story_range_fetch"));
        endpoint.emplace(clientEngine->lookup(keeperEngine->self()));
        keeperHandle.emplace(*endpoint, kProvider);
        emptyFrontierHandle.emplace(*endpoint, kEmptyFrontierProvider);
    }

    ~FetchKeeper()
    {
        if(queue.hasStoryIngestionHandle(kStory))
        {
            store.stopStoryRecording(kStory);
            now += 100 * kSecond;
            store.collectIngestedEvents();
            store.retireDecayedPipelines();
        }
        emptyFrontierHandle.reset();
        keeperHandle.reset();
        endpoint.reset();
        fetchRpc.reset();
        clientEngine->finalize();
        // Deletes the recording services before the stores they borrow.
        keeperEngine->finalize();
    }

    void startRecording(uint64_t start_time = kStart)
    {
        ASSERT_EQ(store.startStoryRecording("chron", "story", kStory, start_time), chl::CL_SUCCESS);
    }

    void admit(uint64_t time, uint32_t index = 0)
    {
        auto [decision, ticket] = window.check(time);
        ASSERT_EQ(decision, chl::Admission::Admitted);
        queue.ingestLogEvent(chl::LogEvent(kStory, time, 1, index, "payload"));
    }

    chl::HotRangeResponse fetch(uint64_t start = 0,
                                uint64_t end = std::numeric_limits<uint64_t>::max(),
                                uint64_t max_events = 4096,
                                chl::StoryId id = kStory)
    {
        return fetchRpc->on(*keeperHandle)(id,
                                           start,
                                           end,
                                           max_events,
                                           chl::TailPosition{},
                                           false,
                                           chl::EventPredicate{},
                                           uint64_t{5000});
    }

    chl::HotRangeResponse fetchFromEmptyFrontierService(uint64_t start = 0,
                                                        uint64_t end = std::numeric_limits<uint64_t>::max(),
                                                        uint64_t max_events = 4096,
                                                        chl::StoryId id = kStory)
    {
        return fetchRpc->on(*emptyFrontierHandle)(id,
                                                  start,
                                                  end,
                                                  max_events,
                                                  chl::TailPosition{},
                                                  false,
                                                  chl::EventPredicate{},
                                                  uint64_t{5000});
    }

    std::atomic<uint64_t> now{kStart + kLate};
    chl::AdmissionWindow window;
    chl::IngestionQueue queue;
    chl::StoryChunkExtractionQueue extraction;
    chl::KeeperChunkRetentionStore retained;
    chl::KeeperDataStore store;
    std::unique_ptr<tl::engine> keeperEngine, clientEngine;
    std::optional<tl::remote_procedure> fetchRpc;
    std::optional<tl::endpoint> endpoint;
    std::optional<tl::provider_handle> keeperHandle;
    std::optional<tl::provider_handle> emptyFrontierHandle;
};

class KeeperFinalBelow: public ::testing::TestWithParam<char const*>
{
};

chl::StoryWatermarkReport
watermarkReport(uint64_t w, uint64_t instance, uint64_t highest_receipt, std::vector<uint64_t> pending = {})
{
    chl::StoryWatermarkReport report;
    report.watermark = w;
    report.grapher_instance = instance;
    report.highest_receipt = highest_receipt;
    report.pending_receipts = std::move(pending);
    return report;
}

constexpr uint64_t kLateGrapher = 9;
constexpr uint64_t kLateWatermark = kStart + 3 * kChunk;
constexpr uint64_t kLateEventTime = kStart + 1 * kSecond;

// The grapher's W, moved by other keepers, is already past [kStart, kStart +
// kChunk) when this keeper seals that chunk with one event and ships it under
// receipt 5, which the grapher reports as not written yet.
void shipLateChunk(FetchKeeper& keeper)
{
    keeper.startRecording();
    keeper.retained.applyReport(kStory, watermarkReport(kLateWatermark, kLateGrapher, 4));
    keeper.admit(kLateEventTime, 0);
    keeper.store.collectIngestedEvents();
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();

    chl::StoryChunk* chunk = keeper.extraction.ejectStoryChunk();
    ASSERT_NE(chunk, nullptr);
    ASSERT_EQ(chunk->getEndTime(), kStart + kChunk);
    chunk->setGrapherReceipt(kLateGrapher, 5);
    keeper.retained.markShipped(chunk);
    keeper.retained.applyReport(kStory, watermarkReport(kLateWatermark, kLateGrapher, 5, {5}));
}

// The grapher reports receipt 5 written.
void settleLateChunk(FetchKeeper& keeper)
{
    keeper.retained.applyReport(kStory, watermarkReport(kLateWatermark, kLateGrapher, 5));
}

// A reply whose final_below and known_W are above the late event, with the
// event in unconfirmed_events (unconfirmed 1) or in neither list (0).
void expectLateChunkReply(FetchKeeper& keeper, std::size_t unconfirmed)
{
    chl::HotRangeResponse reply = keeper.fetch();
    EXPECT_FALSE(reply.truncated);
    EXPECT_EQ(reply.known_W, kLateWatermark);
    EXPECT_EQ(reply.final_below, kStart + kChunk);
    EXPECT_TRUE(reply.events.empty());
    ASSERT_EQ(reply.unconfirmed_events.size(), unconfirmed);
    if(unconfirmed != 0)
        EXPECT_EQ(reply.unconfirmed_events.front().time(), kLateEventTime);
}

} // namespace

TEST_P(KeeperFinalBelow, ReplayCanReadOpenEventsWithoutAdvancingFrontier)
{
    for(bool live_tail_read: {false, true})
    {
        FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam(), {}, 1024, {}, live_tail_read);
        keeper.startRecording();
        keeper.admit(kLateEventTime - 1);
        keeper.admit(kLateEventTime, 2);
        keeper.admit(kLateEventTime, 1);
        keeper.admit(kLateEventTime + 1);
        keeper.store.collectIngestedEvents();

        auto endpoint = keeper.fetchRpc->on(*keeper.keeperHandle);
        auto const fetch = [&](chl::TailPosition const& position, bool include_open) -> chl::HotRangeResponse
        {
            return endpoint(kStory,
                            kLateEventTime,
                            kLateEventTime + 1,
                            uint64_t{10},
                            position,
                            include_open,
                            chl::EventPredicate{});
        };
        auto const replay = fetch({}, true);
        EXPECT_TRUE(replay.events.empty());
        ASSERT_EQ(replay.unconfirmed_events.size(), live_tail_read ? 2u : 0u);
        if(live_tail_read)
        {
            EXPECT_EQ(replay.unconfirmed_events,
                      (std::vector<chl::LogEvent>{{kStory, kLateEventTime, 1, 1, "payload"},
                                                  {kStory, kLateEventTime, 1, 2, "payload"}}));
        }
        EXPECT_EQ(replay.hot_floor, std::numeric_limits<uint64_t>::max());
        EXPECT_FALSE(replay.truncated);
        EXPECT_EQ(replay.final_below, kStart);
        EXPECT_EQ(replay.frontier_state, chl::FrontierState::CLAIM);

        for(auto const& position: {chl::TailPosition::FromStart(),
                                   chl::TailPosition::FromTime(kLateEventTime),
                                   chl::TailPosition::After(chl::Event(kStart, 1, 0))})
        {
            auto const tail = fetch(position, false);
            EXPECT_TRUE(tail.events.empty());
            EXPECT_TRUE(tail.unconfirmed_events.empty());
            EXPECT_FALSE(tail.truncated);
            EXPECT_EQ(tail.final_below, replay.final_below);
            EXPECT_EQ(tail.frontier_state, replay.frontier_state);
        }
    }
}

TEST(HotRangeResponseSerialization, DefaultMakesNoClaim)
{
    chl::HotRangeResponse response;
    EXPECT_EQ(response.final_below, 0u);
    EXPECT_EQ(response.frontier_state, chl::FrontierState::NONE);
    EXPECT_EQ(static_cast<uint8_t>(chl::FrontierState::NONE), 0u);
    EXPECT_FALSE(response.truncated);
    EXPECT_TRUE(response.answered);
}

// Serialize HotRangeResponse through cereal binary archives, checking that
// final_below and frontier_state survive the round trip, that final_below sits
// on the wire immediately after truncated and frontier_state, one byte, after
// final_below, and that answered is not serialized.
TEST(HotRangeResponseSerialization, RoundTripPreservesFinalBelowAndFrontierStateInWireOrder)
{
    chl::HotRangeResponse original;
    original.events.emplace_back(kStory, kStart + 1, 2, 10, "confirmed");
    original.unconfirmed_events.emplace_back(kStory, kStart + 2, 3, 11, "unconfirmed");
    original.hot_floor = kStart + 1;
    original.known_W = kStart + 10;
    original.truncated = true;
    original.final_below = 1234567890123456789ull;
    original.frontier_state = chl::FrontierState::RESTART_GATE;
    original.answered = false; // player-only field, never written on the wire

    std::ostringstream out(std::ios::binary);
    {
        cereal::BinaryOutputArchive archive(out);
        archive(original);
    }
    std::string const bytes = out.str();

    chl::HotRangeResponse decoded;
    {
        std::istringstream in(bytes, std::ios::binary);
        cereal::BinaryInputArchive archive(in);
        archive(decoded);
        EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    }

    ASSERT_EQ(decoded.events.size(), 1u);
    EXPECT_EQ(decoded.events.front().time(), kStart + 1);
    EXPECT_EQ(decoded.events.front().getRecord(), "confirmed");
    ASSERT_EQ(decoded.unconfirmed_events.size(), 1u);
    EXPECT_EQ(decoded.unconfirmed_events.front().time(), kStart + 2);
    EXPECT_EQ(decoded.unconfirmed_events.front().getRecord(), "unconfirmed");
    EXPECT_EQ(decoded.hot_floor, kStart + 1);
    EXPECT_EQ(decoded.known_W, kStart + 10);
    EXPECT_TRUE(decoded.truncated);
    EXPECT_EQ(decoded.final_below, 1234567890123456789ull);
    EXPECT_EQ(decoded.frontier_state, chl::FrontierState::RESTART_GATE);
    EXPECT_TRUE(decoded.answered);

    // Deserialize field-by-field in the wire order to assert final_below
    // immediately follows truncated, and frontier_state, one byte, follows
    // final_below with no trailing fields.
    std::vector<chl::LogEvent> events, unconfirmed;
    uint64_t hot_floor = 0, known_w = 0, final_below = 0;
    bool truncated = false;
    uint8_t frontier_state = 0;
    {
        std::istringstream in(bytes, std::ios::binary);
        cereal::BinaryInputArchive archive(in);
        archive(events, unconfirmed, hot_floor, known_w, truncated, final_below, frontier_state);
        EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    }
    EXPECT_EQ(events.size(), 1u);
    EXPECT_EQ(unconfirmed.size(), 1u);
    EXPECT_EQ(hot_floor, kStart + 1);
    EXPECT_EQ(known_w, kStart + 10);
    EXPECT_TRUE(truncated);
    EXPECT_EQ(final_below, 1234567890123456789ull);
    EXPECT_EQ(frontier_state, static_cast<uint8_t>(chl::FrontierState::RESTART_GATE));

    // Every state survives the round trip.
    for(auto state: {chl::FrontierState::NONE,
                     chl::FrontierState::CLAIM,
                     chl::FrontierState::MODE_OFF,
                     chl::FrontierState::RESTART_GATE})
    {
        chl::HotRangeResponse one;
        one.frontier_state = state;
        std::ostringstream state_out(std::ios::binary);
        {
            cereal::BinaryOutputArchive archive(state_out);
            archive(one);
        }
        chl::HotRangeResponse back;
        back.frontier_state = state == chl::FrontierState::CLAIM ? chl::FrontierState::NONE : chl::FrontierState::CLAIM;
        std::istringstream state_in(state_out.str(), std::ios::binary);
        {
            cereal::BinaryInputArchive archive(state_in);
            archive(back);
        }
        EXPECT_EQ(back.frontier_state, state) << chl::frontierStateName(state);
    }
}

TEST_P(KeeperFinalBelow, RoundTripReturnsSealedFrontierAndEvents)
{
    FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    keeper.startRecording();
    keeper.admit(kStart + 1 * kSecond, 0);
    keeper.store.collectIngestedEvents();

    // Chunk [kStart, kStart + kChunk) is still open, so frontier is kStart.
    chl::HotRangeResponse open_reply = keeper.fetch();
    EXPECT_TRUE(open_reply.answered);
    EXPECT_FALSE(open_reply.truncated);
    EXPECT_TRUE(open_reply.unconfirmed_events.empty());
    EXPECT_EQ(open_reply.final_below, kStart);
    EXPECT_EQ(open_reply.frontier_state, chl::FrontierState::CLAIM);

    // Advance past the chunk end + late bound and seal it into retention.
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();

    chl::HotRangeResponse sealed_reply = keeper.fetch();
    EXPECT_TRUE(sealed_reply.answered);
    EXPECT_FALSE(sealed_reply.truncated);
    ASSERT_EQ(sealed_reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(sealed_reply.unconfirmed_events.front().time(), kStart + 1 * kSecond);
    EXPECT_EQ(sealed_reply.final_below, kStart + kChunk);
    EXPECT_EQ(sealed_reply.frontier_state, chl::FrontierState::CLAIM);
}

// Samples sealedFrontier before fetchRange snapshots the retention store.
// The frontier callback reads the pre-seal frontier (kStart) and then seals
// [kStart, kStart + kChunk) into the retention store before returning.
// Because story_range_fetch calls the frontier callback before fetchRange,
// the reply returns final_below == kStart AND contains the newly sealed event
// from fetchRange. If the order were reversed (fetchRange first, frontier
// second), fetchRange would run while the retention store was still empty and
// return zero events, failing this test.
TEST_P(KeeperFinalBelow, SampledBeforeRetentionSnapshot)
{
    std::atomic<bool> seal_on_next_frontier{false};
    FetchKeeper* keeper_ptr = nullptr;
    FetchKeeper keeper(chl::IngestWindowMode::Reject,
                       GetParam(),
                       [&](chl::StoryId id) -> chl::SealedFrontier
                       {
                           chl::SealedFrontier const sampled = keeper_ptr->store.sealedFrontier(id);
                           if(seal_on_next_frontier.exchange(false))
                           {
                               keeper_ptr->now = kStart + kChunk + kLate;
                               keeper_ptr->store.extractDecayedStoryChunks();
                           }
                           return sampled;
                       });
    keeper_ptr = &keeper;

    keeper.startRecording();
    keeper.admit(kStart + 5 * kSecond, 0);
    keeper.store.collectIngestedEvents();
    ASSERT_EQ(keeper.retained.retainedChunkCount(kStory), 0u);
    ASSERT_EQ(keeper.store.sealedFrontier(kStory).value, kStart);

    seal_on_next_frontier.store(true);
    chl::HotRangeResponse reply = keeper.fetch();

    EXPECT_FALSE(reply.truncated);
    EXPECT_EQ(reply.final_below, kStart);
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), kStart + 5 * kSecond);
    EXPECT_EQ(keeper.store.sealedFrontier(kStory).value, kStart + kChunk);
}

// A reply cut short by max_events still carries the sampled final_below with
// CLAIM: it holds a prefix, in EventSequence order, of the events the keeper
// could send, so its claim covers the events below final_below up to the last
// served key. No chunk here is visible in the archive, so every event counts.
TEST_P(KeeperFinalBelow, TruncatedReplyCarriesTheSampledClaim)
{
    FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    keeper.startRecording();
    keeper.admit(kStart + 1 * kSecond, 0);
    keeper.admit(kStart + 2 * kSecond, 1);
    keeper.admit(kStart + 3 * kSecond, 2);
    keeper.store.collectIngestedEvents();
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();
    ASSERT_EQ(keeper.store.sealedFrontier(kStory).value, kStart + kChunk);

    chl::HotRangeResponse truncated = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 2);
    EXPECT_TRUE(truncated.truncated);
    ASSERT_EQ(truncated.unconfirmed_events.size(), 2u);
    EXPECT_EQ(truncated.unconfirmed_events[0].time(), kStart + 1 * kSecond);
    EXPECT_EQ(truncated.unconfirmed_events[1].time(), kStart + 2 * kSecond);
    EXPECT_EQ(truncated.final_below, kStart + kChunk);
    EXPECT_EQ(truncated.frontier_state, chl::FrontierState::CLAIM);

    // A later start serves the rest under the same claim.
    chl::HotRangeResponse rest = keeper.fetch(kStart + 2 * kSecond + 1, std::numeric_limits<uint64_t>::max(), 2);
    EXPECT_FALSE(rest.truncated);
    ASSERT_EQ(rest.unconfirmed_events.size(), 1u);
    EXPECT_EQ(rest.unconfirmed_events[0].time(), kStart + 3 * kSecond);
    EXPECT_EQ(rest.final_below, kStart + kChunk);
    EXPECT_EQ(rest.frontier_state, chl::FrontierState::CLAIM);

    // Nothing served: the claim covers nothing at or above the fetch's start.
    chl::HotRangeResponse zero_cap_nonempty = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 0);
    EXPECT_TRUE(zero_cap_nonempty.truncated);
    EXPECT_TRUE(zero_cap_nonempty.unconfirmed_events.empty());
    EXPECT_EQ(zero_cap_nonempty.final_below, kStart + kChunk);
    EXPECT_EQ(zero_cap_nonempty.frontier_state, chl::FrontierState::CLAIM);

    chl::HotRangeResponse exact = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 3);
    EXPECT_FALSE(exact.truncated);
    EXPECT_EQ(exact.unconfirmed_events.size(), 3u);
    EXPECT_EQ(exact.final_below, kStart + kChunk);
    EXPECT_EQ(exact.frontier_state, chl::FrontierState::CLAIM);

    chl::HotRangeResponse zero_cap_empty = keeper.fetch(kStart + 5 * kChunk, kStart + 6 * kChunk, 0);
    EXPECT_FALSE(zero_cap_empty.truncated);
    EXPECT_TRUE(zero_cap_empty.unconfirmed_events.empty());
    EXPECT_EQ(zero_cap_empty.final_below, kStart + kChunk);
    EXPECT_EQ(zero_cap_empty.frontier_state, chl::FrontierState::CLAIM);
}

TEST_P(KeeperFinalBelow, ModeOffReportsZero)
{
    FetchKeeper keeper(chl::IngestWindowMode::Off, GetParam());
    keeper.startRecording();
    keeper.admit(kStart + 5 * kSecond, 0);
    keeper.store.collectIngestedEvents();
    keeper.now = kStart + kChunk + kDecaySecs * kSecond + kSecond;
    keeper.store.extractDecayedStoryChunks();

    chl::HotRangeResponse reply = keeper.fetch();
    EXPECT_FALSE(reply.truncated);
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), kStart + 5 * kSecond);
    EXPECT_EQ(reply.final_below, 0u);
    EXPECT_EQ(reply.frontier_state, chl::FrontierState::MODE_OFF);

    chl::HotRangeResponse truncated = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 0);
    EXPECT_TRUE(truncated.truncated);
    EXPECT_EQ(truncated.final_below, 0u);
    EXPECT_EQ(truncated.frontier_state, chl::FrontierState::MODE_OFF);
}

TEST_P(KeeperFinalBelow, ClosedRestartGateAndEmptyFrontierReportZero)
{
    FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    keeper.startRecording();
    keeper.admit(kStart + 5 * kSecond, 0);
    keeper.store.collectIngestedEvents();
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();

    keeper.store.setFrontierCeiling(0);
    chl::HotRangeResponse gated = keeper.fetch();
    EXPECT_FALSE(gated.truncated);
    EXPECT_EQ(gated.unconfirmed_events.size(), 1u);
    EXPECT_EQ(gated.final_below, 0u);
    EXPECT_EQ(gated.frontier_state, chl::FrontierState::RESTART_GATE);

    chl::HotRangeResponse gated_truncated = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 0);
    EXPECT_TRUE(gated_truncated.truncated);
    EXPECT_EQ(gated_truncated.final_below, 0u);
    EXPECT_EQ(gated_truncated.frontier_state, chl::FrontierState::RESTART_GATE);

    keeper.store.setFrontierCeiling(kStart + 5 * kSecond);
    chl::HotRangeResponse capped = keeper.fetch();
    EXPECT_FALSE(capped.truncated);
    EXPECT_EQ(capped.final_below, kStart + 5 * kSecond);
    EXPECT_EQ(capped.frontier_state, chl::FrontierState::CLAIM);

    keeper.store.setFrontierCeiling(std::numeric_limits<uint64_t>::max());
    chl::HotRangeResponse open = keeper.fetch();
    EXPECT_FALSE(open.truncated);
    EXPECT_EQ(open.final_below, kStart + kChunk);
    EXPECT_EQ(open.frontier_state, chl::FrontierState::CLAIM);

    chl::HotRangeResponse no_source = keeper.fetchFromEmptyFrontierService();
    EXPECT_FALSE(no_source.truncated);
    EXPECT_EQ(no_source.unconfirmed_events.size(), 1u);
    EXPECT_EQ(no_source.final_below, 0u);
    EXPECT_EQ(no_source.frontier_state, chl::FrontierState::NONE);

    chl::HotRangeResponse no_source_truncated =
            keeper.fetchFromEmptyFrontierService(0, std::numeric_limits<uint64_t>::max(), 0);
    EXPECT_TRUE(no_source_truncated.truncated);
    EXPECT_EQ(no_source_truncated.final_below, 0u);
    EXPECT_EQ(no_source_truncated.frontier_state, chl::FrontierState::NONE);
}

// A sealer thread seals the story's chunks one step at a time, then stops
// and retires the story, while this thread fetches over RPC, cycling through
// caps that cut most replies short. Every reply must hold each held event
// with a timestamp below its final_below (a truncated one only up to its last
// served key), and final_below must never decrease. The sealer ends each
// stage only once a full cycle of fetches sent after the stage began has
// completed, so every cap sees every stage; nothing makes a seal step
// coincide with a fetch. Fetching stops once the sealer is done, and a last
// uncapped fetch after retirement must return every event under a frontier
// above all of them.
TEST_P(KeeperFinalBelow, ConcurrentSealAndRetireNeverClaimsUnreturnedEvent)
{
    FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam(), {}, /*tail_capacity=*/1);
    keeper.startRecording();

    // Admit 120 events across three chunks [100s, 130s) while now stays at
    // 105s (within [floor=100s, now+early=135s]), so none of the chunks seal
    // until the sealer thread advances the clock chunk by chunk.
    std::vector<uint64_t> expected_times;
    constexpr uint32_t kEvents = 120;
    for(uint32_t i = 0; i < kEvents; ++i)
    {
        uint64_t const t = kStart + i * (kSecond / 4);
        keeper.admit(t, i);
        expected_times.push_back(t);
    }

    // The first expected event the reply claims but does not hold. A
    // truncated reply claims up to the larger of the last keys of events and
    // unconfirmed_events; with none served it claims nothing at or above the
    // fetch's start (0 here). No chunk is visible in the archive here.
    auto const unreturned = [&](chl::HotRangeResponse const& reply) -> std::optional<uint64_t>
    {
        std::set<uint64_t> returned;
        std::optional<chl::EventSequence> last_served;
        for(auto const* part: {&reply.events, &reply.unconfirmed_events})
        {
            for(auto const& ev: *part) returned.insert(ev.time());
            if(!part->empty())
            {
                auto const& ev = part->back();
                chl::EventSequence const key{ev.time(), ev.getClientId(), ev.index()};
                if(!last_served || *last_served < key)
                    last_served = key;
            }
        }
        for(uint32_t i = 0; i < kEvents; ++i)
        {
            uint64_t const t = expected_times[i];
            if(t >= reply.final_below)
                break;
            if(reply.truncated && (!last_served || chl::EventSequence{t, 1, i} > *last_served))
                break;
            if(returned.count(t) != 1u)
                return t;
        }
        return std::nullopt;
    };

    constexpr uint64_t kCaps[] = {4096, 0, 1, 7, 45, 90};
    // Before the first seal step, and after each of the four.
    constexpr std::size_t kStages = 5;
    std::atomic<bool> done{false}, fetcher_left{false};
    std::atomic<std::size_t> completed{0};
    std::vector<std::size_t> stage_fetches; // written by the sealer only
    // The fetch in flight when a stage begins may have sampled the stage
    // before, so the stage waits for that one and a full cycle after it.
    auto const finish_stage = [&]
    {
        std::size_t const begun = completed.load();
        std::size_t const target = begun + 1 + std::size(kCaps);
        auto const give_up = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while(completed.load() < target && !fetcher_left.load() && std::chrono::steady_clock::now() < give_up)
            std::this_thread::yield();
        stage_fetches.push_back(completed.load() - begun);
    };
    std::thread sealer(
            [&]
            {
                keeper.store.collectIngestedEvents();
                finish_stage();
                for(uint64_t step = 1; step <= 4; ++step)
                {
                    keeper.now = kStart + step * kChunk + kLate;
                    keeper.store.extractDecayedStoryChunks();
                    finish_stage();
                }
                keeper.store.stopStoryRecording(kStory);
                keeper.now = kStart + 20 * kChunk + kLate + kEarly;
                keeper.store.collectIngestedEvents();
                keeper.store.retireDecayedPipelines();
                done.store(true);
            });

    uint64_t previous_frontier = 0;
    std::size_t fetches = 0, full_claims = 0, truncated_claims = 0, not_claims = 0;
    std::optional<uint64_t> missing_time;
    uint64_t missing_frontier = 0, missing_cap = 0;
    while(!done.load())
    {
        uint64_t const cap = kCaps[fetches % std::size(kCaps)];
        chl::HotRangeResponse reply = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), cap);
        ++fetches;
        if(reply.frontier_state != chl::FrontierState::CLAIM)
            ++not_claims;
        EXPECT_GE(reply.final_below, previous_frontier);
        previous_frontier = std::max(previous_frontier, reply.final_below);
        if(reply.final_below > 0)
            ++(reply.truncated ? truncated_claims : full_claims);
        missing_time = unreturned(reply);
        completed.fetch_add(1);
        if(missing_time)
        {
            missing_frontier = reply.final_below;
            missing_cap = cap;
            break;
        }
    }
    fetcher_left.store(true);
    sealer.join();

    EXPECT_FALSE(missing_time.has_value()) << "missing event at " << missing_time.value_or(0)
                                           << " below final_below=" << missing_frontier << " with cap " << missing_cap;
    ASSERT_EQ(stage_fetches.size(), kStages);
    for(std::size_t stage = 0; stage < kStages; ++stage)
        EXPECT_GE(stage_fetches[stage], 1 + std::size(kCaps)) << "stage " << stage;
    EXPECT_EQ(not_claims, 0u);
    EXPECT_GT(full_claims, 0u);
    EXPECT_GT(truncated_claims, 0u);

    // After retirement, an uncapped fetch returns every event under a claim
    // above all of them.
    chl::HotRangeResponse const last =
            keeper.fetch(0, std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::max());
    EXPECT_FALSE(last.truncated);
    EXPECT_EQ(last.frontier_state, chl::FrontierState::CLAIM);
    EXPECT_GE(last.final_below, previous_frontier);
    EXPECT_GT(last.final_below, expected_times.back());
    EXPECT_EQ(last.events.size() + last.unconfirmed_events.size(), std::size_t{kEvents});
    auto const last_missing = unreturned(last);
    EXPECT_FALSE(last_missing.has_value()) << "missing event at " << last_missing.value_or(0);
}

// A late chunk: the keeper seals and ships it after the grapher's W, moved by
// other keepers, has passed its end. Its event is below known_W and below the
// reply's final_below, but the archive cannot serve it until the grapher has
// written the chunk and the archive visibility delay has passed, so until then
// the reply carries it in unconfirmed_events. Afterwards fetchRange leaves it
// to the archive. The fetch inside the delay uses a keeper with a 60 s delay,
// longer than any stall of the test, and the fetch after it a keeper with no
// delay, so no check depends on timing. ingest_frontier_test.sh treats every
// event below its keeper's W as archived, so only this test checks the rule
// for final_below.
TEST_P(KeeperFinalBelow, LateChunkBelowWatermarkIsServedUntilVisibleInTheArchive)
{
    {
        SCOPED_TRACE("60 s archive visibility delay");
        FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam(), {}, 1024, std::chrono::seconds(60));
        ASSERT_NO_FATAL_FAILURE(shipLateChunk(keeper));
        {
            SCOPED_TRACE("receipt not written");
            expectLateChunkReply(keeper, 1);
        }
        settleLateChunk(keeper);
        {
            SCOPED_TRACE("written, inside the visibility delay");
            expectLateChunkReply(keeper, 1);
        }
    }
    {
        SCOPED_TRACE("no archive visibility delay");
        FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
        ASSERT_NO_FATAL_FAILURE(shipLateChunk(keeper));
        {
            SCOPED_TRACE("receipt not written");
            expectLateChunkReply(keeper, 1);
        }
        settleLateChunk(keeper);
        {
            SCOPED_TRACE("written and visible");
            expectLateChunkReply(keeper, 0);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(Transports, KeeperFinalBelow, ::testing::Values("ofi+sockets", "ofi+tcp"));
