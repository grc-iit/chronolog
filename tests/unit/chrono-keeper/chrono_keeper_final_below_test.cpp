// Unit tests for HotRangeResponse::final_below and KeeperRecordingService's
// story_range_fetch sampling order:
//   - wire serialization round trip with final_below serialized after truncated
//     (and answered left off the wire);
//   - sealedFrontier sampled before the retention snapshot is taken (a test
//     that fails if the order is reversed);
//   - truncated replies report final_below = 0;
//   - ingest mode Off, a closed restart gate (ceiling 0), and an empty frontier
//     callback report final_below = 0;
//   - concurrent sealing and retirement through story_range_fetch never claims
//     final_below above an unreturned event;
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
                std::chrono::milliseconds archive_visibility_delay = std::chrono::milliseconds(0))
        : window(mode, kLate, kEarly, [this] { return now.load(); })
        , retained(extraction, tail_capacity, 0, false, archive_visibility_delay)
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
        return fetchRpc->on(*keeperHandle)(id, start, end, max_events);
    }

    chl::HotRangeResponse fetchFromEmptyFrontierService(uint64_t start = 0,
                                                        uint64_t end = std::numeric_limits<uint64_t>::max(),
                                                        uint64_t max_events = 4096,
                                                        chl::StoryId id = kStory)
    {
        return fetchRpc->on(*emptyFrontierHandle)(id, start, end, max_events);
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

TEST(HotRangeResponseSerialization, DefaultHasZeroFinalBelow)
{
    chl::HotRangeResponse response;
    EXPECT_EQ(response.final_below, 0u);
    EXPECT_FALSE(response.truncated);
    EXPECT_TRUE(response.answered);
}

// Serialize HotRangeResponse through cereal binary archives, checking that
// final_below survives the round trip, sits on the wire immediately after
// truncated, and that answered is not serialized.
TEST(HotRangeResponseSerialization, RoundTripPreservesFinalBelowAfterTruncated)
{
    chl::HotRangeResponse original;
    original.events.emplace_back(kStory, kStart + 1, 2, 10, "confirmed");
    original.unconfirmed_events.emplace_back(kStory, kStart + 2, 3, 11, "unconfirmed");
    original.hot_floor = kStart + 1;
    original.known_W = kStart + 10;
    original.truncated = false;
    original.final_below = 1234567890123456789ull;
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
    EXPECT_FALSE(decoded.truncated);
    EXPECT_EQ(decoded.final_below, 1234567890123456789ull);
    EXPECT_TRUE(decoded.answered);

    // Deserialize field-by-field in the wire order to assert final_below
    // immediately follows truncated with no trailing fields.
    std::vector<chl::LogEvent> events, unconfirmed;
    uint64_t hot_floor = 0, known_w = 0, final_below = 0;
    bool truncated = true;
    {
        std::istringstream in(bytes, std::ios::binary);
        cereal::BinaryInputArchive archive(in);
        archive(events, unconfirmed, hot_floor, known_w, truncated, final_below);
        EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    }
    EXPECT_EQ(events.size(), 1u);
    EXPECT_EQ(unconfirmed.size(), 1u);
    EXPECT_EQ(hot_floor, kStart + 1);
    EXPECT_EQ(known_w, kStart + 10);
    EXPECT_FALSE(truncated);
    EXPECT_EQ(final_below, 1234567890123456789ull);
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

    // Advance past the chunk end + late bound and seal it into retention.
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();

    chl::HotRangeResponse sealed_reply = keeper.fetch();
    EXPECT_TRUE(sealed_reply.answered);
    EXPECT_FALSE(sealed_reply.truncated);
    ASSERT_EQ(sealed_reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(sealed_reply.unconfirmed_events.front().time(), kStart + 1 * kSecond);
    EXPECT_EQ(sealed_reply.final_below, kStart + kChunk);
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
                       [&](chl::StoryId id) -> uint64_t
                       {
                           uint64_t const sampled = keeper_ptr->store.sealedFrontier(id);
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
    ASSERT_EQ(keeper.store.sealedFrontier(kStory), kStart);

    seal_on_next_frontier.store(true);
    chl::HotRangeResponse reply = keeper.fetch();

    EXPECT_FALSE(reply.truncated);
    EXPECT_EQ(reply.final_below, kStart);
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), kStart + 5 * kSecond);
    EXPECT_EQ(keeper.store.sealedFrontier(kStory), kStart + kChunk);
}

TEST_P(KeeperFinalBelow, TruncatedReplyReportsZero)
{
    FetchKeeper keeper(chl::IngestWindowMode::Reject, GetParam());
    keeper.startRecording();
    keeper.admit(kStart + 1 * kSecond, 0);
    keeper.admit(kStart + 2 * kSecond, 1);
    keeper.admit(kStart + 3 * kSecond, 2);
    keeper.store.collectIngestedEvents();
    keeper.now = kStart + kChunk + kLate;
    keeper.store.extractDecayedStoryChunks();
    ASSERT_EQ(keeper.store.sealedFrontier(kStory), kStart + kChunk);

    chl::HotRangeResponse truncated = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 2);
    EXPECT_TRUE(truncated.truncated);
    EXPECT_EQ(truncated.unconfirmed_events.size(), 2u);
    EXPECT_EQ(truncated.final_below, 0u);

    chl::HotRangeResponse zero_cap_nonempty = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 0);
    EXPECT_TRUE(zero_cap_nonempty.truncated);
    EXPECT_TRUE(zero_cap_nonempty.unconfirmed_events.empty());
    EXPECT_EQ(zero_cap_nonempty.final_below, 0u);

    chl::HotRangeResponse exact = keeper.fetch(0, std::numeric_limits<uint64_t>::max(), 3);
    EXPECT_FALSE(exact.truncated);
    EXPECT_EQ(exact.unconfirmed_events.size(), 3u);
    EXPECT_EQ(exact.final_below, kStart + kChunk);

    chl::HotRangeResponse zero_cap_empty = keeper.fetch(kStart + 5 * kChunk, kStart + 6 * kChunk, 0);
    EXPECT_FALSE(zero_cap_empty.truncated);
    EXPECT_TRUE(zero_cap_empty.unconfirmed_events.empty());
    EXPECT_EQ(zero_cap_empty.final_below, kStart + kChunk);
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

    keeper.store.setFrontierCeiling(kStart + 5 * kSecond);
    chl::HotRangeResponse capped = keeper.fetch();
    EXPECT_FALSE(capped.truncated);
    EXPECT_EQ(capped.final_below, kStart + 5 * kSecond);

    keeper.store.setFrontierCeiling(std::numeric_limits<uint64_t>::max());
    chl::HotRangeResponse open = keeper.fetch();
    EXPECT_FALSE(open.truncated);
    EXPECT_EQ(open.final_below, kStart + kChunk);

    chl::HotRangeResponse no_source = keeper.fetchFromEmptyFrontierService();
    EXPECT_FALSE(no_source.truncated);
    EXPECT_EQ(no_source.unconfirmed_events.size(), 1u);
    EXPECT_EQ(no_source.final_below, 0u);
}

// Concurrent sealing and retirement while story_range_fetch runs over RPC:
// every non-truncated reply must include every held event below final_below,
// and final_below must never decrease.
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

    std::atomic<bool> done{false};
    std::thread sealer(
            [&]
            {
                keeper.store.collectIngestedEvents();
                for(uint64_t step = 1; step <= 4; ++step)
                {
                    keeper.now = kStart + step * kChunk + kLate;
                    keeper.store.extractDecayedStoryChunks();
                    std::this_thread::yield();
                }
                keeper.store.stopStoryRecording(kStory);
                keeper.now = kStart + 20 * kChunk + kLate + kEarly;
                keeper.store.collectIngestedEvents();
                keeper.store.retireDecayedPipelines();
                done.store(true);
            });

    uint64_t previous_frontier = 0;
    std::size_t fetches = 0;
    bool truncated = false;
    std::optional<uint64_t> missing_time;
    uint64_t missing_frontier = 0;
    while(!done.load() || previous_frontier <= expected_times.back())
    {
        chl::HotRangeResponse reply = keeper.fetch();
        if(reply.truncated)
        {
            truncated = true;
            break;
        }
        EXPECT_GE(reply.final_below, previous_frontier);
        previous_frontier = reply.final_below;

        std::set<uint64_t> returned;
        for(auto const& ev: reply.unconfirmed_events) returned.insert(ev.time());
        for(uint64_t t: expected_times)
        {
            if(t < reply.final_below && returned.count(t) != 1u)
            {
                missing_time = t;
                missing_frontier = reply.final_below;
                break;
            }
        }
        if(missing_time)
            break;
        ++fetches;
        if(done.load() && previous_frontier > expected_times.back())
            break;
    }

    sealer.join();
    EXPECT_FALSE(truncated);
    EXPECT_FALSE(missing_time.has_value())
            << "missing event at " << missing_time.value_or(0) << " below final_below=" << missing_frontier;
    EXPECT_GT(fetches, 0u);
    EXPECT_GT(previous_frontier, expected_times.back());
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
