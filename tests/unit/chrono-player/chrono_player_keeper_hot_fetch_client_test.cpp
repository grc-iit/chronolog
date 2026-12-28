// Unit tests for KeeperHotFetchClient, the player's client of a keeper's
// story_range_fetch. A replay fans out over every keeper of the story and
// splits at the minimum hot floor, so a keeper that never answers must cost
// at most the fetch deadline and then drop out of the minimum; it must not
// hold the replay. Runs over ofi+sockets and ofi+tcp on 127.0.0.1 against the keeper's
// real recording service and against a keeper that holds every request.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <abt.h>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <EventFields.h>
#include <HotRangeResponse.h>
#include <ServiceId.h>
#include <StoryChunk.h>
#include <StoryChunkExtractionQueue.h>

#include <AdmissionWindow.h>
#include <IngestionQueue.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperRecordingService.h>

#include <HoldingBack.h>
#include <KeeperHotFetchClient.h>
#include <PlaybackQueryResponse.h>
#include <PlaybackService.h>
#include <private/PlaybackSubmitAck.h>
#include <QueryResponseTransferAgent.h>
#include <ReplayCoverage.h>

#include "PlaybackQueryTestSupport.h"

namespace chl = chronolog;
namespace tl = thallium;

namespace chronolog
{
struct KeeperHotFetchClientTestAccess
{
    static rpc::RpcDeadline
    deadline(rpc::RpcDeadline const& replay, rpc::RpcDeadline::Clock::time_point started, std::chrono::milliseconds cap)
    {
        return KeeperHotFetchClient::fanoutDeadline(replay, started, cap);
    }
};
struct PlaybackServiceTestAccess
{
    static QueryResponseAgent* prepareQuery(PlaybackService& service,
                                            ServiceId const& receiver,
                                            uint32_t query,
                                            StoryId story,
                                            chrono_time start,
                                            chrono_time end,
                                            rpc::RpcDeadline const& deadline,
                                            std::shared_ptr<PlaybackQueryResponse>& response,
                                            EventPredicate const& predicate)
    {
        return service.prepareQuery(receiver,
                                    PlaybackQueryId{query},
                                    story,
                                    "chron",
                                    "story",
                                    start,
                                    end,
                                    deadline,
                                    response,
                                    predicate);
    }
    static QueryResponseAgent* prepareTail(PlaybackService& service,
                                           ServiceId const& receiver,
                                           uint32_t query,
                                           StoryId story,
                                           TailPosition const& after,
                                           uint32_t max_events,
                                           rpc::RpcDeadline const& deadline,
                                           std::shared_ptr<PlaybackQueryResponse>& response,
                                           EventPredicate const& predicate)
    {
        return service.prepareTail(receiver,
                                   PlaybackQueryId{query},
                                   story,
                                   "chron",
                                   "story",
                                   after,
                                   max_events,
                                   deadline,
                                   response,
                                   predicate);
    }
};
} // namespace chronolog
TEST(HotFetchPhaseDeadline, DoesNotExtendAnEarlierReplayExpiry)
{
    auto started = chl::rpc::RpcDeadline::Clock::now();
    auto replay = chl::rpc::RpcDeadline::fromStart(started, std::chrono::milliseconds(100));
    auto phase = chl::KeeperHotFetchClientTestAccess::deadline(replay,
                                                               started + std::chrono::milliseconds(50),
                                                               std::chrono::milliseconds(300));
    EXPECT_EQ(replay.expiresAt(), phase.expiresAt());
}

TEST(HotFetchUnanswered, ReportsZeroFinalBelow)
{
    chl::HotRangeResponse const response = chl::KeeperHotFetchClient::unansweredResponse();
    EXPECT_FALSE(response.answered);
    EXPECT_EQ(response.final_below, 0u);
    EXPECT_EQ(response.frontier_state, chl::FrontierState::NONE);
}

namespace
{
constexpr uint16_t kLiveKeeperProvider = 21;
constexpr uint16_t kHungKeeperProvider = 22;
constexpr uint16_t kOtherKeeperProvider = 23;
constexpr chl::StoryId kStory = 5;
constexpr std::chrono::milliseconds kDeadline{300};
constexpr std::chrono::seconds kHang{3};

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "keeper_hot_fetch_client_test_logger");
        done = true;
    }
}

// Initialized once and never finalized, so margo leaves Argobots alone at
// engine finalize.
void ensureArgobots()
{
    static bool done = false;
    if(!done)
    {
        // Apply the same public Margo pre-ABT profile as the production
        // cold initialization path, before ABT can freeze its defaults.
        if(margo_set_environment(nullptr) != 0 || ABT_init(0, nullptr) != ABT_SUCCESS)
            throw std::runtime_error("fixture native initialization failed");
        size_t stackSize = 0;
        int query = ABT_info_query_config(ABT_INFO_QUERY_KIND_DEFAULT_THREAD_STACKSIZE, &stackSize);
        std::fprintf(stderr,
                     "B08 fixture ABT stack=%zu query=%d env=%s cache=%s\n",
                     stackSize,
                     query,
                     std::getenv("ABT_THREAD_STACKSIZE"),
                     std::getenv("ABT_MEM_MAX_NUM_STACKS"));
        if(query != ABT_SUCCESS || stackSize != 2097152)
            throw std::runtime_error("fixture native stack profile differs from Margo");
        done = true;
    }
}

// A keeper that holds every story_range_fetch for kHang (or until released)
// before answering with a floor that would win the minimum if it were used,
// and with a claim the player must not keep for a fetch it gave up on.
class HungKeeper: public tl::provider<HungKeeper>
{
public:
    HungKeeper(tl::engine& engine, uint16_t provider_id)
        : tl::provider<HungKeeper>(engine, provider_id)
    {
        define("story_range_fetch", &HungKeeper::story_range_fetch);
    }

    void story_range_fetch(tl::request const& request,
                           chl::StoryId const&,
                           uint64_t,
                           uint64_t,
                           uint64_t,
                           chl::TailPosition const&,
                           bool,
                           chl::EventPredicate const&,
                           uint64_t)
    {
        active++;
        auto const until = std::chrono::steady_clock::now() + kHang;
        while(!released && std::chrono::steady_clock::now() < until)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        chl::HotRangeResponse response;
        response.hot_floor = 0;
        response.final_below = 500;
        response.frontier_state = chl::FrontierState::CLAIM;
        request.respond(response);
        replies++;
        active--;
    }

    std::atomic<bool> released{false};
    std::atomic<int> active{0}, replies{0};
};

// A second keeper provider that answers every story_range_fetch at once with
// a claim of 300 and one unconfirmed event of its own at 160, so its reply
// differs from the live keeper's (a claim of 200 and an event at 150).
class OtherKeeper: public tl::provider<OtherKeeper>
{
public:
    OtherKeeper(tl::engine& engine, uint16_t provider_id, bool scan_expired = false)
        : tl::provider<OtherKeeper>(engine, provider_id)
        , scanExpired(scan_expired)
    {
        define("story_range_fetch", &OtherKeeper::story_range_fetch);
    }

    void story_range_fetch(tl::request const& request,
                           chl::StoryId const& story,
                           uint64_t,
                           uint64_t,
                           uint64_t,
                           chl::TailPosition const&,
                           bool include_open,
                           chl::EventPredicate const&,
                           uint64_t scan_ms)
    {
        active++;
        scanMs = scan_ms;
        // counted before the reply goes out, so a player that has the reply
        // sees the count
        requests++;
        requested_open = include_open;
        chl::HotRangeResponse response;
        if(scanExpired)
        {
            response.truncated = true;
        }
        else
        {
            response.unconfirmed_events.push_back(chl::LogEvent(story, 160, 2, 0, "other"));
            response.hot_floor = 160;
            response.final_below = 300;
            response.frontier_state = chl::FrontierState::CLAIM;
        }
        request.respond(response);
        active--;
    }

    std::atomic<int> active{0}, requests{0};
    std::atomic<bool> requested_open{false};
    std::atomic<uint64_t> scanMs{0};

private:
    bool const scanExpired;
};

class KeeperHotFetch: public ::testing::TestWithParam<char const*>
{
protected:
    void SetUp() override
    {
        ensureLogger();
        ensureArgobots();
        keeperEngine =
                std::make_unique<tl::engine>(std::string(GetParam()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 2);
        playerEngine =
                std::make_unique<tl::engine>(std::string(GetParam()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);

        playerOwner = std::make_shared<chl::PlaybackRpcOwner>(std::move(playerEngine), playerPolicy);
        runtime = std::make_shared<chl::rpc::RpcRuntime>(runtimeCapacity);
        playerOwner->attach(runtime);
        playerOwner->initializeProcedure();

        // the live keeper retains one chunk of the story, [100, 200)
        auto* chunk = new chl::StoryChunk("chron", "story", kStory, 100, 200);
        chunk->insertEvent(chl::LogEvent(kStory, 150, 1, 0, "event"));
        retentionStore.ingestSealedChunk(kStory, chunk);
        chl::KeeperRecordingService::CreateKeeperRecordingService(
                *keeperEngine,
                kLiveKeeperProvider,
                ingestionQueue,
                retentionStore,
                admissionWindow,
                // a keeper without a WAL; these tests make no
                // durable writes
                [](chl::ChronicleName const&, chl::StoryName const&, chl::LogEvent const&)
                { return chl::CL_ERR_DURABILITY_UNAVAILABLE; },
                {},
                [this](chl::StoryId) { return chl::SealedFrontier{liveFrontier.load(), liveState.load()}; });
        hungKeeper = std::make_unique<HungKeeper>(*keeperEngine, kHungKeeperProvider);
    }

    void TearDown() override
    {
        // let a held request answer while the player engine is still up
        hungKeeper->released = true;
        while(hungKeeper->active > 0) { std::this_thread::sleep_for(std::chrono::milliseconds(10)); }
        liveClient.reset();
        hungClient.reset();
        // Unknown native calls and incoming settlement stay retained. A late
        // keeper response is not a local cancellation completion fence.
        playerOwner->quiesce();
        hungKeeper.reset();
        // deletes the recording service before the stores it reads
        keeperEngine->finalize();
    }

    chl::ServiceId keeperServiceId(uint16_t provider_id)
    {
        std::string const self = keeperEngine->self();
        auto const port = static_cast<uint16_t>(std::stoul(self.substr(self.rfind(':') + 1)));
        return chl::ServiceId(GetParam(), "127.0.0.1", port, provider_id);
    }

    std::unique_ptr<chl::KeeperHotFetchClient> clientOf(uint16_t provider_id)
    {
        return std::unique_ptr<chl::KeeperHotFetchClient>(
                chl::KeeperHotFetchClient::CreateKeeperHotFetchClient(playerOwner,
                                                                      keeperServiceId(provider_id),
                                                                      kDeadline));
    }

    // these tests record no events
    chl::AdmissionWindow admissionWindow{chl::IngestWindowMode::Off, 0, 0};
    chl::IngestionQueue ingestionQueue;
    chl::StoryChunkExtractionQueue extractionQueue;
    chl::KeeperChunkRetentionStore retentionStore{extractionQueue, 0};
    std::atomic<uint64_t> liveFrontier{200};
    std::atomic<chl::FrontierState> liveState{chl::FrontierState::CLAIM};
    std::unique_ptr<tl::engine> keeperEngine;
    std::unique_ptr<tl::engine> playerEngine;
    unsigned runtimeCapacity = 2;
    chl::RpcTimeoutPolicy playerPolicy{};
    std::shared_ptr<chl::PlaybackRpcOwner> playerOwner;
    std::shared_ptr<chl::rpc::RpcRuntime> runtime;
    std::unique_ptr<HungKeeper> hungKeeper;
    std::unique_ptr<chl::KeeperHotFetchClient> liveClient;
    std::unique_ptr<chl::KeeperHotFetchClient> hungClient;
};
} // namespace

TEST_P(KeeperHotFetch, SendsTheCappedAttemptBudget)
{
    OtherKeeper other(*keeperEngine, kOtherKeeperProvider);
    auto client = clientOf(kOtherKeeperProvider);
    auto reservation = runtime->reserve(chl::rpc::RpcDeadline::after(std::chrono::seconds(5)));
    ASSERT_TRUE(reservation);
    auto pending = client->fetchRangeAsync(std::move(reservation), kStory, 0, 1000, 10);
    ASSERT_TRUE(client->waitForRange(pending).answered);
    EXPECT_EQ(other.scanMs.load(), static_cast<uint64_t>(kDeadline.count()));
}

TEST_P(KeeperHotFetch, ZeroBudgetRejectsOnlyFilteredScans)
{
    auto rpc = playerOwner->engine->define("story_range_fetch");
    auto const address = static_cast<std::string>(keeperEngine->self());
    tl::provider_handle keeper(playerOwner->engine->lookup(address), kLiveKeeperProvider);
    chl::EventPredicate predicate;
    predicate.event_ids = {{150, 1, 0}};
    auto fetch = [&](chl::EventPredicate const& filter, uint64_t scan_ms) -> chl::HotRangeResponse
    {
        return rpc.on(keeper).timed(std::chrono::seconds(5),
                                    kStory,
                                    uint64_t{0},
                                    uint64_t{1000},
                                    uint64_t{10},
                                    chl::TailPosition{},
                                    false,
                                    filter,
                                    scan_ms);
    };
    auto const expired = fetch(predicate, 0);
    EXPECT_TRUE(expired.answered);
    EXPECT_TRUE(expired.events.empty());
    EXPECT_TRUE(expired.unconfirmed_events.empty());
    EXPECT_TRUE(expired.truncated);
    EXPECT_EQ(expired.final_below, 0u);
    EXPECT_EQ(expired.frontier_state, chl::FrontierState::NONE);

    for(auto const& reply: {fetch({}, 0), fetch(predicate, 1000)})
    {
        ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
        EXPECT_EQ(reply.unconfirmed_events.front().time(), 150u);
        EXPECT_FALSE(reply.truncated);
        EXPECT_EQ(reply.final_below, 200u);
        EXPECT_EQ(reply.frontier_state, chl::FrontierState::CLAIM);
    }
}

TEST_P(KeeperHotFetch, TruncatedBoundIsTheLastMatch)
{
    chl::EventFields fields;
    fields.kind = "match";
    auto const block = chl::encodeEventFields(fields);
    auto* chunk = new chl::StoryChunk("chron", "story", kStory, 100, 200);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 160, 1, 0, "first match", block)), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 170, 1, 0, "skipped")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 180, 1, 0, "second match", block)), 1);
    retentionStore.ingestSealedChunk(kStory, chunk);
    liveClient = clientOf(kLiveKeeperProvider);
    chl::EventPredicate predicate;
    predicate.kinds = {fields.kind};

    auto const reply = liveClient->fetchRange(kStory, 100, 200, 1, {}, false, predicate);
    ASSERT_TRUE(reply.answered);
    ASSERT_TRUE(reply.truncated);
    ASSERT_EQ(reply.unconfirmed_events.size(), 1u);
    EXPECT_EQ(reply.unconfirmed_events.front().time(), 160u);
    auto const bound = chl::keeperBound(&reply, 100);
    EXPECT_EQ(bound.reason, chl::HoldingBackReason::TRUNCATED);
    EXPECT_EQ(bound.bound, chl::EventOrderPoint::atEvent(160, 1, 0));
    EXPECT_LT(bound.bound, chl::EventOrderPoint::atEvent(180, 1, 0));
}

TEST_P(KeeperHotFetch, SynchronousFetchCanRequestOpenEvents)
{
    OtherKeeper keeper(*keeperEngine, kOtherKeeperProvider);
    auto client = clientOf(kOtherKeeperProvider);
    EXPECT_TRUE(client->fetchRange(kStory, 0, 1000, 100, {}, true).answered);
    EXPECT_TRUE(keeper.requested_open.load());
    EXPECT_TRUE(client->fetchRange(kStory, 0, 1000, 100).answered);
    EXPECT_FALSE(keeper.requested_open.load());
    while(keeper.active > 0) { std::this_thread::sleep_for(std::chrono::milliseconds(1)); }
}

TEST_P(KeeperHotFetch, LiveKeeperReturnsItsRetainedRange)
{
    liveClient = clientOf(kLiveKeeperProvider);
    ASSERT_NE(liveClient, nullptr);

    chl::HotRangeResponse response = liveClient->fetchRange(kStory, 0, 1000, 100);
    EXPECT_TRUE(response.answered);
    // the chunk was never sent to a grapher, so it comes back unconfirmed
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 1u);
    EXPECT_EQ(response.unconfirmed_events.front().time(), 150u);
    EXPECT_EQ(response.hot_floor, 150u);
    EXPECT_EQ(response.final_below, 200u);
    EXPECT_EQ(response.frontier_state, chl::FrontierState::CLAIM);

    // a reply cut short keeps the keeper's claim; the player passes it through
    chl::HotRangeResponse truncated = liveClient->fetchRange(kStory, 0, 1000, 0);
    EXPECT_TRUE(truncated.answered);
    EXPECT_TRUE(truncated.truncated);
    EXPECT_TRUE(truncated.unconfirmed_events.empty());
    EXPECT_EQ(truncated.final_below, 200u);
    EXPECT_EQ(truncated.frontier_state, chl::FrontierState::CLAIM);
}

// The live keeper holds several events at time 150. A fetch that names the
// first one returns from the next, over the real story_range_fetch RPC, and
// a truncated reply still carries the keeper's claim.
TEST_P(KeeperHotFetch, StartIdentityOverTheRealRpcReturnsTheNextEvent)
{
    auto* chunk = new chl::StoryChunk("chron", "story", kStory, 150, 152);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 150, 1, 1, "next-index")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 150, 2, 0, "next-client")), 1);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 151, 1, 0, "next-time")), 1);
    retentionStore.ingestSealedChunk(kStory, chunk);

    liveClient = clientOf(kLiveKeeperProvider);
    ASSERT_NE(liveClient, nullptr);

    chl::TailPosition const after = chl::TailPosition::After(chl::Event(150, 1, 0, "event"));
    chl::HotRangeResponse response = liveClient->fetchRange(kStory, 0, 1000, 100, after);
    EXPECT_TRUE(response.answered);
    EXPECT_FALSE(response.truncated);
    EXPECT_TRUE(response.events.empty());
    ASSERT_EQ(response.unconfirmed_events.size(), 3u);
    EXPECT_EQ(response.unconfirmed_events[0].getRecord(), "next-index");
    EXPECT_EQ(response.unconfirmed_events[0].getClientId(), 1u);
    EXPECT_EQ(response.unconfirmed_events[0].index(), 1u);
    EXPECT_EQ(response.unconfirmed_events[1].getRecord(), "next-client");
    EXPECT_EQ(response.unconfirmed_events[2].getRecord(), "next-time");
    EXPECT_EQ(response.final_below, 200u);
    EXPECT_EQ(response.frontier_state, chl::FrontierState::CLAIM);

    chl::HotRangeResponse truncated = liveClient->fetchRange(kStory, 0, 1000, 1, after);
    EXPECT_TRUE(truncated.answered);
    EXPECT_TRUE(truncated.truncated);
    ASSERT_EQ(truncated.unconfirmed_events.size(), 1u);
    EXPECT_EQ(truncated.unconfirmed_events[0].getRecord(), "next-index");
    EXPECT_EQ(truncated.final_below, 200u);
    EXPECT_EQ(truncated.frontier_state, chl::FrontierState::CLAIM);

    // no identity: the event the identity names is still served
    chl::HotRangeResponse full = liveClient->fetchRange(kStory, 0, 1000, 100);
    ASSERT_EQ(full.unconfirmed_events.size(), 4u);
    EXPECT_EQ(full.unconfirmed_events.front().getClientId(), 1u);
    EXPECT_EQ(full.unconfirmed_events.front().index(), 0u);
    EXPECT_FALSE(full.truncated);
}

// Two replays can race to create the client of one keeper; the player keeps one
// and deletes the other. The RPC they call is registered once per engine, so
// deleting a client must leave every other client able to fetch.
TEST_P(KeeperHotFetch, DeletingOneClientLeavesTheOthersWorking)
{
    liveClient = clientOf(kLiveKeeperProvider);
    ASSERT_NE(liveClient, nullptr);
    {
        auto loser = clientOf(kLiveKeeperProvider);
        ASSERT_NE(loser, nullptr);
    }

    chl::HotRangeResponse response = liveClient->fetchRange(kStory, 0, 1000, 100);
    EXPECT_TRUE(response.answered);
    EXPECT_EQ(response.unconfirmed_events.size(), 1u);
}

TEST_P(KeeperHotFetch, FetchesIssuedTogetherCostOneDeadlineNotTwo)
{
    // the player asks every keeper of a story; issuing the fetches before
    // waiting on any of them keeps one silent keeper from adding its deadline
    // to every other keeper's
    hungClient.reset(chl::KeeperHotFetchClient::CreateKeeperHotFetchClient(playerOwner,
                                                                           keeperServiceId(kHungKeeperProvider),
                                                                           5 * kDeadline));
    ASSERT_NE(hungClient, nullptr);

    auto const started = std::chrono::steady_clock::now();
    auto replay = chl::rpc::RpcDeadline::fromStart(started, 5 * kDeadline);
    auto deadline = chl::KeeperHotFetchClientTestAccess::deadline(replay, started, kDeadline);
    EXPECT_EQ(started + kDeadline, deadline.expiresAt());
    auto one = runtime->reserve(deadline);
    auto two = runtime->reserve(deadline);
    ASSERT_TRUE(one);
    ASSERT_TRUE(two);
    auto issued = std::make_shared<chl::rpc::FanoutIssueBarrier>(2);
    auto first = hungClient->fetchRangeAsync(std::move(one), kStory, 0, 1000, 100, issued);
    auto second = hungClient->fetchRangeAsync(std::move(two), kStory, 0, 1000, 100, issued);
    chl::HotRangeResponse first_response = hungClient->waitForRange(first);
    chl::HotRangeResponse second_response = hungClient->waitForRange(second);
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_FALSE(first_response.answered);
    EXPECT_FALSE(second_response.answered);
    EXPECT_EQ(first_response.final_below, 0u);
    EXPECT_EQ(first_response.frontier_state, chl::FrontierState::NONE);
    EXPECT_EQ(second_response.final_below, 0u);
    EXPECT_EQ(second_response.frontier_state, chl::FrontierState::NONE);
    // cappedAttempt floors remaining time to positive whole milliseconds.
    // Its earliest native timeout is strictly less than 1 ms before expiry.
    auto const earliest = deadline.expiresAt() - started - std::chrono::milliseconds(1);
    std::fprintf(stderr,
                 "B08 fanout elapsed_ns=%lld derived_floor_ns=%lld upper_ns=%lld active=%d replies=%d\n",
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()),
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::nanoseconds>(earliest).count()),
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::nanoseconds>(2 * kDeadline).count()),
                 hungKeeper->active.load(),
                 hungKeeper->replies.load());
    EXPECT_EQ(2, hungKeeper->active.load());
    EXPECT_EQ(0, hungKeeper->replies.load());
    EXPECT_GT(elapsed, earliest);
    EXPECT_LT(elapsed, 2 * kDeadline);
    EXPECT_FALSE(replay.expired());
}

TEST_P(KeeperHotFetch, HungKeeperCostsTheDeadlineAndDropsOutOfTheMin)
{
    hungClient = clientOf(kHungKeeperProvider);
    ASSERT_NE(hungClient, nullptr);

    auto const started = std::chrono::steady_clock::now();
    chl::HotRangeResponse response = hungClient->fetchRange(kStory, 0, 1000, 100);
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_LT(elapsed, kDeadline + std::chrono::seconds(1));
    EXPECT_EQ(response.hot_floor, UINT64_MAX);
    EXPECT_TRUE(response.events.empty());
    // the player has to tell this apart from a keeper that holds nothing: this
    // keeper's watermark is unknown, and what it has already freed with it
    EXPECT_FALSE(response.answered);
    EXPECT_EQ(response.final_below, 0u);
    EXPECT_EQ(response.frontier_state, chl::FrontierState::NONE);
}

// The keeper holds the fetch without answering. The timed forward is
// cancelled and returns, so the fetch gives its slot back while the keeper
// still holds the request, and a late reply changes nothing.
TEST_P(KeeperHotFetch, UnansweredFetchGivesItsSlotBack)
{
    hungClient = clientOf(kHungKeeperProvider);
    ASSERT_NE(hungClient, nullptr);
    auto response = hungClient->fetchRange(kStory, 0, 1000, 100);
    EXPECT_FALSE(response.answered);
    {
        auto deadline = chl::rpc::RpcDeadline::after(std::chrono::seconds(5));
        chl::rpc::RpcReservation first, second;
        while(!(first && second) && !deadline.expired())
        {
            if(!first)
                first = runtime->reserve(deadline);
            if(!second)
                second = runtime->reserve(deadline);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_TRUE(first && second);
        EXPECT_EQ(1, hungKeeper->active.load());
    }
    hungKeeper->released = true;
    auto limit = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(hungKeeper->active.load() && std::chrono::steady_clock::now() < limit)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ASSERT_EQ(0, hungKeeper->active.load());
    auto deadline = chl::rpc::RpcDeadline::after(kDeadline);
    auto first = runtime->reserve(deadline);
    auto second = runtime->reserve(deadline);
    EXPECT_TRUE(first);
    EXPECT_TRUE(second);
}
TEST_P(KeeperHotFetch, QuiescenceRetainsActualEngineProviderAndRejectsNewEntries)
{
    auto provider = std::make_shared<int>(17);
    std::weak_ptr<int> retained = provider;
    playerOwner->provider = provider;
    provider.reset();
    playerOwner->quiesce();
    EXPECT_FALSE(playerOwner->enter());
    EXPECT_EQ(chl::CL_ERR_SHUTDOWN_INCOMPLETE,
              runtime->drain(chl::rpc::RpcDeadline::after(std::chrono::milliseconds(20))));
    EXPECT_FALSE(retained.expired());
    EXPECT_NE(playerOwner->engine, nullptr);
}
class KeeperHotFetchC6: public KeeperHotFetch
{
protected:
    void SetUp() override
    {
        runtimeCapacity = 6;
        KeeperHotFetch::SetUp();
    }
};
// An unanswered fetch whose timed forward has returned holds neither a slot
// nor a hot permit, so the player's queries settle while the keeper still
// holds the request.
TEST_P(KeeperHotFetchC6, UnansweredFetchLetsQueriesSettleBeforeTheLatePeerReply)
{
    hungClient = clientOf(kHungKeeperProvider);
    ASSERT_NE(hungClient, nullptr);
    EXPECT_FALSE(hungClient->fetchRange(kStory, 0, 1000, 100).answered);
    ASSERT_EQ(hungKeeper->active.load(), 1); // Actual dispatch, not capacity refusal.
    EXPECT_TRUE(playerOwner->quiesceQueries(chl::rpc::RpcDeadline::after(std::chrono::seconds(5))));
    EXPECT_TRUE(playerOwner->queriesSettled.load());
    EXPECT_EQ(hungKeeper->active.load(), 1);
    hungKeeper->released = true;
    auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(hungKeeper->active.load() && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ASSERT_EQ(hungKeeper->active.load(), 0);
    EXPECT_NE(playerOwner->engine, nullptr);
}
TEST_P(KeeperHotFetchC6, ActivationAfterClosureAndActualCallbackStartNoQueryOrHotFetch)
{
    struct Data
    {
        chl::StoryChunkIngestionQueue ingestion;
        chl::PlayerDataStore store{ingestion};
        chl::ArchiveReadingRequestQueue requests;
    };
    auto data = std::make_shared<Data>();
    playerOwner->dependencies = data;
    data->store.addStoryKeepers(kStory, {keeperServiceId(kHungKeeperProvider)});
    ASSERT_TRUE(playerOwner->quiesceQueries(chl::rpc::RpcDeadline::after(std::chrono::milliseconds(100))));
    auto* service = chl::PlaybackService::CreatePlaybackService(playerOwner, 91, data->store, data->requests);
    ASSERT_NE(service, nullptr);
    auto calls = std::make_shared<std::atomic<unsigned>>(0);
    auto receiver = keeperServiceId(kLiveKeeperProvider);
    // Native test relay invokes the actual production callback with its real
    // request. Its reply acknowledges only this test observation, not a query.
    auto relay = playerOwner->engine->define("test_closed_query_callback",
                                             [service, data, calls, receiver](tl::request const& request)
                                             {
                                                 service->story_playback_request(request,
                                                                                 receiver,
                                                                                 chl::PlaybackQueryId{1},
                                                                                 kStory,
                                                                                 "chron",
                                                                                 "story",
                                                                                 0,
                                                                                 1000,
                                                                                 chl::EventPredicate{});
                                                 ++*calls;
                                             });
    auto endpoint = playerOwner->engine->lookup(static_cast<std::string>(playerOwner->engine->self()));
    auto deadline = chl::rpc::RpcDeadline::after(std::chrono::seconds(1));
    auto attempt = deadline.cappedAttempt(std::chrono::seconds(1));
    ASSERT_TRUE(attempt);
    // The callback answers the closed query itself: 0, which is no query id.
    int observed = relay.on(endpoint).timed(*attempt);
    EXPECT_EQ(observed, 0);
    auto until = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while(!calls->load() && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(calls->load(), 1u);
    EXPECT_FALSE(playerOwner->enter());
    EXPECT_EQ(hungKeeper->active.load(), 0);
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->hotPermits.used(), 0u);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::milliseconds(100))));
}
// PlaybackService::prepareQuery keeps the replay's coverage with the query:
// complete_through and the keepers holding it back, each named by its
// recording service identity ("ServiceId{protocol:ip:port:provider}") and
// listed in roster order. The archive read is not run; what complete means is
// unchanged.
class PlaybackCoverage: public KeeperHotFetch
{
protected:
    struct Data
    {
        chl::StoryChunkIngestionQueue ingestion;
        chl::PlayerDataStore store{ingestion};
        chl::ArchiveReadingRequestQueue requests;
    };

    void SetUp() override
    {
        KeeperHotFetch::SetUp();
        data = std::make_shared<Data>();
        playerOwner->dependencies = data;
        service = chl::PlaybackService::CreatePlaybackService(playerOwner, 91, data->store, data->requests);
    }

    void TearDown() override
    {
        if(silentKeeper)
        {
            silentKeeper->released = true;
            while(silentKeeper->active > 0) { std::this_thread::sleep_for(std::chrono::milliseconds(10)); }
        }
        if(otherKeeper)
        {
            while(otherKeeper->active > 0) { std::this_thread::sleep_for(std::chrono::milliseconds(10)); }
            // a provider goes before the engine it is registered with
            otherKeeper.reset();
        }
        KeeperHotFetch::TearDown();
        silentKeeper.reset();
        if(silentEngine)
        {
            silentEngine->finalize();
        }
    }

    // A keeper process of its own that holds every fetch, so it never answers
    // within the replay's deadline.
    chl::ServiceId startSilentKeeper()
    {
        silentEngine =
                std::make_unique<tl::engine>(std::string(GetParam()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 2);
        silentKeeper = std::make_unique<HungKeeper>(*silentEngine, kHungKeeperProvider);
        return chl::ServiceId(GetParam(), "127.0.0.1", portOf(*silentEngine), kHungKeeperProvider);
    }

    static uint16_t portOf(tl::engine& engine)
    {
        std::string const self = engine.self();
        return static_cast<uint16_t>(std::stoul(self.substr(self.rfind(':') + 1)));
    }

    std::shared_ptr<chl::PlaybackQueryResponse>
    prepare(uint32_t query, uint64_t start, uint64_t end, chl::EventPredicate const& predicate = {})
    {
        std::shared_ptr<chl::PlaybackQueryResponse> response;
        auto* agent = chl::PlaybackServiceTestAccess::prepareQuery(*service,
                                                                   keeperServiceId(kLiveKeeperProvider),
                                                                   query,
                                                                   kStory,
                                                                   start,
                                                                   end,
                                                                   chl::rpc::RpcDeadline::after(kDeadline),
                                                                   response,
                                                                   predicate);
        EXPECT_NE(agent, nullptr);
        lastAgent = agent;
        archiveEnd = 0;
        archiveRequests = 0;
        while(auto* request = data->requests.popReadingRequest())
        {
            archiveEnd = request->endTime;
            archiveKinds = request->predicate.kinds;
            ++archiveRequests;
            delete request;
        }
        return response;
    }

    void addKeeperEvents(std::vector<chl::LogEvent> const& events, uint64_t start, uint64_t end)
    {
        auto* chunk = new chl::StoryChunk("chron", "story", kStory, start, end);
        for(auto const& log_event: events) ASSERT_EQ(chunk->insertEvent(log_event), 1);
        retentionStore.ingestSealedChunk(kStory, chunk);
    }

    std::vector<chl::LogEvent> addKeeperEventsWithFields()
    {
        std::vector<chl::LogEvent> events{{kStory, 160, 4, 1, "event", chl::encodeEventFields({"first", "", {}, {}})},
                                          {kStory, 165, 4, 2, "event"},
                                          {kStory, 166, 5, 0, "event", chl::encodeEventFields({"last", "", {}, {}})}};
        data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});
        retentionStore.applyReport(kStory, chl::StoryWatermarkReport{155, 0, 0, {}});
        addKeeperEvents(events, 155, 170);
        return events;
    }

    static void expectKeeperEvents(std::vector<chl::Event> const& actual, std::vector<chl::LogEvent> const& expected)
    {
        ASSERT_EQ(actual.size(), expected.size());
        for(size_t i = 0; i < expected.size(); ++i)
        {
            auto const& event = expected[i];
            EXPECT_EQ(actual[i].sequence(), (chl::EventSequence{event.time(), event.getClientId(), event.index()}));
            EXPECT_EQ(actual[i].fields_block(), event.fieldsBlock) << "event at " << event.time();
        }
    }

    std::shared_ptr<Data> data;
    chl::PlaybackService* service = nullptr;
    // end of the archive read the last prepare() queued; 0 for none
    uint64_t archiveEnd = 0;
    std::size_t archiveRequests = 0;
    std::vector<std::string> archiveKinds;
    chl::QueryResponseAgent* lastAgent = nullptr;
    std::unique_ptr<tl::engine> silentEngine;
    std::unique_ptr<HungKeeper> silentKeeper;
    std::unique_ptr<OtherKeeper> otherKeeper;
};

TEST_P(PlaybackCoverage, ReplayPreservesEachKeeperEventFieldsBlock)
{
    auto const expected = addKeeperEventsWithFields();
    auto const reply = prepare(1, 155, 170);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    expectKeeperEvents(reply->events, expected);
}

TEST_P(PlaybackCoverage, FilteredReplayKeepsCoverageAndTheArchiveRange)
{
    auto const keeper_events = addKeeperEventsWithFields();
    auto const all = prepare(1, 100, 180);
    ASSERT_NE(all, nullptr);
    ASSERT_EQ(archiveRequests, 1u);
    auto const archive_end = archiveEnd;
    chl::EventPredicate filter;
    filter.kinds = {"last"};
    auto const matches = prepare(2, 100, 180, filter);
    ASSERT_NE(matches, nullptr);
    EXPECT_EQ(archiveRequests, 1u);
    EXPECT_EQ(archiveEnd, archive_end);
    EXPECT_EQ(archiveKinds, filter.kinds);
    EXPECT_EQ(matches->status, all->status);
    EXPECT_EQ(matches->complete, all->complete);
    EXPECT_EQ(matches->complete_through, all->complete_through);
    ASSERT_EQ(matches->holding_back.size(), all->holding_back.size());
    for(std::size_t i = 0; i < all->holding_back.size(); ++i)
    {
        EXPECT_EQ(matches->holding_back[i].keeper, all->holding_back[i].keeper);
        EXPECT_EQ(matches->holding_back[i].reason, all->holding_back[i].reason);
    }
    expectKeeperEvents(matches->events, {keeper_events.back()});
}

TEST_P(PlaybackCoverage, KeeperThatAnsweredHoldsCompleteThroughAtItsClaim)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 200u); // the live keeper's final_below
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(keeperServiceId(kLiveKeeperProvider)));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    ASSERT_EQ(response->events.size(), 1u);
    EXPECT_EQ(response->events[0].time(), 150u);

    // clamped to the range's end
    response = prepare(2, 1, 180);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->complete_through, 180u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
}

// A replay sends no start identity, so it still returns the event a fetch
// that names that event would skip. The keeper call is the real RPC.
TEST_P(PlaybackCoverage, ReplayReturnsTheEventAStartIdentitySkips)
{
    auto* chunk = new chl::StoryChunk("chron", "story", kStory, 150, 152);
    ASSERT_EQ(chunk->insertEvent(chl::LogEvent(kStory, 150, 2, 0, "later-client")), 1);
    retentionStore.ingestSealedChunk(kStory, chunk);
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->events.size(), 2u);
    EXPECT_EQ(response->events[0].time(), 150u);
    EXPECT_EQ(response->events[0].client_id(), 1u);
    EXPECT_EQ(response->events[0].index(), 0u);
    EXPECT_EQ(response->events[1].time(), 150u);
    EXPECT_EQ(response->events[1].client_id(), 2u);
    EXPECT_EQ(response->events[1].index(), 0u);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 200u);

    liveClient = clientOf(kLiveKeeperProvider);
    ASSERT_NE(liveClient, nullptr);
    chl::HotRangeResponse skipped =
            liveClient->fetchRange(kStory, 0, 1000, 100, chl::TailPosition::After(chl::Event(150, 1, 0, "event")));
    EXPECT_TRUE(skipped.answered);
    ASSERT_EQ(skipped.unconfirmed_events.size(), 1u);
    EXPECT_EQ(skipped.unconfirmed_events[0].getClientId(), 2u);
    EXPECT_EQ(skipped.unconfirmed_events[0].getRecord(), "later-client");
}

// The live keeper has heard no watermark for the story (known_W 0), so the
// archive is read over the whole range instead of stopping at B, its hot
// floor (150, its first retained event), and the reply stays complete; once
// it reports a watermark, the read stops at B again.
TEST_P(PlaybackCoverage, KeeperWithoutAWatermarkReadsTheArchiveOverTheWholeRange)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 200u);
    EXPECT_EQ(archiveEnd, 1000u);

    retentionStore.applyReport(kStory, chl::StoryWatermarkReport{170, 0, 0, {}});
    response = prepare(2, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->complete_through, 200u);
    EXPECT_EQ(archiveEnd, 170u);
    // the chunk was never confirmed written, so the keeper still serves it
    ASSERT_EQ(response->events.size(), 1u);
    EXPECT_EQ(response->events[0].time(), 150u);
}

// ReplayStory [100, 100) has nothing to read. The keeper has heard no
// watermark, but an archive request for an empty range would be refused and
// answered short, so none is queued: the reply is ready at once and complete,
// and the client gets CL_SUCCESS with no events.
TEST_P(PlaybackCoverage, EmptyRangeWithAKeeperWithoutAWatermarkQueuesNoArchiveRead)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 100, 100);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    ASSERT_NE(lastAgent, nullptr);
    auto ready = lastAgent->takeReady(chl::PlaybackQueryId{1});
    ASSERT_NE(ready, nullptr); // nothing left to wait for
    EXPECT_TRUE(ready->complete);
    EXPECT_TRUE(ready->events.empty());
    EXPECT_EQ(ready->complete_through, 100u);
    ASSERT_EQ(ready->holding_back.size(), 1u);
    EXPECT_EQ(ready->holding_back[0].keeper, chl::to_string(keeperServiceId(kLiveKeeperProvider)));
    EXPECT_EQ(ready->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
}

TEST_P(PlaybackCoverage, KeeperThatDidNotAnswerIsNamedByItsAddress)
{
    chl::ServiceId const silent = startSilentKeeper();
    data->store.addStoryKeepers(kStory, {silent, keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(silentKeeper->active.load(), 1); // the fetch reached it
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 0u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(silent));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);
    // the live keeper's event is in the reply all the same
    ASSERT_EQ(response->events.size(), 1u);
    EXPECT_EQ(response->events[0].time(), 150u);
}

TEST_P(PlaybackCoverage, CurrentRosterAnswersBeforeAnOmittedKeeperTimesOut)
{
    auto silent = startSilentKeeper();
    auto live = keeperServiceId(kLiveKeeperProvider);
    auto added = keeperServiceId(kOtherKeeperProvider);
    otherKeeper = std::make_unique<OtherKeeper>(*keeperEngine, kOtherKeeperProvider);
    data->store.addStoryKeepers(kStory, {silent, live});
    data->store.addStoryKeepers(kStory, {live, added});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 0u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back.front().keeper, chl::to_string(silent));
    ASSERT_EQ(response->events.size(), 2u);
    EXPECT_EQ(response->events[1].time(), 160u);
}

// Two keeper providers at one address, provider ids 21 and 23 on one engine:
// each roster slot gets its own provider's reply and bound, whichever slot
// the player reaches first.
TEST_P(PlaybackCoverage, KeepersAtOneAddressEachAnswerForThemselves)
{
    otherKeeper = std::make_unique<OtherKeeper>(*keeperEngine, kOtherKeeperProvider);
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider), keeperServiceId(kOtherKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(otherKeeper->requests.load(), 1);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 200u); // the live keeper's claim; the other's is 300
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(keeperServiceId(kLiveKeeperProvider)));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    ASSERT_EQ(response->events.size(), 2u);
    EXPECT_EQ(response->events[0].time(), 150u);
    EXPECT_EQ(response->events[1].time(), 160u);
}

TEST_P(PlaybackCoverage, KeepersAtOneAddressEachAnswerForThemselvesInTheOtherOrder)
{
    otherKeeper = std::make_unique<OtherKeeper>(*keeperEngine, kOtherKeeperProvider);
    data->store.addStoryKeepers(kStory, {keeperServiceId(kOtherKeeperProvider), keeperServiceId(kLiveKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(otherKeeper->requests.load(), 1);
    EXPECT_EQ(response->complete_through, 200u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(keeperServiceId(kLiveKeeperProvider)));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    ASSERT_EQ(response->events.size(), 2u);
    EXPECT_EQ(response->events[0].time(), 150u);
    EXPECT_EQ(response->events[1].time(), 160u);
}

// Two keeper providers at one address that tie at the story bound produce two
// distinct holding_back entries distinguished by their provider ids.
TEST_P(PlaybackCoverage, TwoProvidersAtOneAddressHaveDistinctKeeperEntries)
{
    liveFrontier = 300;
    otherKeeper = std::make_unique<OtherKeeper>(*keeperEngine, kOtherKeeperProvider);
    chl::ServiceId const first = keeperServiceId(kLiveKeeperProvider);
    chl::ServiceId const second = keeperServiceId(kOtherKeeperProvider);
    data->store.addStoryKeepers(kStory, {first, second});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(otherKeeper->requests.load(), 1);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 300u);
    ASSERT_EQ(response->holding_back.size(), 2u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(first));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    EXPECT_EQ(response->holding_back[1].keeper, chl::to_string(second));
    EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::CLAIM);
    EXPECT_NE(response->holding_back[0].keeper, response->holding_back[1].keeper);
}

// A provider at the live keeper's address that holds every fetch does not
// answer, and the live keeper's reply must not stand in for it.
TEST_P(PlaybackCoverage, KeeperAtOneAddressThatDoesNotAnswerIsNotCoveredByAnother)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider), keeperServiceId(kHungKeeperProvider)});

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(hungKeeper->active.load(), 1); // the fetch reached it
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 0u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(keeperServiceId(kHungKeeperProvider)));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);
    ASSERT_EQ(response->events.size(), 1u);
    EXPECT_EQ(response->events[0].time(), 150u);
}

// With no hot permit to be had before the deadline, the wave loop stops
// before fetching any keeper: each is listed as not answering.
TEST_P(PlaybackCoverage, KeepersTheFanOutNeverReachedAreListedAsNoAnswer)
{
    chl::ServiceId const unreached(GetParam(), "127.0.0.1", 1, kLiveKeeperProvider);
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider), unreached});
    auto first = playerOwner->hotPermits.acquire();
    auto second = playerOwner->hotPermits.acquire();
    ASSERT_TRUE(first && second);

    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 0u);
    ASSERT_EQ(response->holding_back.size(), 2u);
    EXPECT_EQ(response->holding_back[0].keeper, chl::to_string(keeperServiceId(kLiveKeeperProvider)));
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);
    EXPECT_EQ(response->holding_back[1].keeper, chl::to_string(unreached));
    EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::NO_ANSWER);
    EXPECT_TRUE(response->events.empty());
}

TEST_P(PlaybackCoverage, StoryWithNoRosterClaimsNothing)
{
    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete); // as before: no keeper failed to answer
    EXPECT_EQ(response->complete_through, 0u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, "");
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::NO_ROSTER);
}

// PlaybackService::prepareTail runs a tail call against the real keeper
// recording service: the hot fetch from the position, the story bound, and
// either the cut at once or a bounded archive request whose reply the test
// gives in place of the reading agent (QueryResponseAgent then makes the cut).
// What the test's stand-in for the reading agent returns for a tail's
// archive request.
struct Archived
{
    std::vector<chl::LogEvent> events;
    int status = chl::CL_SUCCESS;
    // the reading agent's stop point; 0 means the request's end
    uint64_t stop_point = 0;
};

class PlaybackTail: public PlaybackCoverage
{
protected:
    // One tail call. A queued archive request is answered with archived (the
    // events go in one chunk spanning the request's range), as the reading
    // agent would, and the reply is taken once ready.
    std::shared_ptr<chl::PlaybackQueryResponse> tail(uint32_t query,
                                                     chl::TailPosition const& after,
                                                     uint32_t max_events,
                                                     Archived const& archived = Archived(),
                                                     chl::EventPredicate const& predicate = {})
    {
        std::shared_ptr<chl::PlaybackQueryResponse> pending;
        auto* agent = chl::PlaybackServiceTestAccess::prepareTail(*service,
                                                                  keeperServiceId(kLiveKeeperProvider),
                                                                  query,
                                                                  kStory,
                                                                  after,
                                                                  max_events,
                                                                  chl::rpc::RpcDeadline::after(kDeadline),
                                                                  pending,
                                                                  predicate);
        EXPECT_NE(agent, nullptr);
        if(!agent)
            return {};
        archiveRequests = 0;
        archiveStart = archiveEnd = 0;
        archiveBounded = false;
        archiveMax = 0;
        while(auto* request = data->requests.popReadingRequest())
        {
            ++archiveRequests;
            archiveStart = request->startTime;
            archiveEnd = request->endTime;
            archiveBounded = request->bound.has_value();
            archiveMax = archiveBounded ? request->bound->max_events : 0;
            archiveKinds = request->predicate.kinds;
            std::list<chl::StoryChunk*> chunks;
            if(!archived.events.empty())
            {
                auto* chunk = new chl::StoryChunk("chron", "story", kStory, request->startTime, request->endTime);
                for(auto const& log_event: archived.events) chunk->insertEvent(log_event);
                chunks.push_back(chunk);
            }
            agent->addArchivedEventsToQueryResponse(request->queryId,
                                                    request->responseIdentity,
                                                    chunks,
                                                    archived.status,
                                                    archived.stop_point ? archived.stop_point : request->endTime);
            for(auto* chunk: chunks) delete chunk;
            delete request;
        }
        return agent->takeReady(chl::PlaybackQueryId{query});
    }

    static std::vector<std::string> identities(std::vector<chl::Event> const& events)
    {
        std::vector<std::string> out;
        for(auto const& event: events)
            out.push_back(std::to_string(event.time()) + ":" + std::to_string(event.client_id()) + ":" +
                          std::to_string(event.index()));
        return out;
    }

    uint64_t archiveStart = 0;
    bool archiveBounded = false;
    std::size_t archiveMax = 0;
};

TEST_P(PlaybackTail, TailPreservesEachKeeperEventFieldsBlock)
{
    auto const expected = addKeeperEventsWithFields();
    auto const reply = tail(1, chl::TailPosition::FromTime(155), 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    expectKeeperEvents(reply->events, expected);
}

TEST_P(PlaybackTail, AnsweredScanExpiryStallsReplayCoverageAndTail)
{
    auto const expired_keeper = keeperServiceId(kOtherKeeperProvider);
    otherKeeper = std::make_unique<OtherKeeper>(*keeperEngine, kOtherKeeperProvider, true);
    data->store.addStoryKeepers(kStory, {expired_keeper, keeperServiceId(kLiveKeeperProvider)});
    chl::EventPredicate predicate;
    predicate.event_ids = {{150, 1, 0}, {160, 2, 0}};
    auto expired_client = clientOf(kOtherKeeperProvider);
    auto const expired = expired_client->fetchRange(kStory, 100, 1000, 10, {}, false, predicate);
    ASSERT_TRUE(expired.answered);
    ASSERT_TRUE(expired.truncated);
    ASSERT_EQ(expired.frontier_state, chl::FrontierState::NONE);

    auto const replay = prepare(1, 100, 1000, predicate);
    ASSERT_NE(replay, nullptr);
    EXPECT_FALSE(replay->complete);
    EXPECT_EQ(replay->complete_through, 0u);
    ASSERT_EQ(replay->holding_back.size(), 1u);
    EXPECT_EQ(replay->holding_back[0].keeper, chl::to_string(expired_keeper));
    EXPECT_EQ(replay->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);

    auto const after = chl::TailPosition::After(chl::Event(100, 7, 2));
    auto const reply = tail(2, after, 10, {}, predicate);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(reply->status, chl::CL_SUCCESS);
    EXPECT_EQ(reply->next, after);
    EXPECT_EQ(reply->frontier, 0u);
    EXPECT_TRUE(reply->events.empty());
    ASSERT_EQ(reply->holding_back.size(), 1u);
    EXPECT_EQ(reply->holding_back[0].keeper, chl::to_string(expired_keeper));
    EXPECT_EQ(reply->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);
    EXPECT_EQ(otherKeeper->requests.load(), 3);
}

TEST_P(PlaybackTail, FilteredTailFetchesMatchesWithTheTailCap)
{
    auto const keeper_events = addKeeperEventsWithFields();
    chl::EventPredicate filter;
    filter.kinds = {"last"};
    auto const reply = tail(1, chl::TailPosition::FromStart(), 1, {}, filter);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(reply->frontier, 200u);
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(155));
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(archiveRequests, 1u);
    EXPECT_EQ(archiveKinds, filter.kinds);
    auto const next = tail(2, reply->next, 1, {}, filter);
    ASSERT_NE(next, nullptr);
    EXPECT_EQ(next->next, chl::TailPosition::FromTime(200));
    expectKeeperEvents(next->events, {keeper_events.back()});
}

// The keeper has a watermark of 170 and an unconfirmed event at 150; the
// archive holds 120. The archive read is bounded, covers [1, 170) (B), and the
// reply holds both events up to the archive's stop point; the next call from
// there finds nothing new and moves next to the keeper's claim.
TEST_P(PlaybackTail, TailOverAKeeperAndTheArchive)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});
    retentionStore.applyReport(kStory, chl::StoryWatermarkReport{170, 0, 0, {}});

    Archived archived;
    archived.events.push_back(chl::LogEvent(kStory, 120, 3, 0, "archived"));
    auto reply = tail(1, chl::TailPosition::FromStart(), 10, archived);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 1u);
    EXPECT_TRUE(archiveBounded);
    EXPECT_EQ(archiveMax, 10u);
    EXPECT_EQ(archiveStart, 1u);
    EXPECT_EQ(archiveEnd, 170u);
    EXPECT_EQ(identities(reply->events), (std::vector<std::string>{"120:3:0", "150:1:0"}));
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(170));
    EXPECT_FALSE(reply->next.has_id);
    EXPECT_EQ(reply->frontier, 200u);
    EXPECT_EQ(reply->status, chl::CL_SUCCESS);
    EXPECT_TRUE(reply->complete);
    ASSERT_EQ(reply->holding_back.size(), 1u);
    EXPECT_EQ(reply->holding_back[0].reason, chl::HoldingBackReason::CLAIM);

    // B is at the position now: no archive read, the reply is ready at once
    reply = tail(2, reply->next, 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(200));
    EXPECT_EQ(reply->frontier, 200u);
    EXPECT_EQ(reply->status, chl::CL_SUCCESS);
}

// Every keeper answered and the keeper reports known_W 0 with its claim at
// 200, so the bounded read goes to the story bound's end, not B (its hot
// floor, 150).
TEST_P(PlaybackTail, KeeperWithoutAWatermarkReadsTheArchiveToTheStoryBound)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto reply = tail(1, chl::TailPosition::FromTime(100), 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 1u);
    EXPECT_EQ(archiveStart, 100u);
    EXPECT_EQ(archiveEnd, 200u);
    EXPECT_EQ(identities(reply->events), (std::vector<std::string>{"150:1:0"}));
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(200));
}

// Three events at 150 on the keeper and three in the archive, max_events 2:
// the keeper serves two and is truncated, and the player's cut keeps the
// first two archived events, so next names the second; the calls from each
// next deliver the rest once, in order.
TEST_P(PlaybackTail, CutAtMaxEventsResumesAtTheLastDeliveredEvent)
{
    addKeeperEvents({chl::LogEvent(kStory, 150, 2, 0, "b"), chl::LogEvent(kStory, 150, 3, 0, "c")}, 150, 152);
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});
    retentionStore.applyReport(kStory, chl::StoryWatermarkReport{100, 0, 0, {}});

    Archived archived;
    archived.events = {chl::LogEvent(kStory, 50, 4, 0, "x"),
                       chl::LogEvent(kStory, 60, 4, 1, "y"),
                       chl::LogEvent(kStory, 70, 4, 2, "z")};
    auto reply = tail(1, chl::TailPosition::FromStart(), 2, archived);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveEnd, 100u);
    EXPECT_EQ(identities(reply->events), (std::vector<std::string>{"50:4:0", "60:4:1"}));
    EXPECT_EQ(reply->next, chl::TailPosition::After(chl::Event(60, 4, 1)));
    EXPECT_TRUE(reply->next.has_id);

    std::vector<std::string> delivered = identities(reply->events);
    auto position = reply->next;
    for(uint32_t query = 2; query < 8 && position != chl::TailPosition::FromTime(200); ++query)
    {
        Archived again = archived; // a file is read whole; the cut drops what was delivered
        reply = tail(query, position, 2, again);
        ASSERT_NE(reply, nullptr);
        for(auto const& id: identities(reply->events)) delivered.push_back(id);
        EXPECT_NE(reply->next, position) << "the tail stopped moving";
        position = reply->next;
    }
    EXPECT_EQ(delivered, (std::vector<std::string>{"50:4:0", "60:4:1", "70:4:2", "150:1:0", "150:2:0", "150:3:0"}));
    EXPECT_EQ(position, chl::TailPosition::FromTime(200));
}

// A keeper that does not answer stalls the tail: no events, next is the
// position, the keeper is named, and no archive read is queued.
TEST_P(PlaybackTail, StalledTailReturnsNoEventsAndKeepsItsPosition)
{
    chl::ServiceId const silent = startSilentKeeper();
    data->store.addStoryKeepers(kStory, {silent, keeperServiceId(kLiveKeeperProvider)});

    auto after = chl::TailPosition::After(chl::Event(100, 7, 2));
    auto reply = tail(1, after, 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(reply->next, after);
    EXPECT_TRUE(reply->next.has_id);
    EXPECT_EQ(reply->frontier, 0u);
    EXPECT_EQ(reply->status, chl::CL_SUCCESS); // a stall is not an error
    EXPECT_TRUE(reply->complete);
    ASSERT_EQ(reply->holding_back.size(), 1u);
    EXPECT_EQ(reply->holding_back[0].keeper, chl::to_string(silent));
    EXPECT_EQ(reply->holding_back[0].reason, chl::HoldingBackReason::NO_ANSWER);
}

// An unreadable archive holds the tail at its position and is named.
TEST_P(PlaybackTail, ArchiveFailureHoldsTheTailAtItsPosition)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});
    retentionStore.applyReport(kStory, chl::StoryWatermarkReport{170, 0, 0, {}});

    Archived failed;
    failed.status = chl::CL_ERR_UNKNOWN;
    auto reply = tail(1, chl::TailPosition::FromTime(100), 10, failed);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 1u);
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(100));
    ASSERT_EQ(reply->holding_back.size(), 2u);
    EXPECT_EQ(reply->holding_back[1].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
}

// A keeper in ingest_window_mode off: status CL_ERR_FRONTIER_UNAVAILABLE, no
// events, next is the position, frontier 0, and the keeper is named with
// reason mode_off. No archive read is queued.
TEST_P(PlaybackTail, KeeperInModeOffMakesTheFrontierUnavailable)
{
    liveFrontier = 0;
    liveState = chl::FrontierState::MODE_OFF;
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});

    auto reply = tail(1, chl::TailPosition::FromTime(100), 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_EQ(archiveRequests, 0u);
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(reply->next, chl::TailPosition::FromTime(100));
    EXPECT_EQ(reply->frontier, 0u);
    EXPECT_EQ(reply->status, chl::CL_ERR_FRONTIER_UNAVAILABLE);
    ASSERT_EQ(reply->holding_back.size(), 1u);
    EXPECT_EQ(reply->holding_back[0].reason, chl::HoldingBackReason::MODE_OFF);
}

// A story the player has no roster for (unknown, destroyed, or after a player
// restart) stalls with reason no roster.
TEST_P(PlaybackTail, StoryWithNoRosterStalls)
{
    auto reply = tail(1, chl::TailPosition::FromStart(), 10);
    ASSERT_NE(reply, nullptr);
    EXPECT_TRUE(reply->events.empty());
    EXPECT_EQ(reply->next, chl::TailPosition::FromStart());
    ASSERT_EQ(reply->holding_back.size(), 1u);
    EXPECT_EQ(reply->holding_back[0].reason, chl::HoldingBackReason::NO_ROSTER);
}

// A replay of the same story is unchanged by the tail's fields.
TEST_P(PlaybackTail, ReplayLeavesTheTailFieldsAtTheirDefaults)
{
    data->store.addStoryKeepers(kStory, {keeperServiceId(kLiveKeeperProvider)});
    auto response = prepare(1, 1, 1000);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->next, chl::TailPosition{});
    EXPECT_FALSE(response->next.has_id);
    EXPECT_EQ(response->frontier, 0u);
    EXPECT_EQ(response->status, chl::CL_SUCCESS);
    EXPECT_EQ(archiveEnd, 1000u); // known_W 0: the replay reads the archive to its end, as before
}


namespace
{
// A real PlaybackService on the player engine, asked for query 1 by a client on
// the keeper engine, as a replay or as a tail. Returns the player's scalar answer; an unanswered request
// throws tl::timeout.
uint32_t submitQuery(std::shared_ptr<chl::PlaybackRpcOwner> const& owner,
                     tl::engine& client,
                     chl::ServiceId receiver,
                     bool tail = false,
                     chl::EventPredicate const& predicate = {},
                     std::optional<chl::ServiceId> keeper = {})
{
    struct Data
    {
        chl::StoryChunkIngestionQueue ingestion;
        chl::PlayerDataStore store{ingestion};
        chl::ArchiveReadingRequestQueue requests;
    };
    auto data = std::make_shared<Data>();
    owner->dependencies = data;
    if(keeper)
        data->store.addStoryKeepers(kStory, {*keeper});
    chl::PlaybackService::CreatePlaybackService(owner, 92, data->store, data->requests);
    auto peer = tl::provider_handle(client.lookup(static_cast<std::string>(owner->engine->self())), 92);
    if(tail)
        return client.define("story_tail_request")
                .on(peer)
                .timed(std::chrono::seconds(1),
                       receiver,
                       chl::PlaybackQueryId{1},
                       chl::StoryId{kStory},
                       std::string("chron"),
                       std::string("story"),
                       chl::TailPosition::FromStart(),
                       uint32_t{100},
                       predicate);
    return client.define("story_playback_request")
            .on(peer)
            .timed(std::chrono::seconds(1),
                   receiver,
                   chl::PlaybackQueryId{1},
                   chl::StoryId{kStory},
                   std::string("chron"),
                   std::string("story"),
                   uint64_t{0},
                   uint64_t{1000},
                   predicate);
}
constexpr uint32_t kRefusedForCapacity = static_cast<uint32_t>(static_cast<int32_t>(chl::CL_ERR_RPC_CAPACITY));
} // namespace

class InvalidPlaybackPredicate: public KeeperHotFetchC6
{
protected:
    void SetUp() override
    {
        playerPolicy.replay_ms = 500;
        KeeperHotFetchC6::SetUp();
    }

    void checkRefusal(bool tail)
    {
        OtherKeeper keeper(*keeperEngine, kOtherKeeperProvider);
        chl::EventPredicate invalid;
        invalid.kinds = {""};
        uint32_t const answer = submitQuery(playerOwner,
                                            *keeperEngine,
                                            keeperServiceId(kLiveKeeperProvider),
                                            tail,
                                            invalid,
                                            keeperServiceId(kOtherKeeperProvider));
        EXPECT_EQ(answer, static_cast<uint32_t>(static_cast<int32_t>(chl::CL_ERR_INVALID_ARG)));
        EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
        EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
        EXPECT_EQ(playerOwner->responseSources.used(), 0u);
        EXPECT_EQ(keeper.requests.load(), 0);
    }
};

TEST_P(InvalidPlaybackPredicate, ReplayRefusesBeforeFetching) { checkRefusal(false); }

TEST_P(InvalidPlaybackPredicate, TailRefusesBeforeFetching) { checkRefusal(true); }

INSTANTIATE_TEST_SUITE_P(Protocols, InvalidPlaybackPredicate, ::testing::Values("ofi+sockets", "ofi+tcp"));

class PlaybackPredicateRpc: public PlaybackCoverage
{
protected:
    void SetUp() override
    {
        playerPolicy.replay_ms = 3000;
        runtimeCapacity = 6;
        PlaybackCoverage::SetUp();
        ASSERT_NE(service, nullptr);
    }

    uint32_t ask(bool tail, chl::EventPredicate const& filter, uint32_t id = 1)
    {
        auto peer =
                tl::provider_handle(keeperEngine->lookup(static_cast<std::string>(playerOwner->engine->self())), 91);
        auto receiver = keeperServiceId(kLiveKeeperProvider);
        if(tail)
            return keeperEngine->define("story_tail_request")
                    .on(peer)
                    .timed(std::chrono::seconds(1),
                           receiver,
                           chl::PlaybackQueryId{id},
                           kStory,
                           std::string("chron"),
                           std::string("story"),
                           chl::TailPosition::FromTime(100),
                           uint32_t{10},
                           filter);
        return keeperEngine->define("story_playback_request")
                .on(peer)
                .timed(std::chrono::seconds(1),
                       receiver,
                       chl::PlaybackQueryId{id},
                       kStory,
                       std::string("chron"),
                       std::string("story"),
                       uint64_t{100},
                       uint64_t{180},
                       filter);
    }

    void checkForwarding(bool tail)
    {
        auto const events = addKeeperEventsWithFields();
        chl::EventPredicate filter;
        filter.kinds = {"last"};
        ASSERT_EQ(ask(tail, filter), 1u);

        std::unique_ptr<chl::ArchiveReadingRequest> request;
        auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while(!request && std::chrono::steady_clock::now() < deadline)
        {
            request.reset(data->requests.popReadingRequest());
            if(!request)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_NE(request, nullptr);
        EXPECT_EQ(request->predicate.kinds, filter.kinds);
        EXPECT_EQ(request->bound.has_value(), tail);
        auto response = request->responseIdentity.lock();
        EXPECT_NE(response, nullptr);
        if(response)
            expectKeeperEvents(response->events, {events.back()});

        EXPECT_EQ(request->queryResponseAgent->addArchivedEventsToQueryResponse(request->queryId,
                                                                                request->responseIdentity,
                                                                                {},
                                                                                chl::CL_SUCCESS,
                                                                                request->endTime),
                  chl::CL_SUCCESS);
    }

    void checkStopping(bool tail)
    {
        ASSERT_TRUE(playerOwner->quiesceQueries(chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
        chl::EventPredicate filter;
        filter.kinds = {"last"};
        EXPECT_EQ(ask(tail, filter), chl::kPlaybackNotServing);
        filter.kinds = {""};
        EXPECT_EQ(ask(tail, filter, 2), chl::kPlaybackNotServing);
    }
};

TEST_P(PlaybackPredicateRpc, ReplayForwardsThePredicateToKeeperAndArchive) { checkForwarding(false); }

TEST_P(PlaybackPredicateRpc, TailForwardsThePredicateToKeeperAndArchive) { checkForwarding(true); }

TEST_P(PlaybackPredicateRpc, StoppingReplayRefusesValidAndInvalidPredicates) { checkStopping(false); }

TEST_P(PlaybackPredicateRpc, StoppingTailRefusesValidAndInvalidPredicates) { checkStopping(true); }

INSTANTIATE_TEST_SUITE_P(Protocols, PlaybackPredicateRpc, ::testing::Values("ofi+sockets", "ofi+tcp"));

// A player that cannot take a query says so at once instead of leaving the
// client to wait out its replay deadline, and keeps nothing of the query.
TEST_P(KeeperHotFetchC6, QueryIsRefusedWhenEveryQueryPermitIsTaken)
{
    auto first = playerOwner->queryPermits.acquire();
    auto second = playerOwner->queryPermits.acquire();
    ASSERT_TRUE(first && second);
    EXPECT_EQ(submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider)), kRefusedForCapacity);
    EXPECT_EQ(playerOwner->queryPermits.used(), 2u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
}
// A tail goes through the same admission and is refused the same way.
TEST_P(KeeperHotFetchC6, TailIsRefusedWhenEveryQueryPermitIsTaken)
{
    auto first = playerOwner->queryPermits.acquire();
    auto second = playerOwner->queryPermits.acquire();
    ASSERT_TRUE(first && second);
    EXPECT_EQ(submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider), true), kRefusedForCapacity);
    EXPECT_EQ(playerOwner->queryPermits.used(), 2u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
}
TEST_P(KeeperHotFetchC6, QueryIsRefusedWhenEveryResponseSourcePermitIsTaken)
{
    auto first = playerOwner->responseSources.acquire();
    auto second = playerOwner->responseSources.acquire();
    ASSERT_TRUE(first && second);
    EXPECT_EQ(submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider)), kRefusedForCapacity);
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->responseSources.used(), 2u);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
}
// The runtime cannot allocate the accepted query's job: nothing runs, so the
// handler itself must answer.
TEST_P(KeeperHotFetchC6, QueryIsRefusedWhenItsJobCannotBeAllocated)
{
    runtime->failNextJobAllocation();
    uint32_t answer = submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider));
    EXPECT_FALSE(runtime->jobAllocationFailurePending()) << "the job allocation was not attempted";
    EXPECT_EQ(answer, kRefusedForCapacity);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
}
// Admission does not wait out the attempt budget (5 s) for a lock another
// admission holds: the query is refused long before the client stops
// listening, and nothing is reserved.
TEST_P(KeeperHotFetchC6, QueryIsRefusedPromptlyWhileTheAdmissionLockIsHeld)
{
    std::unique_lock<std::timed_mutex> held(playerOwner->admissionMutex);
    auto started = std::chrono::steady_clock::now();
    // submitQuery gives up after 1 s.
    uint32_t answer = submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider));
    auto elapsed = std::chrono::steady_clock::now() - started;
    held.unlock();
    EXPECT_EQ(answer, kRefusedForCapacity);
    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
}
TEST_P(KeeperHotFetchC6, QueryIsRefusedPromptlyWhenEveryRuntimeSlotIsTaken)
{
    std::vector<chl::rpc::RpcReservation> slots;
    for(std::size_t i = 0; i < runtime->capacity(); ++i)
    {
        slots.push_back(runtime->reserve(chl::rpc::RpcDeadline::after(std::chrono::seconds(30))));
        ASSERT_TRUE(slots.back());
    }
    auto started = std::chrono::steady_clock::now();
    uint32_t answer = submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider));
    auto elapsed = std::chrono::steady_clock::now() - started;
    slots.clear();
    EXPECT_EQ(answer, kRefusedForCapacity);
    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
    EXPECT_TRUE(chl::rpc::allControlIdle(*runtime, 6, chl::rpc::RpcDeadline::after(std::chrono::seconds(1))));
}
// A player whose attempt budget (5 ms) is far shorter than its client's (1 s):
// the admission lock wait leaves time to answer, so the client gets the
// refusal, not a timeout.
class KeeperHotFetchShortAttempt: public KeeperHotFetchC6
{
protected:
    void SetUp() override
    {
        playerPolicy.attempt_ms = 5;
        KeeperHotFetchC6::SetUp();
    }
};
TEST_P(KeeperHotFetchShortAttempt, QueryIsRefusedWithinAShortAttemptWhileTheAdmissionLockIsHeld)
{
    std::unique_lock<std::timed_mutex> held(playerOwner->admissionMutex);
    uint32_t answer = submitQuery(playerOwner, *keeperEngine, keeperServiceId(kLiveKeeperProvider));
    held.unlock();
    EXPECT_EQ(answer, kRefusedForCapacity);
    EXPECT_EQ(playerOwner->queryPermits.used(), 0u);
    EXPECT_EQ(playerOwner->responseSources.used(), 0u);
}

using chl::test::ZeroByteQueryReceiver;

// PlaybackService on a six-slot runtime, the production count. Each accepted
// replay takes one query permit and one response-source permit, and there are
// two of each. An empty range is ready without an archive read, so the reply
// bulk send is the only thing that can keep a permit.
class PlaybackSlotLeak: public ::testing::TestWithParam<char const*>
{
protected:
    static constexpr uint16_t kPlayerProvider = 92;
    static constexpr uint16_t kReceiverProvider = 57;

    char const* protocol() const { return GetParam(); }
    virtual chl::rpc::ExposedSourceHold::Thresholds parkThresholds() const { return {}; }

    struct Data
    {
        chl::StoryChunkIngestionQueue ingestion;
        chl::PlayerDataStore store{ingestion};
        chl::ArchiveReadingRequestQueue requests;
    };

    void SetUp() override { startPlayer(3000, 3000); }

    void startPlayer(uint64_t attemptMs, uint64_t transferMs)
    {
        ensureLogger();
        ensureArgobots();
        chl::RpcTimeoutPolicy policy;
        policy.replay_ms = replayMs;
        policy.attempt_ms = attemptMs;
        policy.transfer_ms = transferMs;
        ASSERT_EQ(chl::validateRpcTimeoutPolicy(policy), chl::CL_SUCCESS);
        auto player =
                std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
        runtime = std::make_shared<chl::rpc::RpcRuntime>(6);
        owner = std::make_shared<chl::PlaybackRpcOwner>(std::move(player), policy, parkThresholds());
        // attach() installs a cleanup that throws, so drain could not succeed
        // even with every slot free. The weak runtime is what reserveQuery and
        // the reply send use. Production's cleanup waits on these same permits.
        owner->runtime = runtime;
        owner->initializeProcedure();
        data = std::make_shared<Data>();
        owner->dependencies = data;
        ASSERT_NE(chl::PlaybackService::CreatePlaybackService(owner, kPlayerProvider, data->store, data->requests),
                  nullptr);
    }

    chl::ServiceId receiverOf(tl::engine& engine) const
    {
        return chl::test::loopbackServiceOf(engine, protocol(), kReceiverProvider);
    }

    uint32_t ask(tl::engine& reader, chl::ServiceId const& receiver, uint32_t queryId)
    {
        return askRange(reader, receiver, queryId, 100, 100);
    }

    uint32_t
    askRange(tl::engine& reader, chl::ServiceId const& receiver, uint32_t queryId, uint64_t start, uint64_t end)
    {
        auto rpc = reader.define("story_playback_request");
        auto endpoint = reader.lookup(static_cast<std::string>(owner->engine->self()));
        auto peer = tl::provider_handle(endpoint, kPlayerProvider);
        return rpc.on(peer).timed(std::chrono::seconds(2),
                                  receiver,
                                  chl::PlaybackQueryId{queryId},
                                  kStory,
                                  std::string("chron"),
                                  std::string("story"),
                                  start,
                                  end,
                                  chl::EventPredicate{});
    }

    chl::ArchiveReadingRequest* waitArchiveRequest(std::chrono::milliseconds budget)
    {
        auto const until = std::chrono::steady_clock::now() + budget;
        while(std::chrono::steady_clock::now() < until)
        {
            if(auto* request = data->requests.popReadingRequest())
                return request;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return data->requests.popReadingRequest();
    }

    void dropArchiveRequests()
    {
        while(auto* request = data->requests.popReadingRequest()) delete request;
    }

    bool permitsBack(std::chrono::milliseconds budget) const
    {
        auto const until = std::chrono::steady_clock::now() + budget;
        while(std::chrono::steady_clock::now() < until)
        {
            if(owner->queryPermits.used() == 0 && owner->responseSources.used() == 0)
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return owner->queryPermits.used() == 0 && owner->responseSources.used() == 0;
    }

    void expectLaterQueriesAndDrain()
    {
        EXPECT_TRUE(permitsBack(std::chrono::seconds(2))) << "query_permits=" << owner->queryPermits.used()
                                                          << " source_permits=" << owner->responseSources.used();
        auto budget = chl::rpc::RpcDeadline::after(std::chrono::seconds(1));
        auto third = owner->reserveQuery(budget, budget);
        auto fourth = owner->reserveQuery(budget, budget);
        EXPECT_TRUE(third) << "a third query was not admitted";
        EXPECT_TRUE(fourth) << "a fourth query was not admitted";
        third.reset();
        fourth.reset();
        auto const started = std::chrono::steady_clock::now();
        int const drained = runtime->drain(chl::rpc::RpcDeadline::after(std::chrono::seconds(1)));
        auto const elapsedMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started)
                        .count();
        EXPECT_EQ(drained, chl::CL_SUCCESS);
        EXPECT_LT(elapsedMs, 500);
    }

    std::shared_ptr<Data> data;
    std::shared_ptr<chl::rpc::RpcRuntime> runtime;
    std::shared_ptr<chl::PlaybackRpcOwner> owner;
    uint64_t replayMs = 3000;
};

// Archive waits use a short replay budget so two timed-out queries finish
// inside the unit-test timeout. No keeper is registered, so a nonempty range
// needs an archive read that this fixture never completes unless a test does.
class PlaybackSlotLeakAfterAck: public PlaybackSlotLeak
{
protected:
    void SetUp() override
    {
        replayMs = 200;
        PlaybackSlotLeak::SetUp();
    }

    void TearDown() override { dropArchiveRequests(); }
};

// The reader's engine is up and the lookup succeeds, but it has no
// receive_query_response. Mercury answers HG_NOENTRY: a response did arrive,
// and the forward throws while decoding it. That is not a dead peer and not
// a transport failure. Two such sends used to keep both source permits.
TEST_P(PlaybackSlotLeak, MissingResponseRpcLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    EXPECT_EQ(ask(*reader, receiver, 1), 1u);
    EXPECT_EQ(ask(*reader, receiver, 2), 2u);
    expectLaterQueriesAndDrain();
    EXPECT_EQ(owner->unsettledSources.size(), 2u);
    EXPECT_GT(owner->unsettledSources.bytes(), 0u);
    reader->finalize();
}

// The receiver's engine is finalized before the query, so nothing is listening.
// On ofi+sockets the forward is posted and fails in the transport:
// na_ofi.c na_ofi_msg_send fi_senddata returns -2, and mercury_core.c
// hg_core_forward_na reports NA_NOENTRY. That is not HG_NOENTRY. The
// registration stays on the owner, and the slot and the permit come back.
// ofi+tcp's forward to a closed port returns at the forward bound, the
// replay time left plus transfer_ms and attempt_ms (about 9 s here), so
// this case waits for that bound before checking later queries and drain.
TEST_P(PlaybackSlotLeak, ClosedReceiverBulkSendLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto closed = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*closed);
    closed->finalize();
    closed.reset();
    auto client = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    EXPECT_EQ(ask(*client, receiver, 1), 1u);
    EXPECT_EQ(ask(*client, receiver, 2), 2u);
    if(std::string(protocol()) == "ofi+tcp")
    {
        EXPECT_TRUE(permitsBack(std::chrono::seconds(12))) << "query_permits=" << owner->queryPermits.used()
                                                           << " source_permits=" << owner->responseSources.used();
    }
    expectLaterQueriesAndDrain();
    EXPECT_EQ(owner->unsettledSources.size(), 2u);
    EXPECT_GT(owner->unsettledSources.bytes(), 0u);
    client->finalize();
}

// The reader answers 0 bytes. The child send completes and drops the source;
// the coordinator used to return that status with no reply of its own, so two
// answers kept both query permits and drain did not finish.
TEST_P(PlaybackSlotLeak, ZeroByteAnswerLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    ZeroByteQueryReceiver answers(*reader, kReceiverProvider);
    auto const receiver = receiverOf(*reader);
    EXPECT_EQ(ask(*reader, receiver, 1), 1u);
    EXPECT_EQ(ask(*reader, receiver, 2), 2u);
    expectLaterQueriesAndDrain();
    EXPECT_EQ(answers.answers.load(), 2);
    EXPECT_EQ(owner->unsettledSources.size(), 0u);
    EXPECT_EQ(owner->unsettledSources.bytes(), 0u);
    reader->finalize();
}

// Releasing a parked source must deregister the Mercury bulk handle before
// freeing the payload bytes. thallium::bulk holds a margo_instance_ref that is
// released only after margo_bulk_free completes, so the custom deleter observes
// the baseline MID refcount iff the bulk handle was destroyed first.
TEST_P(PlaybackSlotLeak, ParkedExposedSourceDeregistersBulkBeforeFreeingPayload)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    auto sender = std::make_shared<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto remote = sender->define("receive_query_response");
    margo_instance_id const mid = sender->get_margo_instance();
    unsigned refsBefore = 0;
    ASSERT_EQ(margo_instance_ref_count(mid, &refsBefore), HG_SUCCESS);

    constexpr std::size_t kPayloadBytes = 256 * 1024;
    std::atomic<bool> bytesDeleted{false};
    std::atomic<unsigned> refsAtBytesDelete{0};
    auto trackedBytes =
            std::shared_ptr<std::string const>(new std::string(kPayloadBytes, 'p'),
                                               [mid, &bytesDeleted, &refsAtBytesDelete](std::string const* p)
                                               {
                                                   unsigned refs = 0;
                                                   if(margo_instance_ref_count(mid, &refs) == HG_SUCCESS)
                                                       refsAtBytesDelete.store(refs, std::memory_order_release);
                                                   bytesDeleted.store(true, std::memory_order_release);
                                                   delete p;
                                               });

    chl::rpc::ExposedSourceHold hold;
    chl::rpc::BulkPermits permits;
    auto permit = permits.acquire();
    ASSERT_TRUE(permit);
    auto work = std::make_shared<chl::rpc::BulkSendWork<uint64_t>>(
            sender,
            *sender,
            remote,
            [](chl::rpc::RpcDeadline const&) { return chl::CL_SUCCESS; },
            receiver,
            chl::rpc::BulkPayload(std::move(trackedBytes)),
            std::move(*permit));
    auto ctx = chl::rpc::OperationContext::forOwnerCleanup(chl::rpc::RpcDeadline::after(std::chrono::seconds(5)));
    work->boundForwardUntil({ctx.deadline()});
    work->parkOn([&hold](std::shared_ptr<void> exposed, std::size_t bytes)
                 { return hold.keep(std::move(exposed), bytes).kept; });

    auto const result = work->run(ctx);
    EXPECT_EQ(result.status, chl::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(result.may_have_dispatched);
    EXPECT_TRUE(result.reply.has_value());
    work.reset();
    EXPECT_EQ(permits.used(), 0u);
    EXPECT_FALSE(bytesDeleted.load(std::memory_order_acquire));
    EXPECT_EQ(hold.size(), 1u);
    EXPECT_EQ(hold.bytes(), kPayloadBytes);

    unsigned refsWhileParked = 0;
    ASSERT_EQ(margo_instance_ref_count(mid, &refsWhileParked), HG_SUCCESS);
    EXPECT_EQ(refsWhileParked, refsBefore + 1);

    hold.release();
    EXPECT_TRUE(hold.released());
    EXPECT_EQ(hold.size(), 0u);
    EXPECT_EQ(hold.bytes(), 0u);
    EXPECT_TRUE(bytesDeleted.load(std::memory_order_acquire));
    EXPECT_EQ(refsAtBytesDelete.load(std::memory_order_acquire), refsBefore);
    unsigned refsAfter = 0;
    ASSERT_EQ(margo_instance_ref_count(mid, &refsAfter), HG_SUCCESS);
    EXPECT_EQ(refsAfter, refsBefore);

    remote = {};
    sender->finalize();
    sender.reset();
    reader->finalize();
}

// If the park callback throws or declines,
// BulkSendWork must not free the exposed registration or payload bytes; it
// must retain ownership and return no reply so RpcRuntime quarantines the work
// and permit. Without parkOn (keeper chunk path), BulkReplyState stays unknown.
TEST_P(PlaybackSlotLeak, BulkSendWorkRetainsLiveRegistrationWhenParkThrowsOrDeclines)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    auto sender = std::make_shared<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto remote = sender->define("receive_query_response");
    margo_instance_id const mid = sender->get_margo_instance();
    unsigned refsBefore = 0;
    ASSERT_EQ(margo_instance_ref_count(mid, &refsBefore), HG_SUCCESS);

    auto runCase = [&](std::function<bool(std::shared_ptr<void>, std::size_t)> parkCallback,
                       std::shared_ptr<chl::rpc::BulkReplyState<uint64_t>> replyState)
    {
        std::atomic<bool> bytesDeleted{false};
        auto trackedBytes = std::shared_ptr<std::string const>(new std::string(4096, 'q'),
                                                               [&bytesDeleted](std::string const* p)
                                                               {
                                                                   bytesDeleted.store(true, std::memory_order_release);
                                                                   delete p;
                                                               });
        chl::rpc::BulkPermits permits;
        auto permit = permits.acquire();
        ASSERT_TRUE(permit);
        auto work = std::make_shared<chl::rpc::BulkSendWork<uint64_t>>(
                sender,
                *sender,
                remote,
                [](chl::rpc::RpcDeadline const&) { return chl::CL_SUCCESS; },
                receiver,
                chl::rpc::BulkPayload(std::move(trackedBytes)),
                std::move(*permit),
                chl::ServiceId{},
                replyState);
        auto ctx = chl::rpc::OperationContext::forOwnerCleanup(chl::rpc::RpcDeadline::after(std::chrono::seconds(5)));
        if(parkCallback)
        {
            work->boundForwardUntil({ctx.deadline()});
            work->parkOn(std::move(parkCallback));
        }
        chl::rpc::RpcResult<uint64_t> result{chl::CL_SUCCESS, false, 0};
        EXPECT_NO_THROW(result = work->run(ctx));
        EXPECT_EQ(result.status, chl::CL_ERR_OUTCOME_UNCONFIRMED);
        EXPECT_TRUE(result.may_have_dispatched);
        EXPECT_FALSE(result.reply.has_value());
        EXPECT_FALSE(bytesDeleted.load(std::memory_order_acquire));
        EXPECT_EQ(permits.used(), 1u);
        if(replyState)
        {
            EXPECT_FALSE(replyState->known.load(std::memory_order_acquire));
        }
        unsigned refsWhileQuarantined = 0;
        ASSERT_EQ(margo_instance_ref_count(mid, &refsWhileQuarantined), HG_SUCCESS);
        EXPECT_GT(refsWhileQuarantined, refsBefore);

        work.reset();
        EXPECT_TRUE(bytesDeleted.load(std::memory_order_acquire));
        EXPECT_EQ(permits.used(), 0u);
    };

    // Throwing callback (e.g. OOM)
    runCase([](std::shared_ptr<void>, std::size_t) -> bool { throw std::bad_alloc(); }, {});
    // Declining callback (for example, the hold could not allocate a record)
    runCase([](std::shared_ptr<void>, std::size_t) -> bool { return false; }, {});
    // Keeper-style path: no parkOn, BulkReplyState stays unknown
    runCase({}, std::make_shared<chl::rpc::BulkReplyState<uint64_t>>());

    // Pairing parkOn with BulkReplyState is rejected.
    {
        chl::rpc::BulkPermits permits;
        auto permit = permits.acquire();
        ASSERT_TRUE(permit);
        auto state = std::make_shared<chl::rpc::BulkReplyState<uint64_t>>();
        auto work = std::make_shared<chl::rpc::BulkSendWork<uint64_t>>(
                sender,
                *sender,
                remote,
                [](chl::rpc::RpcDeadline const&) { return chl::CL_SUCCESS; },
                receiver,
                chl::rpc::BulkPayload(std::string(16, 'z')),
                std::move(*permit),
                chl::ServiceId{},
                state);
        work->boundForwardUntil({chl::rpc::RpcDeadline::after(std::chrono::seconds(5))});
        EXPECT_THROW(work->parkOn([](std::shared_ptr<void>, std::size_t) { return true; }), std::logic_error);
    }

    remote = {};
    sender->finalize();
    sender.reset();
    reader->finalize();
}

class PlaybackEntryThreshold: public PlaybackSlotLeak
{
    chl::rpc::ExposedSourceHold::Thresholds parkThresholds() const override { return {1}; }
};

TEST_P(PlaybackEntryThreshold, ParksPastEntryThresholdAndDrains)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);

    for(uint32_t id = 1; id <= 3; ++id)
    {
        EXPECT_EQ(ask(*reader, receiver, id), id);
        EXPECT_TRUE(permitsBack(std::chrono::seconds(2))) << "query " << id;
        EXPECT_EQ(owner->unsettledSources.size(), id);
    }
    expectLaterQueriesAndDrain();
    reader->finalize();
}

class PlaybackByteThreshold: public PlaybackSlotLeak
{
    chl::rpc::ExposedSourceHold::Thresholds parkThresholds() const override
    {
        chl::rpc::ExposedSourceHold::Thresholds thresholds;
        thresholds.bytes = 1;
        return thresholds;
    }
};

TEST_P(PlaybackByteThreshold, ParksFirstReplyLargerThanByteThresholdAndDrains)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);

    EXPECT_EQ(ask(*reader, receiver, 1), 1u);
    EXPECT_TRUE(permitsBack(std::chrono::seconds(2)));
    EXPECT_EQ(owner->unsettledSources.size(), 1u);
    EXPECT_GT(owner->unsettledSources.bytes(), 1u);
    expectLaterQueriesAndDrain();
    reader->finalize();
}

TEST(ExposedSourceHold, ParksPastEntryAndByteThresholdsAndClosesOnRelease)
{
    chl::rpc::ExposedSourceHold hold({1, 100});
    auto first = std::make_shared<int>(1);
    auto second = std::make_shared<int>(2);
    std::weak_ptr<int> firstWhileHeld = first, secondWhileHeld = second;

    auto const atThreshold = hold.keep(std::move(first), 100);
    EXPECT_TRUE(atThreshold.kept);
    EXPECT_EQ(atThreshold.entries, 1u);
    EXPECT_EQ(atThreshold.bytes, 100u);
    EXPECT_FALSE(atThreshold.pastThreshold());
    EXPECT_EQ(first, nullptr);

    auto const pastThreshold = hold.keep(std::move(second), 1);
    EXPECT_TRUE(pastThreshold.kept);
    EXPECT_EQ(pastThreshold.entries, 2u);
    EXPECT_EQ(pastThreshold.bytes, 101u);
    EXPECT_TRUE(pastThreshold.pastThreshold());
    EXPECT_EQ(second, nullptr);
    EXPECT_FALSE(firstWhileHeld.expired());
    EXPECT_FALSE(secondWhileHeld.expired());

    hold.release();
    EXPECT_TRUE(hold.released());
    EXPECT_EQ(hold.size(), 0u);
    EXPECT_EQ(hold.bytes(), 0u);
    EXPECT_TRUE(firstWhileHeld.expired());
    EXPECT_TRUE(secondWhileHeld.expired());

    auto afterRelease = std::make_shared<int>(3);
    EXPECT_FALSE(hold.keep(std::move(afterRelease), 1).kept);
    EXPECT_NE(afterRelease, nullptr);
}

// A nonempty replay with no keeper waits on the archive. When that wait
// expires the coordinator used to return no reply after the ACK, so two
// timeouts kept both query permits and both source permits.
TEST_P(PlaybackSlotLeakAfterAck, ArchiveWaitExpiryLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    EXPECT_EQ(askRange(*reader, receiver, 1, 100, 200), 1u);
    EXPECT_EQ(askRange(*reader, receiver, 2, 100, 200), 2u);
    expectLaterQueriesAndDrain();
    reader->finalize();
}

// Completing the archive read after the replay deadline used to leave the
// coordinator with no reply, whether the wait discarded the record or a
// ready payload was taken and the child then failed on the expired deadline.
TEST_P(PlaybackSlotLeakAfterAck, ArchiveReadyAfterDeadlineLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    auto completeLate = [&](uint32_t queryId)
    {
        EXPECT_EQ(askRange(*reader, receiver, queryId, 100, 200), queryId);
        std::unique_ptr<chl::ArchiveReadingRequest> request(waitArchiveRequest(std::chrono::seconds(1)));
        ASSERT_NE(request, nullptr);
        std::this_thread::sleep_for(std::chrono::milliseconds(replayMs + 20));
        int const status = request->queryResponseAgent->addArchivedEventsToQueryResponse(request->queryId,
                                                                                         request->responseIdentity,
                                                                                         {});
        EXPECT_TRUE(status == chl::CL_SUCCESS || status == chl::CL_ERR_UNKNOWN);
    };
    completeLate(1);
    completeLate(2);
    expectLaterQueriesAndDrain();
    reader->finalize();
}

// prepareQuery returning null after the ACK used to leave the coordinator
// with no reply. The fault seam exists only when NDEBUG is unset.
TEST_P(PlaybackSlotLeakAfterAck, PrepareFailureLeavesLaterQueriesAdmittedAndDrainPrompt)
{
#ifdef NDEBUG
    GTEST_SKIP() << "the prepare fault seam is omitted from Release builds";
#else
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    chl::playbackQueryFailNextPrepare.store(true, std::memory_order_release);
    EXPECT_EQ(ask(*reader, receiver, 1), 1u);
    chl::playbackQueryFailNextPrepare.store(true, std::memory_order_release);
    EXPECT_EQ(ask(*reader, receiver, 2), 2u);
    expectLaterQueriesAndDrain();
    reader->finalize();
#endif
}

// The seam expires the ACK deadline. respondPostedWithin releases Mercury's
// response reference before the catch drops the request and returns a local
// reply.
TEST_P(PlaybackSlotLeakAfterAck, AckRespondFailureLeavesLaterQueriesAdmittedAndDrainPrompt)
{
#ifdef NDEBUG
    GTEST_SKIP() << "the ACK fault seam is omitted from Release builds";
#else
    auto reader = std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto const receiver = receiverOf(*reader);
    chl::playbackQueryFailNextAckRespond.store(true, std::memory_order_release);
    EXPECT_THROW(ask(*reader, receiver, 1), tl::timeout);
    chl::playbackQueryFailNextAckRespond.store(true, std::memory_order_release);
    EXPECT_THROW(ask(*reader, receiver, 2), tl::timeout);
    expectLaterQueriesAndDrain();
    reader->finalize();
#endif
}

namespace
{
class CountingQueryReceiver: public tl::provider<CountingQueryReceiver>
{
public:
    CountingQueryReceiver(tl::engine& engine, uint16_t providerId)
        : tl::provider<CountingQueryReceiver>(engine, providerId)
        , engine_(engine)
    {
        define("receive_query_response", &CountingQueryReceiver::receive);
    }
    void receive(tl::request const& request, tl::bulk& source)
    {
        std::vector<char> bytes(source.size());
        auto target = engine_.expose({{bytes.data(), bytes.size()}}, tl::bulk_mode::write_only);
        auto const pulled = source.on(request.get_endpoint()) >> target;
        request.respond(static_cast<uint64_t>(pulled));
        if(pulled == bytes.size() && pulled > 0)
            received.fetch_add(1, std::memory_order_relaxed);
    }
    std::atomic<int> received{0};

private:
    tl::engine& engine_;
};

class DelayedQueryReceiver: public tl::provider<DelayedQueryReceiver>
{
public:
    DelayedQueryReceiver(tl::engine& engine, uint16_t providerId, std::chrono::milliseconds delay)
        : tl::provider<DelayedQueryReceiver>(engine, providerId)
        , engine_(engine)
        , delay_(delay)
    {
        define("receive_query_response", &DelayedQueryReceiver::receive);
    }
    void receive(tl::request const& request, tl::bulk& source)
    {
        auto const entered = std::chrono::steady_clock::now();
        std::this_thread::sleep_for(delay_);
        std::vector<char> bytes(source.size());
        auto target = engine_.expose({{bytes.data(), bytes.size()}}, tl::bulk_mode::write_only);
        auto const pulled = source.on(request.get_endpoint()) >> target;
        auto const answering = std::chrono::steady_clock::now();
        request.respond(static_cast<uint64_t>(pulled));
        if(pulled == bytes.size() && pulled > 0)
            bytesPulled.store(pulled);
        answerAfterMs.store(std::chrono::duration_cast<std::chrono::milliseconds>(answering - entered).count());
    }

    std::atomic<std::size_t> bytesPulled{0};
    std::atomic<std::chrono::milliseconds::rep> answerAfterMs{-1};

private:
    tl::engine& engine_;
    std::chrono::milliseconds delay_;
};
} // namespace

// A throw after the response is stashed used to leave that record in the
// agent. A later query with the same id then failed the stash and sent no
// bulk reply. The seam exists only when NDEBUG is unset.
TEST_P(PlaybackSlotLeakAfterAck, ArchiveSetupThrowDiscardsStashedResponse)
{
#ifdef NDEBUG
    GTEST_SKIP() << "the archive-setup fault seam is omitted from Release builds";
#else
    auto readerEngine =
            std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    CountingQueryReceiver reader(*readerEngine, kReceiverProvider);
    auto const receiver = receiverOf(*readerEngine);
    chl::playbackQueryFailNextArchiveSetup.store(true, std::memory_order_release);
    EXPECT_EQ(askRange(*readerEngine, receiver, 1, 100, 200), 1u);
    EXPECT_TRUE(permitsBack(std::chrono::seconds(2)));
    EXPECT_EQ(reader.received.load(), 0);
    EXPECT_EQ(askRange(*readerEngine, receiver, 1, 100, 200), 1u);
    auto* request = waitArchiveRequest(std::chrono::seconds(1));
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->queryResponseAgent->addArchivedEventsToQueryResponse(request->queryId,
                                                                            request->responseIdentity,
                                                                            {}),
              chl::CL_SUCCESS);
    delete request;
    auto const until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while(reader.received.load() == 0 && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(reader.received.load(), 1);
    expectLaterQueriesAndDrain();
    readerEngine->finalize();
#endif
}

TEST_P(PlaybackSlotLeakAfterAck, ChildJobAllocationFailureLeavesLaterQueriesAdmittedAndDrainPrompt)
{
    auto readerEngine =
            std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    CountingQueryReceiver reader(*readerEngine, kReceiverProvider);
    auto const receiver = receiverOf(*readerEngine);
    for(uint32_t id = 1; id <= 2; ++id)
    {
        EXPECT_EQ(askRange(*readerEngine, receiver, id, 100, 200), id);
        std::unique_ptr<chl::ArchiveReadingRequest> request(waitArchiveRequest(std::chrono::seconds(1)));
        ASSERT_NE(request, nullptr);
        ASSERT_EQ(request->queryId.id, id);
        // The coordinator has already started and is waiting for this read.
        // Fault the next submission before making the child response ready.
        runtime->failNextJobAllocation();
        EXPECT_EQ(request->queryResponseAgent->addArchivedEventsToQueryResponse(request->queryId,
                                                                                request->responseIdentity,
                                                                                {}),
                  chl::CL_SUCCESS);
        EXPECT_TRUE(permitsBack(std::chrono::seconds(2)));
        EXPECT_FALSE(runtime->jobAllocationFailurePending());
    }
    EXPECT_EQ(reader.received.load(), 0);
    expectLaterQueriesAndDrain();
    readerEngine->finalize();
}

TEST_P(PlaybackSlotLeak, ParkRequiresExplicitForwardDeadline)
{
    auto permit = owner->responseSources.acquire();
    ASSERT_TRUE(permit);
    chl::rpc::BulkSendWork<uint64_t> work(
            owner,
            *owner->engine,
            owner->receiveResponse,
            [](chl::rpc::RpcDeadline const&) { return chl::CL_SUCCESS; },
            chl::ServiceId{},
            chl::rpc::BulkPayload(std::string(16, 'q')),
            std::move(*permit));
    EXPECT_THROW(work.parkOn([](std::shared_ptr<void>, std::size_t) { return true; }), std::logic_error);
}

// A live reader that answers after attempt_ms must finish the forward: the
// source is not parked and the permit comes back. attempt_ms is shortened
// so the answer lands after the invoke waiter and before the forward bound.
class PlaybackLiveReaderAfterAttempt: public PlaybackSlotLeak
{
protected:
    virtual uint64_t transferBudgetMs() const { return 3000; }
    void SetUp() override { startPlayer(200, transferBudgetMs()); }
};

class PlaybackMaxTransferBudget: public PlaybackLiveReaderAfterAttempt
{
    uint64_t transferBudgetMs() const override
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(chl::rpc::RpcDeadline::Clock::duration::max())
                .count();
    }
};

TEST_P(PlaybackMaxTransferBudget, DeliversBulkReplyAfterAck)
{
    auto readerEngine =
            std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    CountingQueryReceiver reader(*readerEngine, kReceiverProvider);
    EXPECT_EQ(ask(*readerEngine, receiverOf(*readerEngine), 1), 1u);
    EXPECT_TRUE(permitsBack(std::chrono::seconds(4)));
    readerEngine->finalize();
    EXPECT_EQ(reader.received.load(), 1);
}

TEST_P(PlaybackLiveReaderAfterAttempt, AnswerAfterAttemptParksNothingAndReturnsPermit)
{
    auto readerEngine =
            std::make_unique<tl::engine>(std::string(protocol()) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    DelayedQueryReceiver reader(*readerEngine, kReceiverProvider, std::chrono::milliseconds(600));
    auto const receiver = receiverOf(*readerEngine);
    EXPECT_EQ(ask(*readerEngine, receiver, 1), 1u);
    EXPECT_TRUE(permitsBack(std::chrono::seconds(4)))
            << "query_permits=" << owner->queryPermits.used() << " source_permits=" << owner->responseSources.used();
    EXPECT_EQ(owner->unsettledSources.size(), 0u);
    EXPECT_EQ(owner->unsettledSources.bytes(), 0u);
    readerEngine->finalize();
    EXPECT_GT(reader.bytesPulled.load(), 0u);
    // Handler entry is after the player set the attempt deadline.
    EXPECT_GT(reader.answerAfterMs.load(), static_cast<std::chrono::milliseconds::rep>(owner->policy.attempt_ms));
}

INSTANTIATE_TEST_SUITE_P(Transports, PlaybackSlotLeak, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackEntryThreshold, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackByteThreshold, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackSlotLeakAfterAck, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackLiveReaderAfterAttempt, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackMaxTransferBudget, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, KeeperHotFetchShortAttempt, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, KeeperHotFetchC6, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, KeeperHotFetch, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackCoverage, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Transports, PlaybackTail, ::testing::Values("ofi+sockets", "ofi+tcp"));
