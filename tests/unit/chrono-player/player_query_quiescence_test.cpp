#include <PlaybackRpcOwner.h>
#include <QueryResponseTransferAgent.h>
#include <chrono_monitor.h>
#include <gtest/gtest.h>
#include <cstdlib>
#include <future>
#include <condition_variable>
#include <string>

#include "PlaybackQueryTestSupport.h"
using namespace std::chrono_literals;
namespace
{
namespace rpc = chronolog::rpc;
struct Held
{
    std::mutex mutex;
    std::condition_variable changed;
    bool started = false, release = false, destroyed = false;
    std::thread::id destructionThread;
};
class Work: public rpc::OwnedRpcWork<int>
{
    std::shared_ptr<Held> held_;

public:
    explicit Work(std::shared_ptr<Held> held)
        : held_(std::move(held))
    {}
    ~Work()
    {
        std::lock_guard<std::mutex> lock(held_->mutex);
        held_->destroyed = true;
        held_->destructionThread = std::this_thread::get_id();
        held_->changed.notify_all();
    }
    rpc::RpcResult<int> run(rpc::OperationContext& operation) override
    {
        if(!operation.tryBeginDispatch())
            return {chronolog::CL_ERR_DEADLINE_EXCEEDED, false, 0};
        std::unique_lock<std::mutex> lock(held_->mutex);
        held_->started = true;
        held_->changed.notify_all();
        held_->changed.wait(lock, [&] { return held_->release; });
        return {chronolog::CL_SUCCESS, true, 0};
    }
};
class PlayerQueries: public testing::Test
{
protected:
    std::shared_ptr<rpc::RpcRuntime> runtime = std::make_shared<rpc::RpcRuntime>(6);
    // No native MID is initialized in these gate/charged-cleanup tests.
    std::shared_ptr<chronolog::PlaybackRpcOwner> owner = chronolog::PlaybackRpcOwner::Prepare(
            runtime,
            {},
            std::make_unique<rpc::NativeMidRuntime>(std::make_shared<rpc::NativeProcessGeneration>(3)));
    void TearDown() override
    {
        owner->quiesce();
        owner->retirementReady = true;
        EXPECT_EQ(chronolog::CL_SUCCESS, runtime->drain(rpc::RpcDeadline::after(1s)));
    }
};
TEST_F(PlayerQueries, PreEnteredSubmissionMustSettleAfterTheOldIdleFirstObservation)
{
    auto entered = owner->enter();
    ASSERT_TRUE(entered);
    std::promise<void> idle;
    auto observed = idle.get_future();
    auto fence = std::async(
            std::launch::async,
            [&] { return owner->quiesceQueries(rpc::RpcDeadline::after(500ms), [&] { idle.set_value(); }); });
    auto until = std::chrono::steady_clock::now() + 100ms;
    while(!owner->closing() && std::chrono::steady_clock::now() < until) std::this_thread::yield();
    ASSERT_TRUE(owner->closing());
    // With the old order this confirms all six slots were observed before
    // the original already-entered handler makes its reservation/submission.
    EXPECT_NE(observed.wait_for(20ms), std::future_status::ready);
    auto held = std::make_shared<Held>();
    struct Release
    {
        std::shared_ptr<Held> value;
        ~Release()
        {
            std::lock_guard<std::mutex> lock(value->mutex);
            value->release = true;
            value->changed.notify_all();
        }
    } finally{held};
    auto token = runtime->reserve(rpc::RpcDeadline::after(1s));
    auto availableUntil = std::chrono::steady_clock::now() + 100ms;
    while(!token && token.status() == chronolog::CL_ERR_RPC_CAPACITY &&
          std::chrono::steady_clock::now() < availableUntil)
    {
        std::this_thread::sleep_for(1ms);
        token = runtime->reserve(rpc::RpcDeadline::after(1s));
    }
    ASSERT_TRUE(token); // Actual original observation-token cleanup, not a sleep.
    auto pending = runtime->submit<int>(std::move(token), std::make_shared<Work>(held));
    {
        std::unique_lock<std::mutex> lock(held->mutex);
        ASSERT_TRUE(held->changed.wait_for(lock, 100ms, [&] { return held->started; }));
    }
    entered.reset();
    EXPECT_EQ(fence.wait_for(20ms), std::future_status::timeout);
    EXPECT_FALSE(owner->queriesSettled.load());
    {
        std::lock_guard<std::mutex> lock(held->mutex);
        held->release = true;
        held->changed.notify_all();
    }
    EXPECT_EQ(chronolog::CL_SUCCESS, pending.wait().status);
    EXPECT_TRUE(fence.get());
    {
        std::lock_guard<std::mutex> lock(held->mutex);
        EXPECT_TRUE(held->destroyed);
        EXPECT_NE(held->destructionThread, std::this_thread::get_id());
    }
    EXPECT_TRUE(owner->queriesSettled.load());
}
TEST_F(PlayerQueries, ClosureRejectsNewEntriesAndReservationsWithoutDispatch)
{
    ASSERT_TRUE(owner->quiesceQueries(rpc::RpcDeadline::after(100ms)));
    EXPECT_FALSE(owner->enter());
    auto deadline = rpc::RpcDeadline::after(100ms);
    EXPECT_FALSE(owner->reserveQuery(deadline, deadline));
    EXPECT_TRUE(owner->queriesSettled.load());
}
TEST_F(PlayerQueries, HeldOriginalC6CannotProveAndLaterWaitUsesItsCleanup)
{
    auto token = runtime->reserve(rpc::RpcDeadline::after(1s));
    ASSERT_TRUE(token);
    EXPECT_FALSE(owner->quiesceQueries(rpc::RpcDeadline::after(30ms)));
    EXPECT_FALSE(owner->queriesSettled.load());
    token = {};
    EXPECT_TRUE(owner->quiesceQueries(rpc::RpcDeadline::after(300ms)));
    EXPECT_TRUE(owner->queriesSettled.load());
}

std::size_t countOccurrences(std::string const& text, std::string const& needle)
{
    std::size_t count = 0;
    for(auto pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) ++count;
    return count;
}

chronolog::ServiceId serviceOf(thallium::engine& engine, std::string const& protocol, uint16_t providerId)
{
    return chronolog::test::loopbackServiceOf(engine, protocol, providerId);
}

// On ofi+tcp the 300 ms Mercury retry limit ends the post to the closed port.
// The caller returns at the 50 ms attempt deadline before the worker parks.
// The child BulkSendWork must still park the source and log the warning with
// the query id once, then release its permit so Prepare() can finish shutdown.
TEST(PreparedPlaybackPark, WarnsOnceWithQueryIdAfterAttemptDeadlineExpiresOnTcp)
{
    chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::warn, "player_park_warn_test");
    struct ScopedEnv
    {
        char const* name;
        std::optional<std::string> previous;
        ScopedEnv(char const* key, char const* value)
            : name(key)
        {
            if(char const* old = std::getenv(key))
                previous = old;
            setenv(key, value, 1);
        }
        ~ScopedEnv()
        {
            if(previous)
                setenv(name, previous->c_str(), 1);
            else
                unsetenv(name);
        }
    } retryTimeout("NA_OFI_OP_RETRY_TIMEOUT", "300");

    auto generation = std::make_shared<rpc::NativeProcessGeneration>(2);
    auto playerRuntime = std::make_shared<rpc::RpcRuntime>(6);
    chronolog::RpcTimeoutPolicy policy;
    policy.attempt_ms = 50;
    policy.transfer_ms = 5000;
    policy.replay_ms = 5000;
    auto owner = chronolog::PlaybackRpcOwner::Prepare(playerRuntime,
                                                      policy,
                                                      std::make_unique<rpc::NativeMidRuntime>(generation));
    ASSERT_EQ(owner->initialize({"ofi+tcp://127.0.0.1:0", MARGO_SERVER_MODE, 1}), chronolog::CL_SUCCESS);

    // Bind and immediately close a receiver so its loopback TCP port refuses connections.
    chronolog::ServiceId route;
    {
        rpc::NativeMidRuntime closedMid(generation);
        ASSERT_EQ(closedMid.initialize({"ofi+tcp://127.0.0.1:0", MARGO_SERVER_MODE, 1}), chronolog::CL_SUCCESS);
        auto closedEngine = closedMid.engine();
        route = serviceOf(*closedEngine, "ofi+tcp", 59);
        closedMid.finalize();
        closedEngine.reset();
        closedMid.awaitApplicationReferences();
        closedMid.cleanup();
    }

    std::unique_ptr<chronolog::QueryResponseAgent> agent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(owner, route));
    ASSERT_NE(agent, nullptr);

    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{4242});
    auto reservation = playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    ASSERT_TRUE(reservation);
    auto permit = owner->responseSources.acquire();
    ASSERT_TRUE(permit);

    testing::internal::CaptureStdout();
    auto const result = agent->transferOwnedQueryResponse(response,
                                                          std::move(reservation),
                                                          std::move(*permit),
                                                          rpc::RpcDeadline::after(5s));
    // Caller timed out at attempt_ms (50 ms). The forward bound is the
    // replay time left plus transfer_ms and attempt_ms, so the waiter can
    // return before the worker parks and replies.
    EXPECT_EQ(result.status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(result.may_have_dispatched);
    EXPECT_FALSE(result.reply.has_value());

    // Wait for the posted forward to return, park the exposed source, log
    // the warning, and release the responseSources permit.
    auto const until = std::chrono::steady_clock::now() + 12s;
    while(owner->responseSources.used() != 0 && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(5ms);
    std::string const captured = testing::internal::GetCapturedStdout();

    EXPECT_EQ(owner->responseSources.used(), 0u);
    EXPECT_EQ(owner->unsettledSources.size(), 1u);
    EXPECT_GT(owner->unsettledSources.bytes(), 0u);
    EXPECT_EQ(countOccurrences(captured, "query 4242 bulk send ended without a response; retaining"), 1u)
            << "captured stdout:\n"
            << captured;

    agent.reset();
    owner->quiesce();
    owner->retirementReady = true;
    EXPECT_EQ(playerRuntime->drain(rpc::RpcDeadline::after(15s)), chronolog::CL_SUCCESS);
    EXPECT_TRUE(owner->cleanupComplete.load(std::memory_order_acquire));
    EXPECT_TRUE(owner->unsettledSources.released());
    EXPECT_EQ(owner->unsettledSources.size(), 0u);
    EXPECT_EQ(owner->unsettledSources.bytes(), 0u);
    EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
}

// Exercises PlaybackRpcOwner::Prepare()'s production shutdown path
// (margo_finalize_and_wait -> unsettledSources.release -> awaitApplicationReferences
// -> cleanup) with a real parked bulk source, confirming the bulk registration
// is freed before the payload bytes and that ABT retires cleanly.
class PreparedPlaybackShutdown: public testing::TestWithParam<char const*>
{
};

TEST_P(PreparedPlaybackShutdown, ReleasesParkedSourceAfterFinalizeBeforeFreeingBytes)
{
    chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::warn, "player_park_warn_test");
    auto generation = std::make_shared<rpc::NativeProcessGeneration>(2);
    auto playerRuntime = std::make_shared<rpc::RpcRuntime>(6);
    chronolog::RpcTimeoutPolicy policy;
    policy.attempt_ms = 2000;
    policy.transfer_ms = 2000;
    policy.replay_ms = 2000;
    auto owner = chronolog::PlaybackRpcOwner::Prepare(playerRuntime,
                                                      policy,
                                                      std::make_unique<rpc::NativeMidRuntime>(generation));
    ASSERT_EQ(owner->initialize({std::string(GetParam()) + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}),
              chronolog::CL_SUCCESS);

    rpc::NativeMidRuntime readerMid(generation);
    ASSERT_EQ(readerMid.initialize({std::string(GetParam()) + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}),
              chronolog::CL_SUCCESS);
    auto readerEngine = readerMid.engine();
    auto const route = serviceOf(*readerEngine, GetParam(), 61);

    margo_instance_id const playerMid = owner->engine->get_margo_instance();
    unsigned refsBaseline = 0;
    ASSERT_EQ(margo_instance_ref_count(playerMid, &refsBaseline), HG_SUCCESS);

    constexpr std::size_t kPayloadBytes = 256 * 1024;
    std::atomic<bool> bytesDeleted{false};
    std::atomic<bool> deletedBeforeAfterCleanup{false};
    std::atomic<unsigned> refsAtBytesDelete{0};
    auto trackedBytes =
            std::shared_ptr<std::string const>(new std::string(kPayloadBytes, 's'),
                                               [playerMid, &bytesDeleted, &refsAtBytesDelete](std::string const* p)
                                               {
                                                   unsigned refs = 0;
                                                   if(margo_instance_ref_count(playerMid, &refs) == HG_SUCCESS)
                                                       refsAtBytesDelete.store(refs, std::memory_order_release);
                                                   bytesDeleted.store(true, std::memory_order_release);
                                                   delete p;
                                               });

    owner->afterCleanup = [&bytesDeleted, &deletedBeforeAfterCleanup]
    { deletedBeforeAfterCleanup.store(bytesDeleted.load(std::memory_order_acquire), std::memory_order_release); };

    auto permit = owner->responseSources.acquire();
    ASSERT_TRUE(permit);
    auto reservation = playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    ASSERT_TRUE(reservation);
    auto work = std::make_shared<rpc::BulkSendWork<uint64_t>>(
            owner,
            *owner->engine,
            owner->receiveResponse,
            [owner, provider = route.getProviderId()](rpc::RpcDeadline const& deadline)
            { return owner->provisionResponse(provider, deadline); },
            route,
            rpc::BulkPayload(std::move(trackedBytes)),
            std::move(*permit));
    work->parkOn([owner](std::shared_ptr<void> exposed, std::size_t bytes) noexcept
                 { return owner->unsettledSources.keep(std::move(exposed), bytes).kept; });
    auto const result = playerRuntime->invoke<uint64_t>(std::move(reservation), std::move(work));
    EXPECT_EQ(result.status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(result.may_have_dispatched);
    EXPECT_TRUE(result.reply.has_value());

    auto const until = std::chrono::steady_clock::now() + 2s;
    while(owner->responseSources.used() != 0 && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(1ms);
    EXPECT_EQ(owner->responseSources.used(), 0u);
    EXPECT_EQ(owner->unsettledSources.size(), 1u);
    EXPECT_EQ(owner->unsettledSources.bytes(), kPayloadBytes);
    EXPECT_FALSE(bytesDeleted.load(std::memory_order_acquire));

    // Full production shutdown: Prepare() calls margo_finalize_and_wait, then
    // unsettledSources.release(), then engine.reset(), awaitApplicationReferences(),
    // and cleanup().
    owner->quiesce();
    owner->retirementReady = true;
    EXPECT_EQ(playerRuntime->drain(rpc::RpcDeadline::after(5s)), chronolog::CL_SUCCESS);
    EXPECT_TRUE(owner->cleanupComplete.load(std::memory_order_acquire));
    EXPECT_TRUE(bytesDeleted.load(std::memory_order_acquire));
    EXPECT_TRUE(deletedBeforeAfterCleanup.load(std::memory_order_acquire));
    // finalize() increments the MID refcount by 1 while margo_finalize_and_wait
    // releases Margo's own ref (net 0); unsettledSources.release() runs before
    // any other thallium member is reset, so deregistering the bulk handle
    // before freeing bytes drops the count back to refsBaseline.
    EXPECT_EQ(refsAtBytesDelete.load(std::memory_order_acquire), refsBaseline);
    EXPECT_TRUE(owner->unsettledSources.released());

    readerMid.finalize();
    readerEngine.reset();
    readerMid.awaitApplicationReferences();
    readerMid.cleanup();
    auto const snap = generation->snapshot();
    EXPECT_TRUE(snap.complete);
    EXPECT_TRUE(snap.abtUninitialized);
    EXPECT_EQ(snap.finalizedMids, 2u);
    EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
}

// Fast throw logs the park warning once with the query id. A 0-byte answer
// logs no park warning. Shared setup starts one player and one reader.
struct ParkWarnSetup
{
    std::shared_ptr<rpc::NativeProcessGeneration> generation;
    std::shared_ptr<rpc::RpcRuntime> playerRuntime;
    std::shared_ptr<chronolog::PlaybackRpcOwner> owner;
    std::unique_ptr<rpc::NativeMidRuntime> readerMid;
    std::shared_ptr<thallium::engine> readerEngine;

    void start(char const* protocol,
               rpc::ExposedSourceHold::Thresholds thresholds = {},
               chronolog::LogLevel logLevel = chronolog::LogLevel::warn)
    {
        chronolog::chrono_monitor::initialize("console", "", logLevel, "player_park_warn_test");
        generation = std::make_shared<rpc::NativeProcessGeneration>(2);
        playerRuntime = std::make_shared<rpc::RpcRuntime>(6);
        chronolog::RpcTimeoutPolicy policy;
        policy.attempt_ms = 2000;
        policy.transfer_ms = 2000;
        policy.replay_ms = 2000;
        owner = chronolog::PlaybackRpcOwner::Prepare(playerRuntime,
                                                     policy,
                                                     std::make_unique<rpc::NativeMidRuntime>(generation),
                                                     thresholds);
        ASSERT_EQ(owner->initialize({std::string(protocol) + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}),
                  chronolog::CL_SUCCESS);

        readerMid = std::make_unique<rpc::NativeMidRuntime>(generation);
        ASSERT_EQ(readerMid->initialize({std::string(protocol) + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}),
                  chronolog::CL_SUCCESS);
        readerEngine = readerMid->engine();
    }

    void finish()
    {
        owner->quiesce();
        owner->retirementReady = true;
        EXPECT_EQ(playerRuntime->drain(rpc::RpcDeadline::after(5s)), chronolog::CL_SUCCESS);
        finishReader();
        EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
    }

    void finishReader()
    {
        readerMid->finalize();
        readerEngine.reset();
        readerMid->awaitApplicationReferences();
        readerMid->cleanup();
    }
};

TEST_P(PreparedPlaybackShutdown, LogsOnceOnFastPark)
{
    ParkWarnSetup setup;
    setup.start(GetParam());
    ASSERT_NE(setup.readerEngine, nullptr);

    auto const missingRoute = serviceOf(*setup.readerEngine, GetParam(), 62);
    std::unique_ptr<chronolog::QueryResponseAgent> missingAgent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(setup.owner, missingRoute));
    ASSERT_NE(missingAgent, nullptr);
    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{5001});
    auto reservation = setup.playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    auto permit = setup.owner->responseSources.acquire();
    ASSERT_TRUE(reservation && permit);
    testing::internal::CaptureStdout();
    auto const r = missingAgent->transferOwnedQueryResponse(response,
                                                            std::move(reservation),
                                                            std::move(*permit),
                                                            rpc::RpcDeadline::after(5s));
    std::string const captured = testing::internal::GetCapturedStdout();
    EXPECT_EQ(r.status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(r.reply.has_value());
    EXPECT_EQ(setup.owner->unsettledSources.size(), 1u);
    EXPECT_EQ(countOccurrences(captured, "query 5001 bulk send ended without a response; retaining"), 1u) << captured;

    missingAgent.reset();
    setup.finish();
}

TEST_P(PreparedPlaybackShutdown, NeverLogsOnZeroByte)
{
    ParkWarnSetup setup;
    setup.start(GetParam());
    ASSERT_NE(setup.readerEngine, nullptr);

    std::optional<chronolog::test::ZeroByteQueryReceiver> zeroReceiver;
    zeroReceiver.emplace(*setup.readerEngine, 63);
    auto const zeroRoute = serviceOf(*setup.readerEngine, GetParam(), 63);
    std::unique_ptr<chronolog::QueryResponseAgent> zeroAgent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(setup.owner, zeroRoute));
    ASSERT_NE(zeroAgent, nullptr);
    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{5002});
    auto reservation = setup.playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    auto permit = setup.owner->responseSources.acquire();
    ASSERT_TRUE(reservation && permit);
    testing::internal::CaptureStdout();
    auto const r = zeroAgent->transferOwnedQueryResponse(response,
                                                         std::move(reservation),
                                                         std::move(*permit),
                                                         rpc::RpcDeadline::after(5s));
    std::string const captured = testing::internal::GetCapturedStdout();
    EXPECT_EQ(r.status, chronolog::CL_ERR_STORY_CHUNK_EXTRACTION);
    EXPECT_TRUE(r.reply.has_value());
    EXPECT_EQ(*r.reply, 0u);
    EXPECT_EQ(setup.owner->unsettledSources.size(), 0u);
    EXPECT_EQ(countOccurrences(captured, "query 5002"), 0u) << captured;

    zeroAgent.reset();
    setup.owner->quiesce();
    setup.owner->retirementReady = true;
    EXPECT_EQ(setup.playerRuntime->drain(rpc::RpcDeadline::after(5s)), chronolog::CL_SUCCESS);
    setup.readerMid->finalize();
    zeroReceiver.reset();
    setup.readerEngine.reset();
    setup.readerMid->awaitApplicationReferences();
    setup.readerMid->cleanup();
    EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
}
INSTANTIATE_TEST_SUITE_P(Transports, PreparedPlaybackShutdown, testing::Values("ofi+sockets", "ofi+tcp"));

TEST_P(PreparedPlaybackShutdown, LogsOnceWhenParkExceedsThreshold)
{
    ParkWarnSetup setup;
    setup.start(GetParam(), {0, 0}, chronolog::LogLevel::err);
    ASSERT_NE(setup.readerEngine, nullptr);
    auto const route = serviceOf(*setup.readerEngine, GetParam(), 64);
    std::unique_ptr<chronolog::QueryResponseAgent> agent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(setup.owner, route));
    ASSERT_NE(agent, nullptr);

    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{5003});
    auto reservation = setup.playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    auto permit = setup.owner->responseSources.acquire();
    ASSERT_TRUE(reservation && permit);

    testing::internal::CaptureStdout();
    auto const r = agent->transferOwnedQueryResponse(response,
                                                     std::move(reservation),
                                                     std::move(*permit),
                                                     rpc::RpcDeadline::after(5s));
    std::string const captured = testing::internal::GetCapturedStdout();
    EXPECT_EQ(r.status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(r.may_have_dispatched);
    EXPECT_EQ(r.reply, 0u);
    EXPECT_EQ(setup.owner->unsettledSources.size(), 1u);
    EXPECT_GT(setup.owner->unsettledSources.bytes(), 0u);
    auto const prefix = "[QueryResponseTransferAgent] query 5003 bulk send ended without a response; retaining";
    EXPECT_EQ(countOccurrences(captured, prefix), 1u) << captured;
    auto const counts = "held 1/0 entries, " + std::to_string(setup.owner->unsettledSources.bytes()) + "/0 bytes";
    EXPECT_EQ(countOccurrences(captured, counts), 1u) << captured;
    EXPECT_EQ(countOccurrences(captured, "past warning threshold; restart the player to reclaim this memory"), 1u)
            << captured;

    EXPECT_TRUE(rpc::allControlIdle(*setup.playerRuntime, 6, rpc::RpcDeadline::after(2s)));
    EXPECT_EQ(setup.owner->responseSources.used(), 0u);
    agent.reset();
    setup.finish();
}

TEST_P(PreparedPlaybackShutdown, ParkAllocationFailureQuarantinesSlotAndPermit)
{
#ifdef NDEBUG
    GTEST_SKIP() << "the hold growth fault seam is omitted from Release builds";
#else
    ParkWarnSetup setup;
    setup.start(GetParam(), {0, 0});
    ASSERT_NE(setup.readerEngine, nullptr);
    auto const route = serviceOf(*setup.readerEngine, GetParam(), 64);
    std::unique_ptr<chronolog::QueryResponseAgent> agent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(setup.owner, route));
    ASSERT_NE(agent, nullptr);
    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{5004});
    auto reservation = setup.playerRuntime->reserve(rpc::RpcDeadline::after(5s));
    auto permit = setup.owner->responseSources.acquire();
    ASSERT_TRUE(reservation && permit);
    setup.owner->unsettledSources.failNextGrowthForTest = true;

    testing::internal::CaptureStdout();
    auto const r = agent->transferOwnedQueryResponse(response,
                                                     std::move(reservation),
                                                     std::move(*permit),
                                                     rpc::RpcDeadline::after(5s));
    std::string const captured = testing::internal::GetCapturedStdout();
    EXPECT_EQ(r.status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(r.may_have_dispatched);
    EXPECT_FALSE(r.reply.has_value());
    EXPECT_FALSE(setup.owner->unsettledSources.failNextGrowthForTest.load());
    EXPECT_EQ(setup.owner->unsettledSources.size(), 0u);
    EXPECT_EQ(setup.owner->unsettledSources.bytes(), 0u);
    EXPECT_EQ(setup.owner->responseSources.used(), 1u);
    EXPECT_FALSE(rpc::allControlIdle(*setup.playerRuntime, 6, rpc::RpcDeadline::after(50ms)));
    EXPECT_EQ(countOccurrences(captured,
                               "[QueryResponseTransferAgent] query 5004 bulk send ended without a response; "
                               "retained-source hold declined"),
              1u)
            << captured;
    EXPECT_EQ(countOccurrences(captured, "quarantining slot and permit"), 1u) << captured;
    agent.reset();
    setup.finishReader();
#endif
}
} // namespace
