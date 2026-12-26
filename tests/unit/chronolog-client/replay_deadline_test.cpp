#include "ClientQueryService.h"
#include <gtest/gtest.h>
#include <private/PlaybackSubmitAck.h>
#include <atomic>
#include <future>
#include <thread>
using namespace chronolog;
using namespace std::chrono_literals;
namespace
{
PlaybackQuery query(std::chrono::steady_clock::time_point deadline, Client::EventCallback callback)
{
    return PlaybackQuery(PlaybackQueryId{1}, deadline, 19, "chron", "story", 100, 200, std::move(callback));
}
} // namespace
TEST(ReplayCallbacks, ExpiredAdmissionNeverCallsUserCode)
{
    unsigned calls = 0;
    auto state = query(std::chrono::steady_clock::now() - 1ms, [&](Event const&) { ++calls; });
    EXPECT_FALSE(state.beginCallback());
    state.closeCallbacks();
    EXPECT_FALSE(state.callback);
    EXPECT_EQ(0u, calls);
}
TEST(ReplayCallbacks, CloseWaitsForActiveCallbackThenReleasesItsCapture)
{
    auto captured = std::make_shared<int>(1);
    std::weak_ptr<int> observed = captured;
    auto state = query(std::chrono::steady_clock::now() + 5s, [captured = std::move(captured)](Event const&) {});
    ASSERT_TRUE(state.beginCallback());
    auto closing = std::async(std::launch::async, [&] { state.closeCallbacks(); });
    while(!(state.callbackState.load() & PlaybackQuery::CallbackClosed)) std::this_thread::yield();
    EXPECT_FALSE(state.beginCallback());
    EXPECT_EQ(std::future_status::timeout, closing.wait_for(10ms));
    EXPECT_FALSE(observed.expired());
    state.endCallback();
    closing.get();
    EXPECT_TRUE(observed.expired());
    EXPECT_FALSE(state.callback);
    EXPECT_FALSE(state.beginCallback());
}

TEST(PlaybackSubmitAck, MapsAcceptedQueriesAndReservedRefusals)
{
    using namespace chronolog;
    EXPECT_EQ(playbackSubmitStatus(7, 7), CL_SUCCESS);
    EXPECT_EQ(playbackSubmitStatus(kPlaybackAtCapacity, 7), CL_ERR_RPC_CAPACITY);
    EXPECT_EQ(playbackSubmitStatus(kPlaybackInvalidArgument, 7), CL_ERR_INVALID_ARG);
    EXPECT_GT(kPlaybackAtCapacity, uint32_t{INT32_MAX});
    EXPECT_GT(kPlaybackInvalidArgument, uint32_t{INT32_MAX});
    EXPECT_EQ(playbackSubmitStatus(kPlaybackNotServing, 7), CL_ERR_NO_PLAYERS);
    EXPECT_EQ(playbackSubmitStatus(8, 7), CL_ERR_NO_PLAYERS);
    EXPECT_EQ(playbackSubmitStatus(UINT32_MAX, 7), CL_ERR_NO_PLAYERS);
}
