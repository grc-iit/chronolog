#include <gtest/gtest.h>
#include <private/StopRounds.h>
#include <chrono>
namespace
{
namespace rpc = chronolog::rpc;
using namespace std::chrono_literals;
using Begin = rpc::StopRounds::Begin;
// The test's own clock: no case sleeps.
struct StopRoundsTest: testing::Test
{
    rpc::StopRounds rounds;
    rpc::StopRounds::Clock::time_point now{1h};
    Begin look(sig_atomic_t signals) { return rounds.next(now, signals); }
    // The time until the next round begins after the last one failed.
    std::chrono::milliseconds pause(sig_atomic_t signals, Begin expected = Begin::Round)
    {
        auto const failed = now;
        for(; now - failed < 1min; now += 1ms)
        {
            auto begin = look(signals);
            if(begin == Begin::Wait)
                continue;
            EXPECT_EQ(expected, begin);
            break;
        }
        return std::chrono::duration_cast<std::chrono::milliseconds>(now - failed);
    }
};
} // namespace

// A failed startup enters the stop loop with no signal at all.
TEST_F(StopRoundsTest, TheFirstLookBeginsAnAttemptWithoutASignal)
{
    EXPECT_EQ(Begin::Attempt, look(0));
    EXPECT_EQ(1u, rounds.round());
}

TEST_F(StopRoundsTest, ARoundThatUsedItsTimeIsFollowedAfterTheShortPause)
{
    ASSERT_EQ(Begin::Attempt, look(1));
    for(unsigned round = 2; round != 12; ++round)
    {
        now += 30s;
        rounds.failed(now, true);
        EXPECT_EQ(100ms, pause(1));
        EXPECT_EQ(round, rounds.round());
    }
}

// A round that fails at once must not spin.
TEST_F(StopRoundsTest, RoundsThatFailEarlyAreSpacedOutUpToFiveSeconds)
{
    ASSERT_EQ(Begin::Attempt, look(1));
    for(auto expected: {100ms, 200ms, 400ms, 800ms, 1600ms, 3200ms, 5000ms, 5000ms})
    {
        rounds.failed(now, false);
        EXPECT_EQ(expected, pause(1));
    }
    // A round that waited its whole time shows progress or a slow peer, so the
    // pauses start again.
    rounds.failed(now, true);
    EXPECT_EQ(100ms, pause(1));
    rounds.failed(now, false);
    EXPECT_EQ(100ms, pause(1));
}

TEST_F(StopRoundsTest, ANewSignalBeginsANewAttemptAtOnce)
{
    ASSERT_EQ(Begin::Attempt, look(1));
    for(int i = 0; i != 8; ++i)
    {
        rounds.failed(now, false);
        pause(1);
    }
    rounds.failed(now, false);
    EXPECT_EQ(Begin::Wait, look(1));
    EXPECT_EQ(Begin::Attempt, look(2));
    EXPECT_EQ(1u, rounds.round());
    rounds.failed(now, false);
    EXPECT_EQ(100ms, pause(2));
}

// Signals that came during a round begin one attempt together.
TEST_F(StopRoundsTest, SignalsDuringARoundBeginOneAttempt)
{
    ASSERT_EQ(Begin::Attempt, look(1));
    rounds.failed(now, true);
    EXPECT_EQ(Begin::Attempt, look(3));
    rounds.failed(now, true);
    EXPECT_EQ(100ms, pause(3));
}

TEST_F(StopRoundsTest, LogsTheFirstFailureOfAnAttemptAndThenOncePerMinute)
{
    ASSERT_EQ(Begin::Attempt, look(1));
    EXPECT_TRUE(rounds.failed(now, false));
    auto const first = now;
    unsigned lines = 0;
    while(now - first < 10min)
    {
        pause(1);
        lines += rounds.failed(now, false);
    }
    EXPECT_GE(lines, 9u);
    EXPECT_LE(lines, 10u);
    EXPECT_EQ(Begin::Attempt, look(2));
    EXPECT_TRUE(rounds.failed(now, false));
}
