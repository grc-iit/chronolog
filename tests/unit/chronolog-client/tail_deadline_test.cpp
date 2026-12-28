// All native peers here use loopback. For OFI TCP select its local interface
// explicitly when provider defaults choose another NIC: FI_TCP_IFACE=lo.
#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include <RpcDeadline.h>
#include <gtest/gtest.h>
#include <atomic>
using namespace chronolog;
using namespace std::chrono_literals;
namespace
{
using Clock = rpc::RpcDeadline::Clock;
std::atomic<Clock::duration::rep> tick{0};
Clock::time_point fakeNow() noexcept { return Clock::time_point(Clock::duration(tick.load())); }
} // namespace
namespace chronolog::rpc::detail
{
struct RpcDeadlineTestAccess
{
    static RpcDeadline fake()
    {
        auto d = RpcDeadline::fromStart(Clock::time_point{}, 5000ms);
        d.now_ = fakeNow;
        return d;
    }
};
} // namespace chronolog::rpc::detail
TEST(TailPhaseBudget, FourSecondsInSequencesLeavesOneSecondForPayloads)
{
    tick = 0;
    auto deadline = rpc::detail::RpcDeadlineTestAccess::fake();
    EXPECT_EQ(deadline.cappedAttempt(5000ms), 5000ms);
    tick = std::chrono::duration_cast<Clock::duration>(4000ms).count();
    EXPECT_EQ(deadline.cappedAttempt(5000ms), 1000ms);
    tick = std::chrono::duration_cast<Clock::duration>(4000ms + 500us).count();
    EXPECT_EQ(deadline.cappedAttempt(5000ms), 999ms);
    tick = std::chrono::duration_cast<Clock::duration>(4999ms + 500us).count();
    EXPECT_FALSE(deadline.cappedAttempt(5000ms));
    tick = std::chrono::duration_cast<Clock::duration>(5000ms).count();
    EXPECT_FALSE(deadline.cappedAttempt(5000ms));
}
int playbackWhenAdmitted(StoryHandle* handle,
                         size_t n,
                         std::vector<Event>& events,
                         test::PeerState& peer,
                         Clock::duration* elapsed = nullptr)
{
    int result = CL_ERR_RPC_CAPACITY;
    EXPECT_TRUE(test::until(
            [&]
            {
                auto sequences = peer.sequenceCalls.load(), payloads = peer.payloadCalls.load();
                auto started = Clock::now();
                result = handle->playback(n, events);
                auto duration = Clock::now() - started;
                if(result == CL_ERR_RPC_CAPACITY)
                {
                    EXPECT_EQ(sequences, peer.sequenceCalls.load());
                    EXPECT_EQ(payloads, peer.payloadCalls.load());
                    return false;
                }
                if(elapsed)
                    *elapsed = duration;
                return true;
            }));
    return result;
}
class TailDeadline: public ::testing::TestWithParam<char const*>
{
};
TEST_P(TailDeadline, BothPhasesConsumeOnePublicBudget)
{
    test::NativePeer peer(GetParam(), true);
    peer.state().keeperCount = 2;
    peer.portal.RPC_POLICY.tail_ms = 160;
    peer.state().sequenceDelayMs = 110;
    peer.state().payloadDelayMs = 110;
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    std::vector<Event> events;
    Clock::duration elapsed{};
    int status = playbackWhenAdmitted(handle.second, 2, events, peer.state(), &elapsed);
    EXPECT_LT(elapsed, 210ms);
    EXPECT_EQ(CL_ERR_QUERY_TIMED_OUT, status);
    EXPECT_EQ(2u, peer.state().sequenceCalls.load());
    EXPECT_EQ(2u, peer.state().payloadCalls.load());
    EXPECT_TRUE(events.empty());
    auto context = std::weak_ptr<ClientRpcContext>(owner->context());
    owner.reset();
    EXPECT_FALSE(context.expired());
    events.emplace_back(999, 7, 3, "caller-owned sentinel");
    ASSERT_TRUE(peer.until([&] { return peer.state().payloadReplies.load() == 2; }));
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ("caller-owned sentinel", events.front().log_record());
}
// A story with three keepers, read by a client runtime with two slots: each
// phase runs as a wave of two calls and then one, and every keeper's event is
// returned.
TEST_P(TailDeadline, ThreeKeepersAreReadInWavesOfTheFreeSlots)
{
    test::NativePeer peer(GetParam(), true);
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    std::vector<Event> events;
    EXPECT_EQ(CL_SUCCESS, playbackWhenAdmitted(handle.second, 3, events, peer.state()));
    ASSERT_EQ(3u, events.size());
    EXPECT_EQ(3u, peer.state().sequenceCalls.load());
    EXPECT_EQ(3u, peer.state().payloadCalls.load());
    std::vector<std::string> const blocks{encodeEventFields({"", "100", {}, {}}),
                                          {},
                                          encodeEventFields({"", "102", {}, {}})};
    for(size_t i = 0; i < events.size(); ++i)
    {
        EXPECT_EQ((EventSequence{100 + i, 1, 0}), events[i].sequence());
        EXPECT_EQ("tail", events[i].log_record());
        EXPECT_EQ(blocks[i], events[i].fields_block()) << "keeper " << i;
    }
}
TEST_P(TailDeadline, TruncatedPayloadIsPartialAndNotAnEmptyCompleteRead)
{
    test::NativePeer peer(GetParam(), true);
    peer.state().keeperCount = 2;
    peer.state().shortPayloads = true;
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    std::vector<Event> events;
    EXPECT_EQ(CL_ERR_PARTIAL_RESULT, playbackWhenAdmitted(handle.second, 2, events, peer.state()));
    EXPECT_TRUE(events.empty());
}
// The slow keeper's forward is cancelled after 40 ms and returns, so its child
// gives its slot back once it ends: the next read reaches both keepers again.
TEST_P(TailDeadline, FailedSourceReturnsUsablePartialAndGivesItsSlotBack)
{
    test::NativePeer peer(GetParam(), true);
    peer.state().keeperCount = 2;
    peer.state().sequenceDelayMs = 100;
    peer.state().delaySequenceMask = 1;
    peer.portal.RPC_POLICY.tail_ms = 300;
    peer.portal.RPC_POLICY.attempt_ms = 40;
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    std::vector<Event> events;
    EXPECT_EQ(CL_ERR_PARTIAL_RESULT, playbackWhenAdmitted(handle.second, 2, events, peer.state()));
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ(2u, peer.state().sequenceCalls.load());
    EXPECT_EQ(1u, peer.state().payloadCalls.load());
    auto original = events.front().sequence();
    ASSERT_TRUE(peer.until([&] { return peer.state().sequenceReplies.load() == 2; }));
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ(original, events.front().sequence());
    EXPECT_EQ("tail", events.front().log_record());
    std::vector<Event> again;
    EXPECT_EQ(CL_ERR_PARTIAL_RESULT, playbackWhenAdmitted(handle.second, 2, again, peer.state()));
    EXPECT_EQ(1u, again.size());
    EXPECT_EQ(4u, peer.state().sequenceCalls.load());
}
// Both keepers answer after the attempt's 40 ms, so both timed forwards are
// cancelled and return. The read times out, and the two children then give
// their slots back: a second read is sent to both keepers again.
TEST_P(TailDeadline, TwoSourceTimeoutsKeepClassificationBeforeTotalExpiryAndGiveTheirSlotsBack)
{
    test::NativePeer peer(GetParam(), true);
    peer.state().keeperCount = 2;
    peer.state().sequenceDelayMs = 100;
    peer.portal.RPC_POLICY.tail_ms = 300;
    peer.portal.RPC_POLICY.attempt_ms = 40;
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    std::vector<Event> events;
    Clock::duration elapsed{};
    EXPECT_EQ(CL_ERR_QUERY_TIMED_OUT, playbackWhenAdmitted(handle.second, 2, events, peer.state(), &elapsed));
    EXPECT_LT(elapsed, 300ms);
    EXPECT_EQ(2u, peer.state().sequenceCalls.load());
    EXPECT_EQ(0u, peer.state().payloadCalls.load());
    EXPECT_TRUE(events.empty());
    std::fprintf(stderr,
                 "B08 source attempts: elapsed=%lld ms forwards=%u replies=%u\n",
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()),
                 peer.state().sequenceCalls.load(),
                 peer.state().sequenceReplies.load());
    events.emplace_back(999, 7, 3, "caller-owned sentinel");
    ASSERT_TRUE(peer.until([&] { return peer.state().sequenceReplies.load() == 2; }));
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ("caller-owned sentinel", events.front().log_record());
    EXPECT_EQ(CL_ERR_QUERY_TIMED_OUT, playbackWhenAdmitted(handle.second, 2, events, peer.state()));
    EXPECT_EQ(4u, peer.state().sequenceCalls.load());
    EXPECT_EQ(0u, peer.state().payloadCalls.load());
}
TEST_P(TailDeadline, ReleaseAndFinalFacadeDropRetainTailChildAndNeverTouchReturnedOutput)
{
    test::NativePeer peer(GetParam(), true);
    peer.state().keeperCount = 2;
    peer.state().blockSequences = true;
    peer.state().delaySequenceMask = 1;
    peer.portal.RPC_POLICY.tail_ms = 300;
    peer.portal.RPC_POLICY.attempt_ms = 40;
    auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, ClientQueryServiceConf{});
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    auto handle = owner->AcquireStory("tail", "a");
    ASSERT_EQ(CL_SUCCESS, handle.first);
    auto retained = std::weak_ptr<ClientRpcContext>(owner->context());
    auto wrapper = std::make_unique<Client>(peer.portal);
    owner.reset(); // The public Client is the last facade.
    std::vector<Event> events;
    ASSERT_EQ(CL_ERR_PARTIAL_RESULT, playbackWhenAdmitted(handle.second, 2, events, peer.state()));
    ASSERT_EQ(1u, events.size());
    // Retry only definite pre-dispatch capacity refusal while the responsive
    // child retires. The blocked child keeps its native slot throughout.
    int released = CL_ERR_RPC_CAPACITY;
    ASSERT_TRUE(peer.until(
            [&]
            {
                auto forwards = peer.state().releases.load();
                released = wrapper->ReleaseStory("tail", "a");
                if(released == CL_ERR_RPC_CAPACITY)
                {
                    EXPECT_EQ(forwards, peer.state().releases.load());
                    return false;
                }
                return true;
            }));
    ASSERT_EQ(CL_SUCCESS, released);
    ASSERT_EQ(1u, peer.state().releases.load());
    wrapper.reset();
    EXPECT_EQ(1u, peer.state().sequenceReplies.load());
    EXPECT_FALSE(retained.expired());
    events.emplace_back(999, 7, 3, "caller-owned sentinel");
    auto original = events.front().sequence();
    peer.state().blockSequences = false;
    ASSERT_TRUE(peer.until([&] { return peer.state().sequenceReplies.load() == 2; }));
    ASSERT_EQ(2u, events.size());
    EXPECT_EQ(original, events.front().sequence());
    EXPECT_EQ("caller-owned sentinel", events.back().log_record());
    auto context = retained.lock();
    ASSERT_NE(context, nullptr);
    EXPECT_FALSE(context->cleanupComplete.load());
}
INSTANTIATE_TEST_SUITE_P(Transports, TailDeadline, ::testing::Values("ofi+sockets", "ofi+tcp"));
