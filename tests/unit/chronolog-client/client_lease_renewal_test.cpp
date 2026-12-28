// The client library's lease renewal: one thread per connected client sends
// RenewAcquisitions to the Visor every third of the lease, on a runtime of its
// own. The Visor here is the child native peer over ofi+tcp on 127.0.0.1
// (FI_TCP_IFACE=lo), which counts the renewals and can fail them, delay them,
// or answer that the client holds none of the stories it named.
#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include "StorytellerClient.h"
#include <gtest/gtest.h>
#include <chrono>
#include <future>
#include <thread>
using namespace chronolog;
using namespace std::chrono_literals;
namespace chronolog
{
struct RpcPolicyContextTestAccess
{
    static std::unique_lock<std::mutex> holdPolicy(RpcPolicyContext& context)
    {
        return std::unique_lock<std::mutex>(context.state_->mutex);
    }
};
} // namespace chronolog
namespace
{
using Clock = std::chrono::steady_clock;
Clock::time_point renewedAt(test::PeerState const& state, unsigned index)
{
    return Clock::time_point(Clock::duration(state.renewalTimesNs[index].load()));
}
// The Connect or AcquireStory just before can still hold one of the Client's
// two RPC slots. A write refused for capacity sent nothing, so it is tried
// again.
int logWhenAdmitted(StoryHandle* handle, std::string const& record)
{
    int result = CL_ERR_RPC_CAPACITY;
    test::until(
            [&]
            {
                uint64_t event_time = 0;
                result = handle->log_event(record, LogEventOptions{}, event_time);
                return result != CL_ERR_RPC_CAPACITY;
            });
    return result;
}
} // namespace
class ClientLease: public ::testing::Test
{
protected:
    void SetUp() override
    {
        peer = std::make_unique<test::NativePeer>("ofi+tcp", true);
        state().keeperCount = 1;
    }
    void connect(uint32_t leaseSecs, ClientMode mode = WRITER_MODE)
    {
        state().leaseSecs = leaseSecs;
        owner = ChronologClientImpl::GetClientImplInstance(peer->portal, mode, ClientQueryServiceConf{});
        ASSERT_EQ(CL_SUCCESS, owner->Connect());
    }
    StoryHandle* acquire(std::string const& story)
    {
        auto acquired = owner->AcquireStory("chron", story);
        EXPECT_EQ(CL_SUCCESS, acquired.first);
        return acquired.second;
    }
    // Waits for the renewal after the n-th one seen so far.
    bool renewalsReach(unsigned count)
    {
        auto end = Clock::now() + 10s;
        while(state().renewals.load() < count)
        {
            if(Clock::now() >= end)
                return false;
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }
    test::PeerState& state() { return peer->state(); }
    std::unique_ptr<test::NativePeer> peer;
    std::shared_ptr<ChronologClientImpl> owner;
};
// Connect answers a 3 s lease, so the client renews every second from Connect
// on, holding nothing. An acquire answering 6 s does not lengthen the
// interval: the client keeps the shortest lease it was given. The renewal
// lists the story it holds.
TEST_F(ClientLease, RenewsEveryThirdOfTheLease)
{
    // The thread starts inside Connect: the first renewal comes at least
    // 800 ms after Connect was called, and at most 1500 ms after it returned.
    auto called = Clock::now();
    connect(3);
    auto returned = Clock::now();
    ASSERT_TRUE(renewalsReach(1));
    EXPECT_EQ(0u, state().lastRenewalSize.load());
    auto first = renewedAt(state(), 0);
    EXPECT_GT(first - called, 800ms);
    EXPECT_LT(first - returned, 1500ms);
    state().leaseSecs = 6;
    ASSERT_NE(nullptr, acquire("a"));
    ASSERT_TRUE(renewalsReach(3));
    auto gap = renewedAt(state(), 2) - renewedAt(state(), 1);
    EXPECT_GT(gap, 800ms);
    EXPECT_LT(gap, 1500ms);
    EXPECT_EQ(1u, state().lastRenewalSize.load());
    EXPECT_EQ(1u, state().lastRenewalStory.load()); // the peer's id of story "a"
    EXPECT_EQ(CL_SUCCESS, owner->ReleaseStory("chron", "a"));
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// Connect answers the default 300 s lease; an acquire answering 3 s brings
// the renewals down to one a second. A Visor restarted with a shorter lease
// is learned the same way, from the next acquire's answer.
TEST_F(ClientLease, AcquireAnsweringAShorterLeaseShortensTheInterval)
{
    connect(300);
    state().leaseSecs = 3;
    auto acquired = Clock::now();
    ASSERT_NE(nullptr, acquire("a"));
    ASSERT_TRUE(renewalsReach(2));
    EXPECT_LT(renewedAt(state(), 0) - acquired, 1500ms);
    EXPECT_LT(renewedAt(state(), 1) - renewedAt(state(), 0), 1500ms);
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// Renewals the Visor refuses, or does not answer within the control budget,
// change nothing: writes go on succeeding, and the client keeps renewing.
TEST_F(ClientLease, FailedRenewalKeepsWriting)
{
    peer->portal.RPC_POLICY.control_ms = 500;
    connect(3);
    auto handle = acquire("a");
    ASSERT_NE(nullptr, handle);
    state().renewalStatus = CL_ERR_SHUTDOWN_INCOMPLETE;
    state().renewNotHeld = true; // ignored: the answer is a failure
    ASSERT_TRUE(renewalsReach(1));
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(handle, "after a refused renewal"));
    state().renewalStatus = CL_SUCCESS;
    state().renewNotHeld = false;
    state().renewalDelayMs = 1500; // past control_ms
    auto before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(handle, "while a renewal is unanswered"));
    state().renewalDelayMs = 0;
    before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(handle, "after an unanswered renewal"));
    EXPECT_EQ(3u, state().records.load());
    // The late answer goes out while the client is still up; one sent after
    // the client finalized can keep the peer from finishing.
    ASSERT_TRUE(test::until([&] { return state().renewalReplies.load() == state().renewals.load(); }));
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// The Visor answers that the client no longer holds the story: its next write
// gets CL_ERR_NOT_ACQUIRED and sends nothing, the story is left out of the
// next renewal, and the handle still releases with CL_SUCCESS, answered
// locally. A new acquire asks the Visor again and gives a working handle.
TEST_F(ClientLease, NotHeldStoryReturnsNotAcquired)
{
    connect(3);
    auto handle = acquire("a");
    ASSERT_NE(nullptr, handle);
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(handle, "held"));
    state().renewNotHeld = true;
    int status = CL_SUCCESS;
    ASSERT_TRUE(test::until(
            [&]
            {
                uint64_t event_time = 0;
                status = handle->log_event("lost", LogEventOptions{}, event_time);
                return status == CL_ERR_NOT_ACQUIRED;
            }))
            << status;
    state().renewNotHeld = false;
    uint64_t event_time = 0;
    LogEventOptions durable;
    durable.durability = Durability::Durable;
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, handle->log_event("lost durable", durable, event_time));
    EXPECT_EQ(0u, state().durableCalls.load());
    auto before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    EXPECT_EQ(0u, state().lastRenewalSize.load());
    auto acquires = state().acquisitions.load();
    auto releases = state().releases.load();
    EXPECT_EQ(CL_SUCCESS, owner->ReleaseStory("chron", "a"));
    EXPECT_EQ(releases, state().releases.load());
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, owner->ReleaseStory("chron", "a"));
    auto again = acquire("a");
    ASSERT_NE(nullptr, again);
    EXPECT_EQ(acquires + 1, state().acquisitions.load());
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(again, "held again"));
    EXPECT_EQ(CL_SUCCESS, owner->ReleaseStory("chron", "a"));
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// The Visor let a story go and another client destroyed it. The client's next
// AcquireExistingStory asks the Visor and gets CL_ERR_NOT_EXIST: the client has
// no handle and no reader entry of the story any more. The old pointer refuses
// writes, and a replay and a release answer "not acquired" without an RPC.
TEST_F(ClientLease, NotHeldStoryThatIsGoneLeavesNoHandleOrReader)
{
    state().replayEnabled = true;
    connect(3, READER_MODE);
    auto existing = owner->AcquireExistingStory("chron", "a");
    ASSERT_EQ(CL_SUCCESS, existing.first);
    auto old = existing.second;
    ASSERT_NE(nullptr, old);
    state().renewNotHeld = true;
    ASSERT_TRUE(test::until(
            [&]
            {
                uint64_t event_time = 0;
                return old->log_event("lost", LogEventOptions{}, event_time) == CL_ERR_NOT_ACQUIRED;
            }));
    state().renewNotHeld = false;
    state().acquireStatus = CL_ERR_NOT_EXIST;
    auto gone = owner->AcquireExistingStory("chron", "a");
    EXPECT_EQ(CL_ERR_NOT_EXIST, gone.first);
    EXPECT_EQ(nullptr, gone.second);
    EXPECT_EQ(2u, state().existingAcquisitions.load());
    EXPECT_EQ(nullptr, owner->context()->storyteller->findStoryHandle("chron", "a"));
    std::vector<Event> events;
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, owner->replay_story("chron", "a", 1, 2, EventPredicate{}, events));
    EXPECT_EQ(0u, state().replayCalls.load());
    uint64_t event_time = 0;
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, old->log_event("old pointer", LogEventOptions{}, event_time));
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, owner->ReleaseStory("chron", "a"));
    EXPECT_EQ(0u, state().releases.load());
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// A story found not held and acquired again gets a new handle. The old
// pointer stays allocated, so the application may still call it: its writes
// return CL_ERR_NOT_ACQUIRED. A confirmed release of the story frees both
// handles. When the new acquire is left unconfirmed, the old one is freed by
// the retried release the Visor confirms, or else by the confirmed
// Disconnect.
TEST_F(ClientLease, OldHandleStaysValidAfterReacquire)
{
    connect(3);
    auto old = acquire("a");
    ASSERT_NE(nullptr, old);
    state().renewNotHeld = true;
    ASSERT_TRUE(test::until(
            [&]
            {
                uint64_t event_time = 0;
                return old->log_event("lost", LogEventOptions{}, event_time) == CL_ERR_NOT_ACQUIRED;
            }));
    state().renewNotHeld = false;
    auto storyteller = owner->context()->storyteller.get();
    auto fresh = acquire("a");
    ASSERT_NE(nullptr, fresh);
    ASSERT_NE(old, fresh);
    EXPECT_EQ(2u, storyteller->retainedHandleCount());
    uint64_t event_time = 0;
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, old->log_event("old pointer", LogEventOptions{}, event_time));
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(fresh, "new handle"));
    EXPECT_EQ(CL_ERR_NOT_ACQUIRED, old->log_event("old pointer again", LogEventOptions{}, event_time));
    EXPECT_EQ(2u, storyteller->retainedHandleCount());
    // Neither pointer is used after this release.
    EXPECT_EQ(CL_SUCCESS, owner->ReleaseStory("chron", "a"));
    EXPECT_TRUE(test::until([&] { return storyteller->retainedHandleCount() == 0; }));
    // Lost again and acquired again, then the acquire of the new handle is
    // left unconfirmed: the story has only the old, parked handle.
    auto loseAndLeaveUnconfirmed = [&]
    {
        auto lost = acquire("a");
        ASSERT_NE(nullptr, lost);
        state().renewNotHeld = true;
        ASSERT_TRUE(test::until(
                [&]
                {
                    uint64_t lost_time = 0;
                    return lost->log_event("lost", LogEventOptions{}, lost_time) == CL_ERR_NOT_ACQUIRED;
                }));
        state().renewNotHeld = false;
        state().acquireStatus = CL_ERR_RPC_CAPACITY;
        EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, owner->AcquireStory("chron", "a").first);
        state().acquireStatus = CL_SUCCESS;
        EXPECT_EQ(1u, storyteller->retainedHandleCount());
        EXPECT_EQ(CL_ERR_NOT_ACQUIRED, lost->log_event("parked", LogEventOptions{}, event_time));
    };
    // The retried release is sent to the Visor; its CL_SUCCESS frees the
    // parked handle.
    ASSERT_NO_FATAL_FAILURE(loseAndLeaveUnconfirmed());
    auto releases = state().releases.load();
    EXPECT_EQ(CL_SUCCESS, owner->ReleaseStory("chron", "a"));
    EXPECT_EQ(releases + 1, state().releases.load());
    EXPECT_TRUE(test::until([&] { return storyteller->retainedHandleCount() == 0; }));
    // Without that release, only the Disconnect frees it.
    ASSERT_NO_FATAL_FAILURE(loseAndLeaveUnconfirmed());
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
    EXPECT_TRUE(test::until([&] { return storyteller->retainedHandleCount() == 0; }));
}
// The Visor has no record of the client, as after its lease expired: the
// renewal answers CL_ERR_NO_CONNECTION and the held story's writes get
// CL_ERR_NOT_ACQUIRED. A Disconnect is sent to the Visor, which answers
// CL_SUCCESS, and a Connect after it registers the client again, with
// renewals and a working handle.
TEST_F(ClientLease, ReconnectsAfterTheVisorForgotTheClient)
{
    connect(3);
    auto handle = acquire("a");
    ASSERT_NE(nullptr, handle);
    state().renewNotHeld = true;
    state().renewalStatus = CL_ERR_NO_CONNECTION;
    ASSERT_TRUE(test::until(
            [&]
            {
                uint64_t event_time = 0;
                return handle->log_event("lost", LogEventOptions{}, event_time) == CL_ERR_NOT_ACQUIRED;
            }));
    ASSERT_EQ(CL_SUCCESS, owner->Disconnect());
    EXPECT_EQ(1u, state().disconnects.load());
    state().renewNotHeld = false;
    state().renewalStatus = CL_SUCCESS;
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    EXPECT_EQ(2u, state().connects.load());
    EXPECT_TRUE(owner->context()->renewalRunning());
    auto again = acquire("a");
    ASSERT_NE(nullptr, again);
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(again, "registered again"));
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// A confirmed Disconnect stops the renewal thread: no renewal is sent after
// it. A new Connect starts it again.
TEST_F(ClientLease, ThreadStopsOnDisconnect)
{
    connect(3);
    ASSERT_TRUE(renewalsReach(1));
    EXPECT_TRUE(owner->context()->renewalRunning());
    ASSERT_EQ(CL_SUCCESS, owner->Disconnect());
    EXPECT_FALSE(owner->context()->renewalRunning());
    // A renewal sent just before the Disconnect may reach the peer after it;
    // let it arrive and be answered before counting.
    std::this_thread::sleep_for(300ms);
    ASSERT_TRUE(test::until([&] { return state().renewalReplies.load() == state().renewals.load(); }));
    auto after = state().renewals.load();
    std::this_thread::sleep_for(2500ms);
    EXPECT_EQ(after, state().renewals.load());
    ASSERT_EQ(CL_SUCCESS, owner->Connect());
    EXPECT_TRUE(owner->context()->renewalRunning());
    ASSERT_TRUE(renewalsReach(after + 1));
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// Two writes the keeper does not answer hold both slots of the Client's
// runtime. A renewal still goes out, on its own runtime, and both writes
// succeed once the keeper answers. Before reaching the keeper, a write may
// get CL_ERR_RPC_CAPACITY from the other write and be tried again.
TEST_F(ClientLease, RenewalDoesNotTakeAWriteSlot)
{
    // Long enough that a write waiting for a slot on a loaded host does not
    // expire before both are with the keeper.
    peer->portal.RPC_POLICY.append_ms = 20000;
    connect(3);
    auto handle = acquire("a");
    ASSERT_NE(nullptr, handle);
    // Let the acquire's slot come back before the writes take both.
    EXPECT_EQ(CL_SUCCESS, logWhenAdmitted(handle, "first"));
    state().blockRecords = true;
    auto records = state().records.load();
    // Two writes starting together can find the RPC policy busy and get
    // CL_ERR_RPC_CAPACITY with nothing sent; such a write is tried again.
    auto write = [handle] { return logWhenAdmitted(handle, "blocked"); };
    auto one = std::async(std::launch::async, write);
    auto two = std::async(std::launch::async, write);
    auto end = Clock::now() + 15s;
    while(state().records.load() < records + 2 && Clock::now() < end) std::this_thread::sleep_for(1ms);
    ASSERT_EQ(records + 2, state().records.load());
    auto before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    state().blockRecords = false;
    EXPECT_EQ(CL_SUCCESS, one.get());
    EXPECT_EQ(CL_SUCCESS, two.get());
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// A renewal does not take the Client's RPC policy lock, which writes and
// control calls only try: with it held, renewals still go out. A renewal
// holding it could get a write CL_ERR_RPC_CAPACITY with nothing sent.
TEST_F(ClientLease, RenewalDoesNotTakeThePolicyLock)
{
    connect(3);
    auto context = owner->context();
    auto before = state().renewals.load();
    {
        auto lock = RpcPolicyContextTestAccess::holdPolicy(*context->policy);
        ASSERT_TRUE(renewalsReach(before + 2));
    }
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// An acquire answered CL_ERR_OUTCOME_UNCONFIRMED left no handle: the story is
// not renewed. Once an acquire is confirmed, it is.
TEST_F(ClientLease, UnconfirmedAcquireIsNotRenewed)
{
    connect(3);
    state().acquireStatus = CL_ERR_RPC_CAPACITY;
    auto unconfirmed = owner->AcquireStory("chron", "a");
    ASSERT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, unconfirmed.first);
    ASSERT_EQ(nullptr, unconfirmed.second);
    auto before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    EXPECT_EQ(0u, state().lastRenewalSize.load());
    state().acquireStatus = CL_SUCCESS;
    ASSERT_NE(nullptr, acquire("a"));
    before = state().renewals.load();
    ASSERT_TRUE(renewalsReach(before + 1));
    EXPECT_EQ(1u, state().lastRenewalSize.load());
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
// The renewal thread never takes the metadata lock: with it held, and an
// acquire left unconfirmed, renewals still go out on time.
TEST_F(ClientLease, RenewalDoesNotWaitOnMetadataOperationState)
{
    connect(3);
    ASSERT_NE(nullptr, acquire("a"));
    state().acquireStatus = CL_ERR_RPC_CAPACITY;
    ASSERT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, owner->AcquireStory("chron", "b").first);
    state().acquireStatus = CL_SUCCESS;
    auto context = owner->context();
    auto before = state().renewals.load();
    {
        std::lock_guard<std::timed_mutex> lock(context->metadataMutex);
        ASSERT_TRUE(renewalsReach(before + 2));
        EXPECT_EQ(1u, state().lastRenewalSize.load());
    }
    EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
}
