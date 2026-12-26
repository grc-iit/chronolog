// Client::TailStory against a fake player, and StoryTail against a fake
// TailStory. TailStory fills TailInfo from the reply's status, next, frontier
// and holding_back and ignores complete and complete_through. A missing reply
// leaves next at the caller's position. StoryTail returns at once when a call
// has events, calls again at once only when next moved past that call and is
// still below the frontier, and waits one poll on a stall (next unchanged),
// including when the frontier stays above that position.
// For OFI TCP select its local interface explicitly: FI_TCP_IFACE=lo.
#include "ClientNativePeer.h"
#include "ClientQueryService.h"
#include "ChronologClientImpl.h"
#include "StoryTail.h"
#include <EventPredicate.h>
#include <cereal/types/string.hpp>
#include <cereal/types/tuple.hpp>
#include <cereal/types/vector.hpp>
#include <private/RpcBulkSerialization.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace chronolog;

namespace chronolog
{
struct ClientQueryServiceTestAccess
{
    // Only the test thread inserts or erases a query while the clock is in use.
    static bool consuming(ClientQueryService const& service)
    {
        return std::any_of(service.activeQueryMap.begin(),
                           service.activeQueryMap.end(),
                           [](auto const& record) { return record.second->phase.load() == PlaybackQuery::Consuming; });
    }
};

struct StoryTailTestAccess
{
    static std::unique_ptr<StoryTail>
    open(StoryTail::TailCall call, TailPosition position, std::size_t max_events, std::chrono::milliseconds poll)
    {
        return std::unique_ptr<StoryTail>(new StoryTail(std::move(call), position, max_events, poll));
    }
};
} // namespace chronolog

namespace chronolog::rpc::detail
{
struct RpcDeadlineTestAccess
{
    static RpcDeadline expireWhenClaimed(ClientQueryService& service)
    {
        reader = &service;
        expiredAfterClaim = false;
        auto deadline = RpcDeadline::after(std::chrono::seconds(5));
        deadline.now_ = []() noexcept
        {
            if(reader && ClientQueryServiceTestAccess::consuming(*reader))
            {
                expiredAfterClaim = true;
                return RpcDeadline::Clock::time_point::max();
            }
            return RpcDeadline::Clock::now();
        };
        return deadline;
    }

    inline static thread_local ClientQueryService* reader = nullptr;
    inline static thread_local bool expiredAfterClaim = false;
};
} // namespace chronolog::rpc::detail

namespace
{

void setHoldingBack(test::PeerState& state, std::vector<HoldingBack> const& entries)
{
    unsigned const count = static_cast<unsigned>(std::min<std::size_t>(entries.size(), 8u));
    for(unsigned i = 0; i < count; ++i)
    {
        std::memset(state.replayHoldingBack[i].keeper, 0, sizeof(state.replayHoldingBack[i].keeper));
        std::strncpy(state.replayHoldingBack[i].keeper,
                     entries[i].keeper.c_str(),
                     sizeof(state.replayHoldingBack[i].keeper) - 1);
        state.replayHoldingBack[i].reason = static_cast<uint8_t>(entries[i].reason);
    }
    state.replayHoldingBackCount.store(count);
}

void setTailNext(test::PeerState& state, TailPosition const& next)
{
    state.tailNextTime = next.time;
    state.tailNextHasId = next.has_id;
    state.tailNextClient = next.client_id;
    state.tailNextIndex = next.index;
}

TailInfo staleInfo()
{
    TailInfo info;
    info.status = CL_SUCCESS;
    info.next = TailPosition::FromTime(999999);
    info.frontier = 999999;
    info.holding_back.push_back(HoldingBack{"stale-keeper", HoldingBackReason::CLAIM});
    return info;
}

uint16_t pickFreeLoopbackPort()
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if(fd < 0)
        return 23095;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    uint16_t port = 23095;
    if(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0)
    {
        socklen_t len = sizeof(addr);
        if(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0)
            port = ntohs(addr.sin_port);
    }
    ::close(fd);
    return port;
}

class TailStoryClient: public ::testing::TestWithParam<char const*>
{
protected:
    void SetUp() override
    {
        peer = std::make_unique<test::NativePeer>(GetParam(), true);
        peer->state().keeperCount = 1;
        peer->state().replayEnabled = true;
    }

    void TearDown() override
    {
        state().tailHoldResponse = false;
        if(client && connected)
        {
            EXPECT_EQ(CL_SUCCESS, client->Disconnect());
        }
        client.reset();
        peer.reset();
        if(context)
        {
            EXPECT_TRUE(test::until([&] { return context->cleanupComplete.load(); }));
        }
    }

    void createReaderClient(uint64_t replay_ms = 5000)
    {
        ClientPortalServiceConf portal = peer->portal;
        portal.RPC_POLICY.replay_ms = replay_ms;
        portal.RPC_POLICY.attempt_ms = 2000;
        ClientQueryServiceConf query{GetParam(), "127.0.0.1", pickFreeLoopbackPort(), 75};
        auto facade = ChronologClientImpl::GetClientImplInstance(portal, READER_MODE, query);
        context = facade->context();
        client = std::make_unique<Client>(portal, query);
    }

    void connectAndAcquire()
    {
        ASSERT_EQ(CL_SUCCESS, client->Connect());
        connected = true;
        auto acquired = client->AcquireStory("chron", "a");
        ASSERT_EQ(CL_SUCCESS, acquired.first);
        ASSERT_NE(nullptr, acquired.second);
    }

    int readWhenAdmitted(std::function<int()> const& read)
    {
        int status = CL_ERR_RPC_CAPACITY;
        EXPECT_TRUE(test::until([&] { return (status = read()) != CL_ERR_RPC_CAPACITY; }));
        return status;
    }

    test::PeerState& state() { return peer->state(); }

    std::unique_ptr<test::NativePeer> peer;
    std::shared_ptr<ClientRpcContext> context;
    std::unique_ptr<Client> client;
    bool connected = false;
};

TEST_P(TailStoryClient, FillsTailInfoFromReplyAndIgnoresComplete)
{
    createReaderClient();
    connectAndAcquire();

    std::vector<HoldingBack> const expected_hb{
            {"ServiceId{ofi+tcp:127.0.0.1:6666:21}", HoldingBackReason::CLAIM},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:22}", HoldingBackReason::TRUNCATED},
    };
    auto const next = TailPosition::After(Event(151, 1, 1));
    state().replayComplete = false;
    state().replayCompleteThrough = 42;
    state().tailEventCount = 2;
    state().tailStatus = CL_SUCCESS;
    state().tailFrontier = 9000;
    setTailNext(state(), next);
    setHoldingBack(state(), expected_hb);

    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    auto const after = TailPosition::FromTime(100);
    int const status = client->TailStory("chron", "a", after, 64, events, info);

    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_EQ(info.next, next);
    EXPECT_TRUE(info.next.has_id);
    EXPECT_EQ(info.frontier, 9000u);
    ASSERT_EQ(info.holding_back.size(), expected_hb.size());
    for(std::size_t i = 0; i < expected_hb.size(); ++i)
    {
        EXPECT_EQ(info.holding_back[i].keeper, expected_hb[i].keeper);
        EXPECT_EQ(info.holding_back[i].reason, expected_hb[i].reason);
    }
    ASSERT_EQ(events.size(), 2u);
    EXPECT_EQ(events[0].time(), 150u);
    EXPECT_EQ(events[0].log_record(), "ev-0");
    EXPECT_EQ(events[1].time(), 151u);
    EXPECT_EQ(events[1].log_record(), "ev-1");
    EXPECT_EQ(state().tailCalls.load(), 1u);
    EXPECT_EQ(state().tailMaxEvents.load(), 64u);
    EXPECT_EQ(state().tailAfterTime.load(), after.time);
    EXPECT_FALSE(state().tailAfterHasId.load());

    // A replay of the same story still uses story_playback_request.
    state().replayComplete = true;
    state().replayCompleteThrough = 800;
    state().replayEventCount = 1;
    state().replayHoldingBackCount = 0;
    std::vector<Event> replayed;
    EXPECT_EQ(client->ReplayStory("chron", "a", 100, 1000, replayed), CL_SUCCESS);
    ASSERT_EQ(replayed.size(), 1u);
    EXPECT_EQ(replayed[0].log_record(), "ev-0");
    EXPECT_EQ(state().replayCalls.load(), 1u);
    EXPECT_EQ(state().tailCalls.load(), 1u);
}

TEST_P(TailStoryClient, DeadlineAfterClaimLeavesCallerOutputUntouched)
{
    createReaderClient();
    connectAndAcquire();

    auto const after = TailPosition::FromTime(100);
    setTailNext(state(), TailPosition::After(Event(150, 1, 0)));
    state().tailFrontier = 9000;
    state().tailEventCount = 1;
    state().tailStatus = CL_SUCCESS;
    setHoldingBack(state(), {{"keeper-7", HoldingBackReason::CLAIM}});

    ASSERT_NE(context->reader, nullptr);
    auto lease = context->acquireNative();
    ASSERT_TRUE(lease);
    auto policy = context->policy->tryAcquire();
    ASSERT_TRUE(policy);
    auto entry = std::make_shared<ReplayEntry>(std::move(*lease), std::move(*policy));
    auto deadline = rpc::detail::RpcDeadlineTestAccess::expireWhenClaimed(*context->reader);
    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    int const status =
            context->reader->tail_story("chron", "a", after, 64, {}, events, info, deadline, std::move(entry));
    rpc::detail::RpcDeadlineTestAccess::reader = nullptr;

    EXPECT_TRUE(rpc::detail::RpcDeadlineTestAccess::expiredAfterClaim);
    EXPECT_EQ(CL_ERR_QUERY_TIMED_OUT, status);
    EXPECT_EQ(CL_ERR_QUERY_TIMED_OUT, info.status);
    EXPECT_EQ(after, info.next);
    EXPECT_EQ(0u, info.frontier);
    EXPECT_TRUE(info.holding_back.empty());
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ("stale", events.front().log_record());
    EXPECT_EQ(1u, state().tailCalls.load());
    EXPECT_TRUE(context->reader->pruneConsumedQueries());
}

TEST_P(TailStoryClient, StallReturnsSuccessWithNoEventsAndNextUnchanged)
{
    createReaderClient();
    connectAndAcquire();

    auto const after = TailPosition::FromTime(400);
    setTailNext(state(), after);
    state().tailFrontier = 8000;
    state().tailEventCount = 0;
    state().tailStatus = CL_SUCCESS;
    state().replayComplete = false;
    state().replayCompleteThrough = 12345;
    setHoldingBack(state(), {{"keeper-7", HoldingBackReason::ARCHIVE_UNREADABLE}});

    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    int const status = client->TailStory("chron", "a", after, 32, events, info);

    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 8000u);
    ASSERT_EQ(info.holding_back.size(), 1u);
    EXPECT_EQ(info.holding_back[0].keeper, "keeper-7");
    EXPECT_EQ(info.holding_back[0].reason, HoldingBackReason::ARCHIVE_UNREADABLE);
}

TEST_P(TailStoryClient, RejectsAnOldSessionPageWithTheSameQueryNumber)
{
    createReaderClient();
    connectAndAcquire();
    state().tailSendStalePageFirst = true;
    state().tailEventCount = 1;
    auto const next = TailPosition::FromTime(151);
    setTailNext(state(), next);
    state().tailFrontier = next.time;

    std::vector<Event> events;
    TailInfo info;
    ASSERT_EQ(client->TailStory("chron", "a", TailPosition::FromTime(100), 7, events, info), CL_SUCCESS);
    EXPECT_EQ(info.next, next);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().time(), 150u);
    EXPECT_EQ(events.front().log_record(), "ev-0");
}

TEST_P(TailStoryClient, FrontierUnavailableReturnsStatusAndNoEvents)
{
    createReaderClient();
    connectAndAcquire();

    auto const after = TailPosition::After(Event(50, 3, 1));
    setTailNext(state(), after);
    state().tailStatus = CL_ERR_FRONTIER_UNAVAILABLE;
    state().tailEventCount = 2;
    state().tailFrontier = 0;
    state().replayComplete = true;
    state().replayCompleteThrough = 99999;
    setHoldingBack(state(), {{"keeper-off", HoldingBackReason::MODE_OFF}});

    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    int const status = client->TailStory("chron", "a", after, 16, events, info);

    EXPECT_EQ(status, CL_ERR_FRONTIER_UNAVAILABLE);
    EXPECT_EQ(info.status, CL_ERR_FRONTIER_UNAVAILABLE);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    ASSERT_EQ(info.holding_back.size(), 1u);
    EXPECT_EQ(info.holding_back[0].reason, HoldingBackReason::MODE_OFF);
}

TEST_P(TailStoryClient, NoReplyLeavesNextAtAfterAndClearsFrontier)
{
    auto const after = TailPosition::FromTime(100);
    createReaderClient(/*replay_ms=*/200);

    {
        std::vector<Event> events{Event(1, 1, 1, "stale")};
        TailInfo info = staleInfo();
        int const status = client->TailStory("chron", "a", after, 8, events, info);
        EXPECT_EQ(status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.next, after);
        EXPECT_EQ(info.frontier, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        EXPECT_EQ(state().tailCalls.load(), 0u);
    }

    ASSERT_EQ(CL_SUCCESS, client->Connect());
    connected = true;

    {
        std::vector<Event> events;
        TailInfo info = staleInfo();
        int const status = client->TailStory("chron", "unacquired", after, 8, events, info);
        EXPECT_EQ(status, CL_ERR_NOT_ACQUIRED);
        EXPECT_EQ(info.status, CL_ERR_NOT_ACQUIRED);
        EXPECT_EQ(info.next, after);
        EXPECT_EQ(info.frontier, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        EXPECT_EQ(state().tailCalls.load(), 0u);
    }

    auto acquired = client->AcquireStory("chron", "a");
    ASSERT_EQ(CL_SUCCESS, acquired.first);

    {
        state().tailBadAck = true;
        std::vector<Event> events;
        TailInfo info = staleInfo();
        int const status = client->TailStory("chron", "a", after, 8, events, info);
        EXPECT_EQ(status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.next, after);
        EXPECT_EQ(info.frontier, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        state().tailBadAck = false;
    }

    {
        state().tailDropResponse = true;
        std::vector<Event> events;
        TailInfo info = staleInfo();
        int const status = client->TailStory("chron", "a", after, 8, events, info);
        EXPECT_EQ(status, CL_ERR_QUERY_TIMED_OUT);
        EXPECT_EQ(info.status, CL_ERR_QUERY_TIMED_OUT);
        EXPECT_EQ(info.next, after);
        EXPECT_EQ(info.frontier, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        state().tailDropResponse = false;
    }
}

TEST_P(TailStoryClient, CapacityLeavesNextAtAfterAndSendsNoFurtherRequest)
{
    createReaderClient(/*replay_ms=*/8000);
    connectAndAcquire();
    state().tailHoldResponse = true;
    auto const after = TailPosition::FromStart();

    auto first = std::async(std::launch::async,
                            [&]
                            {
                                std::vector<Event> events;
                                TailInfo info;
                                return client->TailStory("chron", "a", after, 4, events, info);
                            });
    std::future<int> second;
    struct ReleaseHold
    {
        test::PeerState& held;
        ~ReleaseHold() { held.tailHoldResponse = false; }
    } release{state()};
    // Start the second call only after the first ACK. Two overlapping sends
    // on ofi+sockets do not both reach the peer.
    ASSERT_TRUE(test::until([&] { return state().tailAcks.load() >= 1u; }));
    second = std::async(std::launch::async,
                        [&]
                        {
                            std::vector<Event> events;
                            TailInfo info;
                            return client->TailStory("chron", "a", after, 4, events, info);
                        });
    ASSERT_TRUE(test::until([&] { return state().tailAcks.load() >= 2u; }));

    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    auto const started = std::chrono::steady_clock::now();
    int const status = client->TailStory("chron", "a", after, 4, events, info);
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_ERR_RPC_CAPACITY);
    EXPECT_EQ(info.status, CL_ERR_RPC_CAPACITY);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(state().tailCalls.load(), 2u);
    EXPECT_LT(elapsed, std::chrono::milliseconds(500));

    state().tailHoldResponse = false;
    EXPECT_EQ(first.get(), CL_SUCCESS);
    EXPECT_EQ(second.get(), CL_SUCCESS);
}

TEST_P(TailStoryClient, MaxEventsZeroIsInvalidArgAndOtherValuesPassThrough)
{
    auto const after = TailPosition::FromTime(40);
    createReaderClient();

    {
        std::vector<Event> events;
        TailInfo info = staleInfo();
        int const status = client->TailStory("chron", "a", after, 0, events, info);
        EXPECT_EQ(status, CL_ERR_INVALID_ARG);
        EXPECT_EQ(info.status, CL_ERR_INVALID_ARG);
        EXPECT_EQ(info.next, after);
        EXPECT_EQ(info.frontier, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        EXPECT_EQ(state().tailCalls.load(), 0u);
    }

    connectAndAcquire();
    state().tailEventCount = 0;
    state().tailStatus = CL_SUCCESS;
    setTailNext(state(), after);

    std::vector<Event> events;
    TailInfo info = staleInfo();
    EXPECT_EQ(client->TailStory("chron", "a", after, 0, events, info), CL_ERR_INVALID_ARG);
    EXPECT_EQ(state().tailCalls.load(), 0u);

    EXPECT_EQ(client->TailStory("chron", "a", after, 300000, events, info), CL_SUCCESS);
    EXPECT_EQ(state().tailCalls.load(), 1u);
    EXPECT_EQ(state().tailMaxEvents.load(), 300000u);

    std::size_t const aboveWire = static_cast<std::size_t>(std::numeric_limits<uint32_t>::max()) + 1u;
    EXPECT_EQ(client->TailStory("chron", "a", after, aboveWire, events, info), CL_SUCCESS);
    EXPECT_EQ(state().tailCalls.load(), 2u);
    EXPECT_EQ(state().tailMaxEvents.load(), std::numeric_limits<uint32_t>::max());
}

TEST_P(TailStoryClient, WriterOnlyClientSetsNotReaderMode)
{
    ClientPortalServiceConf portal = peer->portal;
    auto facade = ChronologClientImpl::GetClientImplInstance(portal, WRITER_MODE, ClientQueryServiceConf{});
    context = facade->context();
    client = std::make_unique<Client>(portal);
    ASSERT_EQ(CL_SUCCESS, client->Connect());
    connected = true;

    std::vector<Event> events;
    TailInfo info = staleInfo();
    auto const after = TailPosition::FromTime(10);
    int const status = client->TailStory("chron", "a", after, 8, events, info);
    EXPECT_EQ(status, CL_ERR_NOT_READER_MODE);
    EXPECT_EQ(info.status, CL_ERR_NOT_READER_MODE);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
}

TEST_P(TailStoryClient, LateReplyAfterDeadlineLeavesTailInfoUntouched)
{
    createReaderClient(/*replay_ms=*/200);
    connectAndAcquire();
    auto const after = TailPosition::FromTime(100);
    state().tailHoldResponse = true;
    state().tailEventCount = 2;
    state().tailStatus = CL_SUCCESS;
    state().tailFrontier = 9000;
    setTailNext(state(), TailPosition::FromTime(777));
    setHoldingBack(state(), {{"late-keeper", HoldingBackReason::CLAIM}});

    std::vector<Event> events{Event(1, 1, 1, "stale")};
    TailInfo info = staleInfo();
    int const status = client->TailStory("chron", "a", after, 8, events, info);

    EXPECT_EQ(status, CL_ERR_QUERY_TIMED_OUT);
    EXPECT_EQ(info.status, CL_ERR_QUERY_TIMED_OUT);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].log_record(), "stale");
    EXPECT_EQ(state().tailCalls.load(), 1u);

    state().tailHoldResponse = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    state().tailEventCount = 1;
    state().tailFrontier = 50;
    setTailNext(state(), TailPosition::FromTime(40));
    state().replayHoldingBackCount = 0;

    std::vector<Event> again;
    TailInfo later;
    EXPECT_EQ(client->TailStory("chron", "a", after, 8, again, later), CL_SUCCESS);
    EXPECT_EQ(later.next, TailPosition::FromTime(40));
    EXPECT_EQ(later.frontier, 50u);
    ASSERT_EQ(again.size(), 1u);
    EXPECT_EQ(again[0].log_record(), "ev-0");
    EXPECT_EQ(state().tailCalls.load(), 2u);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(events[0].log_record(), "stale");
}

TEST_P(TailStoryClient, TailStoryAndReplayStoryRunTogether)
{
    createReaderClient();
    connectAndAcquire();
    auto const after = TailPosition::FromTime(10);
    state().tailEventCount = 1;
    state().tailStatus = CL_SUCCESS;
    state().tailFrontier = 80;
    setTailNext(state(), TailPosition::FromTime(20));
    state().replayComplete = true;
    state().replayEventCount = 1;
    // Hold the tail reply so the replay runs while that query is still in
    // flight. The replay starts after the tail's ACK: a second send that
    // overlaps the first scalar call on ofi+sockets is CL_ERR_RPC_CAPACITY.
    state().tailHoldResponse = true;

    struct TailResult
    {
        int status = CL_ERR_UNKNOWN;
        std::size_t events = 0;
        TailPosition next{};
        uint64_t frontier = 0;
    };
    auto tailCall = std::async(std::launch::async,
                               [&]
                               {
                                   TailResult result;
                                   std::vector<Event> events;
                                   TailInfo info;
                                   result.status = client->TailStory("chron", "a", after, 4, events, info);
                                   result.events = events.size();
                                   result.next = info.next;
                                   result.frontier = info.frontier;
                                   return result;
                               });
    struct ReleaseHold
    {
        test::PeerState& held;
        ~ReleaseHold() { held.tailHoldResponse = false; }
    } release{state()};
    ASSERT_TRUE(test::until([&] { return state().tailAcks.load() >= 1u; }));

    std::vector<Event> replayed;
    int const replayStatus = client->ReplayStory("chron", "a", 100, 1000, replayed);
    EXPECT_EQ(replayStatus, CL_SUCCESS);
    EXPECT_EQ(replayed.size(), 1u);
    EXPECT_EQ(state().replayCalls.load(), 1u);
    EXPECT_EQ(state().tailCalls.load(), 1u);

    state().tailHoldResponse = false;
    TailResult const tail = tailCall.get();
    EXPECT_EQ(tail.status, CL_SUCCESS);
    EXPECT_EQ(tail.events, 1u);
    EXPECT_EQ(tail.next, TailPosition::FromTime(20));
    EXPECT_EQ(tail.frontier, 80u);
}

TEST_P(TailStoryClient, StoryTailReadsThroughTheClient)
{
    createReaderClient();
    connectAndAcquire();
    auto const start = TailPosition::FromTime(100);
    auto const next = TailPosition::After(Event(150, 1, 0));
    state().tailEventCount = 1;
    state().tailStatus = CL_SUCCESS;
    state().tailFrontier = 9000;
    setTailNext(state(), next);

    StoryTail tail(*client, "chron", "a", start, 16, std::chrono::milliseconds(200));
    std::vector<Event> events{Event(1, 1, 1, "stale")};
    auto const started = std::chrono::steady_clock::now();
    int const status = tail.next(events, std::chrono::seconds(2));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].log_record(), "ev-0");
    EXPECT_EQ(tail.position(), next);
    EXPECT_EQ(state().tailCalls.load(), 1u);
    EXPECT_LT(elapsed, std::chrono::milliseconds(500));
}

INSTANTIATE_TEST_SUITE_P(Transports, TailStoryClient, ::testing::Values("ofi+sockets", "ofi+tcp"));

Event oneEvent(uint64_t time, uint32_t index, std::string record) { return Event(time, 1, index, std::move(record)); }

TEST(StoryTail, ReturnsAtOnceWithEventsAndAdvancesPosition)
{
    int calls = 0;
    auto const resumed = TailPosition::After(oneEvent(20, 0, "a"));
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t max_events, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                EXPECT_EQ(after, TailPosition::FromTime(5));
                EXPECT_EQ(max_events, 7u);
                events.push_back(oneEvent(20, 0, "a"));
                info.status = CL_SUCCESS;
                info.next = resumed;
                info.frontier = 100;
                return CL_SUCCESS;
            },
            TailPosition::FromTime(5),
            7,
            std::chrono::seconds(5));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::seconds(5));
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].log_record(), "a");
    EXPECT_EQ(tail->position(), resumed);
    EXPECT_EQ(calls, 1);
    EXPECT_LT(elapsed, std::chrono::milliseconds(200));
}

TEST(StoryTail, HugeMaxWaitKeepsCallingWhileNextMovesBelowFrontier)
{
    // The first reply has no events and moves next below the frontier, so
    // next() calls again only if the deadline is still ahead. A max_wait
    // that overflowed the deadline into the past would return after it.
    int calls = 0;
    auto const resumed = TailPosition::After(oneEvent(20, 0, "a"));
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                info.status = CL_SUCCESS;
                info.frontier = 100;
                if(calls == 1)
                {
                    EXPECT_EQ(after, TailPosition::FromTime(5));
                    info.next = TailPosition::FromTime(10);
                    return CL_SUCCESS;
                }
                EXPECT_EQ(after, TailPosition::FromTime(10));
                events.push_back(oneEvent(20, 0, "a"));
                info.next = resumed;
                return CL_SUCCESS;
            },
            TailPosition::FromTime(5),
            7,
            std::chrono::seconds(1));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::milliseconds::max());
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_EQ(calls, 2);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].log_record(), "a");
    EXPECT_EQ(tail->position(), resumed);
    EXPECT_LT(elapsed, std::chrono::milliseconds(200));
}

TEST(StoryTail, CallsAgainAtOnceWhileNextMovedAndStillBelowFrontier)
{
    int calls = 0;
    std::vector<TailPosition> seen;
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                seen.push_back(after);
                ++calls;
                info.status = CL_SUCCESS;
                info.frontier = 1000;
                if(calls == 1)
                {
                    info.next = TailPosition::FromTime(100);
                    return CL_SUCCESS;
                }
                if(calls == 2)
                {
                    info.next = TailPosition::FromTime(200);
                    return CL_SUCCESS;
                }
                events.push_back(oneEvent(250, 0, "late"));
                info.next = TailPosition::After(events.back());
                return CL_SUCCESS;
            },
            TailPosition::FromStart(),
            4096,
            std::chrono::milliseconds(500));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::seconds(2));
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].time(), 250u);
    EXPECT_EQ(calls, 3);
    ASSERT_EQ(seen.size(), 3u);
    EXPECT_EQ(seen[0], TailPosition::FromStart());
    EXPECT_EQ(seen[1], TailPosition::FromTime(100));
    EXPECT_EQ(seen[2], TailPosition::FromTime(200));
    EXPECT_EQ(tail->position(), TailPosition::After(oneEvent(250, 0, "late")));
    EXPECT_LT(elapsed, std::chrono::milliseconds(150));
}

TEST(StoryTail, WaitsOnePollOnAStall)
{
    int calls = 0;
    auto const start = TailPosition::FromTime(50);
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                EXPECT_EQ(after, start);
                info.status = CL_SUCCESS;
                info.frontier = 80;
                if(calls == 1)
                {
                    info.next = start;
                    return CL_SUCCESS;
                }
                events.push_back(oneEvent(70, 0, "now"));
                info.next = TailPosition::After(events.back());
                return CL_SUCCESS;
            },
            start,
            4096,
            std::chrono::milliseconds(150));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::seconds(2));
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(calls, 2);
    EXPECT_GE(elapsed, std::chrono::milliseconds(120));
    EXPECT_LT(elapsed, std::chrono::milliseconds(400));
    EXPECT_EQ(tail->position(), TailPosition::After(oneEvent(70, 0, "now")));
}

TEST(StoryTail, ArchiveUnreadableStallWaitsInsteadOfSpinning)
{
    int calls = 0;
    auto const after = TailPosition::FromTime(100);
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& position, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                EXPECT_EQ(position, after);
                info.status = CL_SUCCESS;
                info.frontier = 5000;
                info.next = after;
                if(calls >= 2)
                {
                    events.push_back(oneEvent(120, 0, "archived"));
                    info.next = TailPosition::After(events.back());
                }
                return CL_SUCCESS;
            },
            after,
            4096,
            std::chrono::milliseconds(150));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::seconds(2));
    auto const elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_EQ(calls, 2);
    EXPECT_GE(elapsed, std::chrono::milliseconds(120));
    EXPECT_LT(elapsed, std::chrono::milliseconds(400));
}

TEST(StoryTail, CaughtUpReplyWaitsAndKeepsTheAdvancedPosition)
{
    int calls = 0;
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                info.status = CL_SUCCESS;
                info.frontier = 100;
                if(calls == 1)
                {
                    EXPECT_EQ(after, TailPosition::FromTime(10));
                    info.next = TailPosition::FromTime(100);
                    return CL_SUCCESS;
                }
                EXPECT_EQ(after, TailPosition::FromTime(100));
                events.push_back(oneEvent(150, 0, "later"));
                info.next = TailPosition::After(events.back());
                info.frontier = 200;
                return CL_SUCCESS;
            },
            TailPosition::FromTime(10),
            4096,
            std::chrono::milliseconds(150));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    EXPECT_EQ(tail->next(events, std::chrono::seconds(2)), CL_SUCCESS);
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(calls, 2);
    EXPECT_GE(elapsed, std::chrono::milliseconds(120));
    EXPECT_LT(elapsed, std::chrono::milliseconds(400));
    ASSERT_EQ(events.size(), 1u);
}

TEST(StoryTail, RpcCapacityWaitsForTheNextPoll)
{
    int calls = 0;
    auto const start = TailPosition::FromTime(3);
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>& events, TailInfo& info)
            {
                ++calls;
                EXPECT_EQ(after, start);
                if(calls == 1)
                    return CL_ERR_RPC_CAPACITY;
                events.push_back(oneEvent(9, 0, "in"));
                info.status = CL_SUCCESS;
                info.next = TailPosition::After(events.back());
                info.frontier = 30;
                return CL_SUCCESS;
            },
            start,
            4096,
            std::chrono::milliseconds(120));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    EXPECT_EQ(tail->next(events, std::chrono::seconds(2)), CL_SUCCESS);
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(calls, 2);
    EXPECT_GE(elapsed, std::chrono::milliseconds(100));
    EXPECT_LT(elapsed, std::chrono::milliseconds(400));
    EXPECT_EQ(tail->position(), TailPosition::After(oneEvent(9, 0, "in")));
}

TEST(StoryTail, OtherErrorReturnsImmediatelyWithPositionUnchanged)
{
    int calls = 0;
    auto const start = TailPosition::After(oneEvent(4, 1, "kept"));
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const&, std::size_t, std::vector<Event>&, TailInfo& info)
            {
                ++calls;
                info.status = CL_ERR_NOT_ACQUIRED;
                info.next = TailPosition::FromTime(999);
                info.frontier = 999;
                return CL_ERR_NOT_ACQUIRED;
            },
            start,
            4096,
            std::chrono::seconds(5));

    std::vector<Event> events{oneEvent(1, 0, "stale")};
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::seconds(5));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_ERR_NOT_ACQUIRED);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(calls, 1);
    EXPECT_EQ(tail->position(), start);
    EXPECT_LT(elapsed, std::chrono::milliseconds(50));
}

TEST(StoryTail, MaxWaitEndsAStallWithoutWaitingOutThePoll)
{
    int calls = 0;
    auto const start = TailPosition::FromTime(1);
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>&, TailInfo& info)
            {
                ++calls;
                info.status = CL_SUCCESS;
                info.next = after;
                info.frontier = 10;
                return CL_SUCCESS;
            },
            start,
            4096,
            std::chrono::seconds(2));

    std::vector<Event> events{oneEvent(1, 0, "stale")};
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::milliseconds(60));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(tail->position(), start);
    EXPECT_EQ(calls, 1);
    EXPECT_GE(elapsed, std::chrono::milliseconds(40));
    EXPECT_LT(elapsed, std::chrono::milliseconds(250));
}

TEST(StoryTail, MaxWaitEndsACapacityWaitWithThatError)
{
    int calls = 0;
    auto const start = TailPosition::FromStart();
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const&, std::size_t, std::vector<Event>&, TailInfo&)
            {
                ++calls;
                return CL_ERR_RPC_CAPACITY;
            },
            start,
            4096,
            std::chrono::seconds(2));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::milliseconds(60));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_ERR_RPC_CAPACITY);
    EXPECT_EQ(tail->position(), start);
    EXPECT_EQ(calls, 1);
    EXPECT_GE(elapsed, std::chrono::milliseconds(40));
    EXPECT_LT(elapsed, std::chrono::milliseconds(250));
}

TEST(StoryTail, ImmediateRetriesStopAtMaxWait)
{
    int calls = 0;
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>&, TailInfo& info)
            {
                ++calls;
                if(calls > 12)
                    return CL_ERR_UNKNOWN;
                info.status = CL_SUCCESS;
                info.frontier = UINT64_MAX;
                info.next = TailPosition::FromTime(after.time + 1);
                std::this_thread::sleep_for(std::chrono::milliseconds(30));
                return CL_SUCCESS;
            },
            TailPosition::FromTime(1),
            4096,
            std::chrono::seconds(5));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::milliseconds(70));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_GT(tail->position().time, 1u);
    EXPECT_LT(calls, 10);
    EXPECT_LT(elapsed, std::chrono::milliseconds(300));
}

TEST(StoryTail, ZeroPollIsRaisedSoAStallDoesNotBusyLoop)
{
    int calls = 0;
    auto const start = TailPosition::FromTime(5);
    auto tail = StoryTailTestAccess::open(
            [&](TailPosition const& after, std::size_t, std::vector<Event>&, TailInfo& info)
            {
                ++calls;
                info.status = CL_SUCCESS;
                info.next = after;
                info.frontier = 100;
                return CL_SUCCESS;
            },
            start,
            4096,
            std::chrono::milliseconds(0));

    std::vector<Event> events;
    auto const started = std::chrono::steady_clock::now();
    int const status = tail->next(events, std::chrono::milliseconds(40));
    auto const elapsed = std::chrono::steady_clock::now() - started;
    EXPECT_EQ(status, CL_SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(tail->position(), start);
    EXPECT_GE(elapsed, std::chrono::milliseconds(20));
    EXPECT_LT(elapsed, std::chrono::milliseconds(250));
    EXPECT_GT(calls, 5);
    EXPECT_LT(calls, 80);
}

} // namespace

TEST_P(TailStoryClient, FilteredTailAndStoryTailSendEveryPredicateMember)
{
    createReaderClient();
    connectAndAcquire();
    state().captureReadPredicates = true;
    state().tailEventCount = 1;
    state().tailFrontier = 500;
    auto const start = TailPosition::FromTime(100);
    auto const next = TailPosition::After(Event(150, 1, 0));
    setTailNext(state(), next);

    EventPredicate predicate{{"failure"},
                             {"worker"},
                             {{"app", "test"}},
                             {{"replaces", EventId{"chron", "a", 17, 2, 3}}},
                             {{150, 1, 0}}};
    auto const wire = rpc::serializeBulk(predicate);
    std::vector<Event> events;
    TailInfo info;
    ASSERT_EQ(readWhenAdmitted([&] { return client->TailStory("chron", "a", start, 16, predicate, events, info); }),
              CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(state().tailPredicate.snapshot(), wire);
    EXPECT_EQ(info.next, next);
    EXPECT_EQ(info.frontier, 500u);

    ASSERT_EQ(readWhenAdmitted([&] { return client->TailStory("chron", "a", start, 16, events, info); }), CL_SUCCESS);
    EXPECT_EQ(state().tailPredicate.snapshot(), rpc::serializeBulk(EventPredicate{}));

    state().tailEmptyReplies = 1;
    state().tailEmptyNextTime = 120;
    StoryTail tail(*client, "chron", "a", start, 16, std::chrono::seconds(10), predicate);
    predicate.kinds.clear();
    ASSERT_EQ(readWhenAdmitted([&] { return tail.next(events, std::chrono::seconds(2)); }), CL_SUCCESS);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].log_record(), "ev-0");
    EXPECT_EQ(tail.position(), next);
    EXPECT_EQ(state().tailCalls.load(), 4u);
    EXPECT_EQ(state().tailAfterTime.load(), 120u);
    EXPECT_EQ(state().tailPredicate.snapshot(), wire);
}

TEST_P(TailStoryClient, InvalidPredicatePreservesRefusedTailInfo)
{
    createReaderClient();
    auto const after = TailPosition::After(Event(100, 2, 3));
    EventPredicate invalid;
    invalid.links.emplace_back();
    std::vector<Event> const original{Event(1, 1, 1, "stale")};
    auto events = original;
    TailInfo info = staleInfo();
    EXPECT_EQ(client->TailStory("chron", "a", after, 16, invalid, events, info), CL_ERR_INVALID_ARG);
    EXPECT_EQ(info.status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(events, original);
    EXPECT_EQ(state().tailCalls.load(), 0u);

    connectAndAcquire();
    info = staleInfo();
    EXPECT_EQ(client->TailStory("chron", "a", after, 16, invalid, events, info), CL_ERR_INVALID_ARG);
    EXPECT_EQ(info.status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(events, original);
    EXPECT_EQ(state().tailCalls.load(), 0u);

    state().refuseReadPredicate = true;
    info = staleInfo();
    EXPECT_EQ(client->TailStory("chron", "a", after, 16, EventPredicate{}, events, info), CL_ERR_INVALID_ARG);
    EXPECT_EQ(state().tailCalls.load(), 1u);
    EXPECT_EQ(info.status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(info.next, after);
    EXPECT_EQ(info.frontier, 0u);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(events, original);
}
