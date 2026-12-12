// Client ReplayStory(..., ReplayInfo&) and PlaybackQueryResponse wire round
// trip: verifies that ReplayInfo receives status, complete_through and
// holding_back from complete and partial replies, that the existing vector and
// EventCallback overloads return the same status and events for the same reply,
// and that failures with no reply report complete_through 0 and an empty
// holding_back list. Uses a fake player in the child native peer over loopback.
// For OFI TCP select its local interface explicitly: FI_TCP_IFACE=lo.
#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include <PlaybackQueryResponse.h>
#include <private/RpcBulkSerialization.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

using namespace chronolog;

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

ReplayInfo staleInfo()
{
    ReplayInfo info;
    info.status = CL_SUCCESS;
    info.complete_through = 999999;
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

} // namespace

TEST(PlaybackQueryResponseSerialization, RoundTripPreservesCompleteThroughAndEveryReasonInWireOrder)
{
    PlaybackQueryResponse original(PlaybackQueryId{77, {1, 2, 3, 4}});
    original.events.emplace_back(100, 11, 0, "alpha");
    original.events.emplace_back(200, 12, 1, "beta");
    original.complete = false;
    original.complete_through = 987654321012345ull;
    original.holding_back = {
            {"ServiceId{ofi+tcp:127.0.0.1:6666:1}", HoldingBackReason::NONE},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:2}", HoldingBackReason::NO_ANSWER},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:3}", HoldingBackReason::MODE_OFF},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:4}", HoldingBackReason::RESTART_GATE},
            {"", HoldingBackReason::NO_ROSTER},
            {"", HoldingBackReason::ARCHIVE_UNREADABLE},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:5}", HoldingBackReason::CLAIM},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:6}", HoldingBackReason::TRUNCATED},
    };
    original.next = TailPosition::After(Event(200, 12, 1));
    original.frontier = 123456789ull;
    original.status = CL_ERR_FRONTIER_UNAVAILABLE;

    auto const bytes = rpc::serializeBulk(original);
    PlaybackQueryResponse decoded;
    ASSERT_TRUE(rpc::deserializeBulk(bytes.data(), bytes.size(), decoded));

    EXPECT_EQ(decoded.query_id, original.query_id);
    EXPECT_EQ(decoded.session, original.session);
    EXPECT_EQ(decoded.complete, original.complete);
    EXPECT_EQ(decoded.complete_through, original.complete_through);
    ASSERT_EQ(decoded.events.size(), original.events.size());
    for(std::size_t i = 0; i < original.events.size(); ++i)
    {
        EXPECT_EQ(decoded.events[i], original.events[i]);
        EXPECT_EQ(decoded.events[i].log_record(), original.events[i].log_record());
    }
    ASSERT_EQ(decoded.holding_back.size(), original.holding_back.size());
    for(std::size_t i = 0; i < original.holding_back.size(); ++i)
    {
        EXPECT_EQ(decoded.holding_back[i].keeper, original.holding_back[i].keeper);
        EXPECT_EQ(decoded.holding_back[i].reason, original.holding_back[i].reason);
    }
    EXPECT_EQ(decoded.next, original.next);
    EXPECT_TRUE(decoded.next.has_id);
    EXPECT_EQ(decoded.frontier, original.frontier);
    EXPECT_EQ(decoded.status, CL_ERR_FRONTIER_UNAVAILABLE);

    // Verify wire order: query_id, events, complete, complete_through, holding_back, next, frontier, status,
    // session, EOF.
    rpc::BulkInputBuffer buffer(bytes.data(), bytes.size());
    std::istream stream(&buffer);
    cereal::BinaryInputArchive archive(stream);
    ClientQueryId wire_query_id = 0;
    std::vector<Event> wire_events;
    bool wire_complete = true;
    uint64_t wire_complete_through = 0;
    std::vector<HoldingBack> wire_holding_back;
    TailPosition wire_next;
    uint64_t wire_frontier = 0;
    int32_t wire_status = 0;
    archive(wire_query_id,
            wire_events,
            wire_complete,
            wire_complete_through,
            wire_holding_back,
            wire_next,
            wire_frontier,
            wire_status);
    ReaderSessionId wire_session{};
    for(auto& word: wire_session) archive(word);
    EXPECT_EQ(wire_session, original.session);
    EXPECT_EQ(stream.peek(), std::char_traits<char>::eof());
    EXPECT_EQ(wire_next, original.next);
    EXPECT_EQ(wire_frontier, original.frontier);
    EXPECT_EQ(wire_status, original.status);
    EXPECT_EQ(wire_query_id, original.query_id);
    EXPECT_EQ(wire_events.size(), original.events.size());
    EXPECT_EQ(wire_complete, original.complete);
    EXPECT_EQ(wire_complete_through, original.complete_through);
    ASSERT_EQ(wire_holding_back.size(), original.holding_back.size());
    for(std::size_t i = 0; i < original.holding_back.size(); ++i)
    {
        EXPECT_EQ(wire_holding_back[i].keeper, original.holding_back[i].keeper);
        EXPECT_EQ(wire_holding_back[i].reason, original.holding_back[i].reason);
    }
}

class ReplayInfoClient: public ::testing::TestWithParam<char const*>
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

    test::PeerState& state() { return peer->state(); }

    std::unique_ptr<test::NativePeer> peer;
    std::shared_ptr<ClientRpcContext> context;
    std::unique_ptr<Client> client;
    bool connected = false;
};

TEST_P(ReplayInfoClient, FillsReplayInfoFromCompleteReplyAndOldOverloadsMatch)
{
    createReaderClient();
    connectAndAcquire();

    std::vector<HoldingBack> const expected_hb{
            {"ServiceId{ofi+tcp:127.0.0.1:6666:21}", HoldingBackReason::CLAIM},
            {"ServiceId{ofi+tcp:127.0.0.1:6666:22}", HoldingBackReason::TRUNCATED},
    };
    state().replayComplete = true;
    state().replayCompleteThrough = 800;
    state().replayEventCount = 2;
    setHoldingBack(state(), expected_hb);

    std::vector<Event> info_events;
    ReplayInfo info = staleInfo();
    int const info_status = client->ReplayStory("chron", "a", 100, 1000, info_events, info);
    EXPECT_EQ(info_status, CL_SUCCESS);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_EQ(info.complete_through, 800u);
    ASSERT_EQ(info.holding_back.size(), expected_hb.size());
    for(std::size_t i = 0; i < expected_hb.size(); ++i)
    {
        EXPECT_EQ(info.holding_back[i].keeper, expected_hb[i].keeper);
        EXPECT_EQ(info.holding_back[i].reason, expected_hb[i].reason);
    }
    ASSERT_EQ(info_events.size(), 2u);
    EXPECT_EQ(info_events[0].time(), 150u);
    EXPECT_EQ(info_events[0].log_record(), "ev-0");
    EXPECT_EQ(info_events[1].time(), 151u);
    EXPECT_EQ(info_events[1].log_record(), "ev-1");

    // Old vector overload returns the same status and events.
    std::vector<Event> vec_events;
    EXPECT_EQ(client->ReplayStory("chron", "a", 100, 1000, vec_events), info_status);
    EXPECT_EQ(vec_events, info_events);

    // Old callback overload returns the same status and events.
    std::vector<Event> cb_events;
    EXPECT_EQ(client->ReplayStory("chron", "a", 100, 1000, [&](Event const& ev) { cb_events.push_back(ev); }),
              info_status);
    EXPECT_EQ(cb_events, info_events);
}

TEST_P(ReplayInfoClient, FillsReplayInfoFromPartialReplyAndOldOverloadsMatch)
{
    createReaderClient();
    connectAndAcquire();

    std::vector<HoldingBack> const expected_hb{
            {"ServiceId{ofi+tcp:127.0.0.1:6666:21}", HoldingBackReason::NO_ANSWER},
            {"", HoldingBackReason::ARCHIVE_UNREADABLE},
    };
    state().replayComplete = false;
    state().replayCompleteThrough = 350;
    state().replayEventCount = 1;
    setHoldingBack(state(), expected_hb);

    std::vector<Event> info_events;
    ReplayInfo info = staleInfo();
    int const info_status = client->ReplayStory("chron", "a", 100, 1000, info_events, info);
    EXPECT_EQ(info_status, CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(info.status, CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(info.complete_through, 350u);
    ASSERT_EQ(info.holding_back.size(), expected_hb.size());
    for(std::size_t i = 0; i < expected_hb.size(); ++i)
    {
        EXPECT_EQ(info.holding_back[i].keeper, expected_hb[i].keeper);
        EXPECT_EQ(info.holding_back[i].reason, expected_hb[i].reason);
    }
    ASSERT_EQ(info_events.size(), 1u);
    EXPECT_EQ(info_events[0].time(), 150u);
    EXPECT_EQ(info_events[0].log_record(), "ev-0");

    // Old vector overload returns the same status and events.
    std::vector<Event> vec_events;
    EXPECT_EQ(client->ReplayStory("chron", "a", 100, 1000, vec_events), info_status);
    EXPECT_EQ(vec_events, info_events);

    // Old callback overload returns the same status and events.
    std::vector<Event> cb_events;
    EXPECT_EQ(client->ReplayStory("chron", "a", 100, 1000, [&](Event const& ev) { cb_events.push_back(ev); }),
              info_status);
    EXPECT_EQ(cb_events, info_events);
}

TEST_P(ReplayInfoClient, NoReplyClearsCompleteThroughAndHoldingBack)
{
    createReaderClient(/*replay_ms=*/150);

    // Not connected (matches the vector overload's status: CL_ERR_NO_PLAYERS).
    {
        std::vector<Event> vec_events;
        int const vec_status = client->ReplayStory("chron", "a", 100, 1000, vec_events);
        std::vector<Event> events;
        ReplayInfo info = staleInfo();
        int const status = client->ReplayStory("chron", "a", 100, 1000, events, info);
        EXPECT_EQ(status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(status, vec_status);
        EXPECT_EQ(info.status, status);
        EXPECT_EQ(info.complete_through, 0u);
        EXPECT_TRUE(info.holding_back.empty());
    }

    ASSERT_EQ(CL_SUCCESS, client->Connect());
    connected = true;

    // Story not acquired.
    {
        std::vector<Event> events;
        ReplayInfo info = staleInfo();
        int const status = client->ReplayStory("chron", "unacquired", 100, 1000, events, info);
        EXPECT_EQ(status, CL_ERR_NOT_ACQUIRED);
        EXPECT_EQ(info.status, CL_ERR_NOT_ACQUIRED);
        EXPECT_EQ(info.complete_through, 0u);
        EXPECT_TRUE(info.holding_back.empty());
    }

    auto acquired = client->AcquireStory("chron", "a");
    ASSERT_EQ(CL_SUCCESS, acquired.first);
    ASSERT_NE(nullptr, acquired.second);

    // Submission error (mismatched ACK -> CL_ERR_NO_PLAYERS).
    {
        state().replayBadAck = true;
        std::vector<Event> events;
        ReplayInfo info = staleInfo();
        int const status = client->ReplayStory("chron", "a", 100, 1000, events, info);
        EXPECT_EQ(status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.status, CL_ERR_NO_PLAYERS);
        EXPECT_EQ(info.complete_through, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        state().replayBadAck = false;
    }

    // Timeout (player drops reply -> CL_ERR_QUERY_TIMED_OUT).
    {
        state().replayDropResponse = true;
        std::vector<Event> events;
        ReplayInfo info = staleInfo();
        int const status = client->ReplayStory("chron", "a", 100, 1000, events, info);
        EXPECT_EQ(status, CL_ERR_QUERY_TIMED_OUT);
        EXPECT_EQ(info.status, CL_ERR_QUERY_TIMED_OUT);
        EXPECT_EQ(info.complete_through, 0u);
        EXPECT_TRUE(info.holding_back.empty());
        state().replayDropResponse = false;
    }
}

TEST_P(ReplayInfoClient, WriterOnlyClientSetsNotReaderModeAndEmptyInfo)
{
    ClientPortalServiceConf portal = peer->portal;
    auto facade = ChronologClientImpl::GetClientImplInstance(portal, WRITER_MODE, ClientQueryServiceConf{});
    context = facade->context();
    client = std::make_unique<Client>(portal);
    ASSERT_EQ(CL_SUCCESS, client->Connect());
    connected = true;

    std::vector<Event> events;
    ReplayInfo info = staleInfo();
    int const status = client->ReplayStory("chron", "a", 100, 1000, events, info);
    EXPECT_EQ(status, CL_ERR_NOT_READER_MODE);
    EXPECT_EQ(info.status, CL_ERR_NOT_READER_MODE);
    EXPECT_EQ(info.complete_through, 0u);
    EXPECT_TRUE(info.holding_back.empty());
}

INSTANTIATE_TEST_SUITE_P(Transports, ReplayInfoClient, ::testing::Values("ofi+sockets", "ofi+tcp"));
