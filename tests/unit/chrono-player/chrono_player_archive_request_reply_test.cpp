// A replay whose archive read the reading agent cannot use still gets its
// reply (#741). PlaybackService stashes a query's response as not ready while
// an archive read is pending, and only the reading agent marks it ready; the
// query's owned work then takes it and sends it to the client.
// An ArchiveReadingRequest that fails is_valid() (a start time of 0 did) used
// to be dropped, so the response never became ready and the client waited out
// its 180 s query timeout.
//
// The test stashes a response on a QueryResponseAgent as PlaybackService does,
// queues the archive request to an ArchiveReadingAgent over an empty archive
// directory, and waits for the response to become ready.

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <future>
#include <mutex>
#include <vector>
#include <memory>
#include <string>
#include <thread>

#include <thallium.hpp>

#include <ArchiveReadingAgent.h>
#include <ArchiveReadingRequestQueue.h>
#include <PlaybackQueryResponse.h>
#include <PlaybackRpcOwner.h>
#include <QueryResponseTransferAgent.h>
#include <ServiceId.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <private/RpcBulkSerialization.h>
#include <StoryChunk.h>
#include <TailPosition.h>

#include "ArchiveTestSupport.h"

namespace chl = chronolog;
namespace tl = thallium;

namespace chronolog
{
// The stash PlaybackService makes before it queues an archive read.
struct QueryResponseAgentTestAccess
{
    static int stash(QueryResponseAgent& agent,
                     PlaybackQueryId query,
                     std::shared_ptr<PlaybackQueryResponse> response,
                     chrono_time start)
    {
        return agent.stashOwnedQueryResponse(query, response, false, start);
    }

    static int stashReady(QueryResponseAgent& agent,
                          PlaybackQueryId query,
                          std::shared_ptr<PlaybackQueryResponse> response,
                          chrono_time start)
    {
        return agent.stashOwnedQueryResponse(query, response, true, start);
    }

    // The stash PlaybackService makes for a tail whose archive read is
    // pending: the keepers' events in response, the cut's inputs in tail.
    static int stashTail(QueryResponseAgent& agent,
                         PlaybackQueryId query,
                         std::shared_ptr<PlaybackQueryResponse> response,
                         TailQueryState const& tail)
    {
        return agent.stashOwnedTailResponse(query, response, tail);
    }

    static size_t stashedCount(QueryResponseAgent& agent)
    {
        std::lock_guard<std::mutex> lock(agent.mutex_);
        return agent.queries_.size();
    }

#ifndef NDEBUG
    static std::unique_lock<std::mutex> lockResponses(QueryResponseAgent& agent)
    {
        return std::unique_lock<std::mutex>(agent.mutex_);
    }

    static bool waitContended(QueryResponseAgent& agent)
    {
        return agent.waitContended_.load(std::memory_order_acquire);
    }

    static void markReadyLocked(QueryResponseAgent& agent, PlaybackQueryId query)
    {
        agent.queries_.at(query).ready = true;
    }
#endif
};
} // namespace chronolog

namespace
{
constexpr char kProtocol[] = "ofi+sockets";
using namespace std::chrono_literals;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "archive_request_reply_test_logger");
        done = true;
    }
}

class ArchiveRequestReply: public ::testing::Test
{
protected:
    void SetUp() override
    {
        ensureLogger();
        archiveDir = std::filesystem::temp_directory_path() /
                     ("chronolog_archive_request_reply_" + std::to_string(::getpid()));
        std::filesystem::remove_all(archiveDir);
        std::filesystem::create_directories(archiveDir);

        owner = std::make_shared<chl::PlaybackRpcOwner>(
                std::make_unique<tl::engine>(std::string(kProtocol) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1),
                chl::RpcTimeoutPolicy{});
        // The response is only marked ready here, never sent, so the route
        // needs no receiver.
        agent.reset(chl::QueryResponseAgent::CreateQueryResponseAgent(owner,
                                                                      chl::ServiceId(kProtocol, "127.0.0.1", 1, 57)));
        ASSERT_NE(agent, nullptr);

        readingAgent = std::make_unique<chl::ArchiveReadingAgent>(requestQueue, archiveDir.string());
        readingAgent->startArchiveReading(1);
    }

    void TearDown() override
    {
        if(readingAgent)
        {
            readingAgent->shutdownArchiveReading();
            readingAgent.reset();
        }
        agent.reset();
        if(owner && owner->engine)
            owner->engine->finalize();
        owner.reset();
        std::filesystem::remove_all(archiveDir);
    }

    // What PlaybackService does when the reply needs an archive read: the
    // response is stashed as not ready, and the request goes on the queue.
    void startArchivedQuery(chl::PlaybackQueryId query_id,
                            uint64_t start,
                            uint64_t end,
                            std::shared_ptr<chl::PlaybackQueryResponse> response = nullptr,
                            chl::EventPredicate const& filter = {})
    {
        if(!response)
        {
            response = std::make_shared<chl::PlaybackQueryResponse>(query_id);
        }
        ASSERT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, query_id, response, start), chl::CL_SUCCESS);
        requestQueue.pushReadingRequest(new chl::ArchiveReadingRequest(agent.get(),
                                                                       query_id,
                                                                       "chronicle",
                                                                       "story",
                                                                       start,
                                                                       end,
                                                                       response,
                                                                       {},
                                                                       filter));
    }

    // The response once the reading agent has made it ready, or null after
    // timeout.
    std::shared_ptr<chl::PlaybackQueryResponse> waitReady(chl::PlaybackQueryId query_id, std::chrono::seconds timeout)
    {
        return agent->waitReadyOrDiscard(query_id, chl::rpc::RpcDeadline::after(timeout));
    }

    std::filesystem::path archiveDir;
    std::shared_ptr<chl::PlaybackRpcOwner> owner;
    std::unique_ptr<chl::QueryResponseAgent> agent;
    chl::ArchiveReadingRequestQueue requestQueue;
    std::unique_ptr<chl::ArchiveReadingAgent> readingAgent;
};

} // namespace

// A request that is_valid() refuses (here a start time of 0) still makes the
// query's response ready, marked incomplete, so the client gets
// CL_ERR_PARTIAL_RESULT instead of waiting for its timeout.
TEST_F(ArchiveRequestReply, UnusableRequestStillAnswersTheQuery)
{
    startArchivedQuery({11}, 0, 1000);

    auto response = waitReady({11}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr) << "the reading agent dropped the request and the query got no response";
    EXPECT_FALSE(response->complete);
    EXPECT_TRUE(response->events.empty());
}

// The usable request of the same shape is answered complete: the archive is
// empty, and an empty answer is the whole answer.
TEST_F(ArchiveRequestReply, UsableRequestAnswersComplete)
{
    startArchivedQuery({12}, 1, 1000);

    auto response = waitReady({12}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete);
    EXPECT_TRUE(response->events.empty());
}

// An archive read failure caps complete_through at the replay's start and
// appends one HoldingBack{"", ARCHIVE_UNREADABLE}, keeping existing entries.
TEST_F(ArchiveRequestReply, ArchiveFailureCapsCompleteThroughAtStartAndAppendsArchiveEntry)
{
    std::filesystem::remove_all(archiveDir);

    auto stashed = std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{21});
    stashed->complete = true;
    stashed->complete_through = 900;
    stashed->holding_back.push_back(
            chl::HoldingBack{"ServiceId{ofi+sockets:127.0.0.1:6666:21}", chl::HoldingBackReason::CLAIM});
    startArchivedQuery({21}, 500, 1000, stashed);

    auto response = waitReady({21}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 500u);
    ASSERT_EQ(response->holding_back.size(), 2u);
    EXPECT_EQ(response->holding_back[0].keeper, "ServiceId{ofi+sockets:127.0.0.1:6666:21}");
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    EXPECT_TRUE(response->holding_back[1].keeper.empty());
    EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
}

// An archive read failure never raises complete_through when a keeper already
// held it below the replay's start, and still appends the archive entry.
TEST_F(ArchiveRequestReply, ArchiveFailureDoesNotRaiseCompleteThroughBelowStart)
{
    std::filesystem::remove_all(archiveDir);

    auto stashed = std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{22});
    stashed->complete = true;
    stashed->complete_through = 200;
    stashed->holding_back.push_back(
            chl::HoldingBack{"ServiceId{ofi+sockets:127.0.0.1:6666:21}", chl::HoldingBackReason::CLAIM});
    startArchivedQuery({22}, 500, 1000, stashed);

    auto response = waitReady({22}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_FALSE(response->complete);
    EXPECT_EQ(response->complete_through, 200u);
    ASSERT_EQ(response->holding_back.size(), 2u);
    EXPECT_TRUE(response->holding_back[1].keeper.empty());
    EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
}

// A refused ArchiveReadingRequest (!is_valid()) takes the same failure path:
// caps complete_through at the replay's start and appends the archive entry.
TEST_F(ArchiveRequestReply, RefusedArchiveRequestCapsCompleteThroughAtStartAndAppendsArchiveEntry)
{
    // Refused because start >= end, with positive start.
    {
        auto stashed = std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{23});
        stashed->complete = true;
        stashed->complete_through = 900;
        stashed->holding_back.push_back(
                chl::HoldingBack{"ServiceId{ofi+sockets:127.0.0.1:6666:21}", chl::HoldingBackReason::CLAIM});
        startArchivedQuery({23}, 500, 500, stashed);

        auto response = waitReady({23}, std::chrono::seconds(10));
        ASSERT_NE(response, nullptr);
        EXPECT_FALSE(response->complete);
        EXPECT_EQ(response->complete_through, 500u);
        ASSERT_EQ(response->holding_back.size(), 2u);
        EXPECT_EQ(response->holding_back[0].keeper, "ServiceId{ofi+sockets:127.0.0.1:6666:21}");
        EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
        EXPECT_TRUE(response->holding_back[1].keeper.empty());
        EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
    }

    // Refused because start == 0.
    {
        auto stashed = std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{24});
        stashed->complete = true;
        stashed->complete_through = 900;
        startArchivedQuery({24}, 0, 1000, stashed);

        auto response = waitReady({24}, std::chrono::seconds(10));
        ASSERT_NE(response, nullptr);
        EXPECT_FALSE(response->complete);
        EXPECT_EQ(response->complete_through, 0u);
        ASSERT_EQ(response->holding_back.size(), 1u);
        EXPECT_TRUE(response->holding_back[0].keeper.empty());
        EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
    }
}

// A successful archive read changes neither complete_through nor holding_back.
TEST_F(ArchiveRequestReply, SuccessfulArchiveReadLeavesCompleteThroughAndHoldingBackAlone)
{
    auto stashed = std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{25});
    stashed->complete = true;
    stashed->complete_through = 900;
    stashed->holding_back.push_back(
            chl::HoldingBack{"ServiceId{ofi+sockets:127.0.0.1:6666:21}", chl::HoldingBackReason::CLAIM});
    startArchivedQuery({25}, 500, 1000, stashed);

    auto response = waitReady({25}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->complete_through, 900u);
    ASSERT_EQ(response->holding_back.size(), 1u);
    EXPECT_EQ(response->holding_back[0].keeper, "ServiceId{ofi+sockets:127.0.0.1:6666:21}");
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
}

//------------------------------------------------------------------------------
// Tails: the archive read is bounded at the tail's max_events, and the reading
// agent hands its stop point back with the archived events, where the cut and
// next are made.

namespace
{
constexpr uint64_t NS = 1000000000ULL;

// A window [start_secs, end_secs) with one event per time, client 5.
chl::StoryChunk window(uint64_t start_secs, uint64_t end_secs, std::vector<uint64_t> const& times)
{
    chl::StoryChunk chunk("chronicle", "story", 7, start_secs * NS, end_secs * NS);
    uint32_t index = 0;
    for(uint64_t const time: times) chunk.insertEvent(chl::LogEvent(7, time, 5, index++, "archived"));
    return chunk;
}

std::vector<uint64_t> timesOf(std::vector<chl::Event> const& events)
{
    std::vector<uint64_t> times;
    for(auto const& event: events) times.push_back(event.time());
    return times;
}
} // namespace

class ArchiveRequestReplyTail: public ArchiveRequestReply
{
protected:
    void publish(chl::StoryChunk chunk) { ASSERT_FALSE(chl::test::publishWindow(archiveDir, chunk).empty()); }

    // What PlaybackService does for a tail whose archive read is needed.
    void startTail(chl::PlaybackQueryId query_id,
                   chl::TailPosition const& after,
                   uint32_t max_events,
                   chl::EventOrderPoint const& story_bound,
                   uint64_t end,
                   std::vector<chl::Event> hot = {},
                   std::vector<chl::HoldingBack> holding_back = {},
                   chl::EventPredicate const& filter = {})
    {
        auto response = std::make_shared<chl::PlaybackQueryResponse>(query_id);
        response->events = std::move(hot);
        response->holding_back = std::move(holding_back);
        chl::TailQueryState tail{after, max_events, story_bound};
        ASSERT_EQ(chl::QueryResponseAgentTestAccess::stashTail(*agent, query_id, response, tail), chl::CL_SUCCESS);
        requestQueue.pushReadingRequest(new chl::ArchiveReadingRequest(agent.get(),
                                                                       query_id,
                                                                       "chronicle",
                                                                       "story",
                                                                       std::max<uint64_t>(after.time, 1),
                                                                       end,
                                                                       response,
                                                                       chl::ArchiveReadBound::after(after, max_events),
                                                                       filter));
    }
};

TEST_F(ArchiveRequestReplyTail, ReplayReadsOnlyArchiveMatches)
{
    publish(window(1, 2, {NS + 100, NS + 200}));
    publish(window(2, 3, {2 * NS + 100}));
    chl::EventPredicate filter;
    filter.event_ids = {{NS + 200, 5, 1}};
    startArchivedQuery({37}, NS, 3 * NS, nullptr, filter);

    auto response = waitReady({37}, 10s);
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(timesOf(response->events), (std::vector<uint64_t>{NS + 200}));
}

TEST_F(ArchiveRequestReplyTail, TailReadsOnlyArchiveMatches)
{
    publish(window(1, 2, {NS + 100, NS + 200}));
    publish(window(2, 3, {2 * NS + 100}));
    chl::EventPredicate filter;
    filter.event_ids = {{NS + 200, 5, 1}};
    startTail({38}, chl::TailPosition::FromTime(NS), 10, chl::EventOrderPoint::atTime(3 * NS), 3 * NS, {}, {}, filter);

    auto response = waitReady({38}, 10s);
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->status, chl::CL_SUCCESS);
    EXPECT_EQ(response->next, chl::TailPosition::FromTime(3 * NS));
    EXPECT_EQ(timesOf(response->events), (std::vector<uint64_t>{NS + 200}));
}

// Three archive files of two events each and max_events 2: the read stops
// after the first file, and the reply holds its two events and resumes at the
// second file's start. The keeper's event above the stop point waits.
TEST_F(ArchiveRequestReplyTail, BoundedReadStopsAtMaxEventsAndNextIsTheStopPoint)
{
    publish(window(1, 2, {1 * NS + 100, 1 * NS + 200}));
    publish(window(2, 3, {2 * NS + 100, 2 * NS + 200}));
    publish(window(3, 4, {3 * NS + 100, 3 * NS + 200}));

    startTail({31},
              chl::TailPosition::FromTime(1 * NS),
              2,
              chl::EventOrderPoint::atTime(10 * NS),
              10 * NS,
              {chl::Event(9 * NS, 2, 0, "hot")});
    auto response = waitReady({31}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(timesOf(response->events), (std::vector<uint64_t>{1 * NS + 100, 1 * NS + 200}));
    EXPECT_EQ(response->next, chl::TailPosition::FromTime(2 * NS));
    EXPECT_FALSE(response->next.has_id);
    EXPECT_EQ(response->frontier, 10 * NS);
    EXPECT_EQ(response->status, chl::CL_SUCCESS);
    EXPECT_TRUE(response->complete);
    EXPECT_TRUE(response->holding_back.empty());

    // the next call resumes at the stop point and reads the rest
    startTail({32},
              response->next,
              10,
              chl::EventOrderPoint::atTime(10 * NS),
              10 * NS,
              {chl::Event(9 * NS, 2, 0, "hot")});
    response = waitReady({32}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(timesOf(response->events),
              (std::vector<uint64_t>{2 * NS + 100, 2 * NS + 200, 3 * NS + 100, 3 * NS + 200, 9 * NS}));
    EXPECT_EQ(response->next, chl::TailPosition::FromTime(10 * NS));
}

// The bound counts only events after the position: a file read whole holds
// events at or before it, which are neither counted nor delivered.
TEST_F(ArchiveRequestReplyTail, EventsAtOrBeforeThePositionAreNotCountedOrDelivered)
{
    publish(window(1, 2, {1 * NS + 100, 1 * NS + 200, 1 * NS + 300}));
    publish(window(2, 3, {2 * NS + 100}));

    // after the first event of the first file; max_events 2 takes the other two
    auto after = chl::TailPosition::After(chl::Event(1 * NS + 100, 5, 0));
    startTail({33}, after, 2, chl::EventOrderPoint::atTime(10 * NS), 10 * NS);
    auto response = waitReady({33}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(timesOf(response->events), (std::vector<uint64_t>{1 * NS + 200, 1 * NS + 300}));
    EXPECT_EQ(response->next, chl::TailPosition::FromTime(2 * NS));
}

// A cut among the archived events of one file resumes at the last delivered
// event's identity.
TEST_F(ArchiveRequestReplyTail, CutInsideAFileResumesAtTheLastDeliveredEvent)
{
    publish(window(1, 2, {1 * NS + 100, 1 * NS + 200, 1 * NS + 300}));

    startTail({34}, chl::TailPosition::FromStart(), 2, chl::EventOrderPoint::atTime(10 * NS), 10 * NS);
    auto response = waitReady({34}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(timesOf(response->events), (std::vector<uint64_t>{1 * NS + 100, 1 * NS + 200}));
    EXPECT_EQ(response->next, chl::TailPosition::After(chl::Event(1 * NS + 200, 5, 1)));
    EXPECT_TRUE(response->next.has_id);
}

// An unreadable archive holds the tail at its position: no events, not even
// the keepers', next is the position, and the archive is named holding it
// back after the keepers.
TEST_F(ArchiveRequestReplyTail, ArchiveFailureHoldsTheTailAtItsPosition)
{
    std::filesystem::remove_all(archiveDir);

    auto after = chl::TailPosition::After(chl::Event(1 * NS, 5, 3));
    startTail({35},
              after,
              10,
              chl::EventOrderPoint::atTime(10 * NS),
              10 * NS,
              {chl::Event(9 * NS, 2, 0, "hot")},
              {chl::HoldingBack{"ServiceId{ofi+sockets:127.0.0.1:6666:21}", chl::HoldingBackReason::CLAIM}});
    auto response = waitReady({35}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(response->events.empty());
    EXPECT_EQ(response->next, after);
    EXPECT_TRUE(response->next.has_id);
    EXPECT_EQ(response->frontier, 10 * NS);
    EXPECT_EQ(response->status, chl::CL_SUCCESS); // a stall is not an error
    EXPECT_TRUE(response->complete);
    ASSERT_EQ(response->holding_back.size(), 2u);
    EXPECT_EQ(response->holding_back[0].reason, chl::HoldingBackReason::CLAIM);
    EXPECT_TRUE(response->holding_back[1].keeper.empty());
    EXPECT_EQ(response->holding_back[1].reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
}

TEST_F(ArchiveRequestReplyTail, KeepsRepliesForDifferentReaderSessionsWithTheSameQueryNumber)
{
    publish(window(1, 2, {NS + 100, NS + 200, NS + 300}));
    chl::PlaybackQueryId const first{37, {1, 2, 3, 4}};
    chl::PlaybackQueryId const second{37, {5, 6, 7, 8}};
    auto const bound = chl::EventOrderPoint::atTime(10 * NS);
    auto const after = chl::TailPosition::After(chl::Event(NS + 100, 5, 0));

    startTail(first, chl::TailPosition::FromStart(), 1, bound, 10 * NS);
    startTail(second, after, 1, bound, 10 * NS);

    auto secondReply = waitReady(second, std::chrono::seconds(10));
    ASSERT_NE(secondReply, nullptr);
    EXPECT_EQ(secondReply->query_id, second.id);
    EXPECT_EQ(secondReply->session, second.session);
    EXPECT_EQ(timesOf(secondReply->events), (std::vector<uint64_t>{NS + 200}));
    EXPECT_EQ(secondReply->next, chl::TailPosition::After(chl::Event(NS + 200, 5, 1)));

    auto firstReply = waitReady(first, std::chrono::seconds(10));
    ASSERT_NE(firstReply, nullptr);
    EXPECT_EQ(firstReply->query_id, first.id);
    EXPECT_EQ(firstReply->session, first.session);
    EXPECT_EQ(timesOf(firstReply->events), (std::vector<uint64_t>{NS + 100}));
    EXPECT_EQ(firstReply->next, after);
}

// A replay over the same files sets no bound and reads every file, as before.
TEST_F(ArchiveRequestReplyTail, ReplayReadsEveryFileWithNoBound)
{
    publish(window(1, 2, {1 * NS + 100, 1 * NS + 200}));
    publish(window(2, 3, {2 * NS + 100, 2 * NS + 200}));
    publish(window(3, 4, {3 * NS + 100, 3 * NS + 200}));

    startArchivedQuery({36}, 1 * NS, 10 * NS);
    auto response = waitReady({36}, std::chrono::seconds(10));
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->events.size(), 6u);
    EXPECT_TRUE(response->complete);
    EXPECT_EQ(response->next, chl::TailPosition{});
    EXPECT_EQ(response->frontier, 0u);
}

namespace
{
// Lets the wait for a held archive request expire, and checks that the
// response record is erased and its response freed.
void expireWait(chl::QueryResponseAgent& agent, chl::ArchiveReadingRequest const& held)
{
    EXPECT_EQ(agent.waitReadyOrDiscard(held.queryId, chl::rpc::RpcDeadline::after(5ms)), nullptr);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(agent), 0u);
    EXPECT_TRUE(held.responseIdentity.expired());
}

chl::TailQueryState heldTail() { return {chl::TailPosition::FromStart(), 2, chl::EventOrderPoint::atTime(100)}; }

// Stashes a tail response with one hot event and returns its bounded archive
// request. The test holds the request outside the queue, so it cannot
// complete during the wait.
chl::ArchiveReadingRequest holdTail(chl::QueryResponseAgent& agent, chl::PlaybackQueryId const& query)
{
    auto const tail = heldTail();
    auto response = std::make_shared<chl::PlaybackQueryResponse>(query);
    response->events.emplace_back(75, 1, 1, "old hot");
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashTail(agent, query, response, tail), chl::CL_SUCCESS);
    return chl::ArchiveReadingRequest(&agent,
                                      query,
                                      "chronicle",
                                      "story",
                                      1,
                                      100,
                                      response,
                                      chl::ArchiveReadBound::after(tail.after, tail.max_events));
}

constexpr uint64_t kTailStopPoint = 60;
} // namespace

// The waiter contends for the response mutex while its deadline is live.
// The archive worker can mark the record ready under that mutex after expiry.
TEST_F(ArchiveRequestReply, ReadyAfterDeadlineWhileWaitHeldIsDiscarded)
{
#ifndef NDEBUG
    chl::PlaybackQueryId const query{1};
    auto response = std::make_shared<chl::PlaybackQueryResponse>(query);
    response->events.emplace_back(75, 1, 1, "hot");
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, query, response, 1), chl::CL_SUCCESS);
    response.reset();

    auto const deadline = chl::rpc::RpcDeadline::after(500ms);
    // On assertion failure the lock releases before the future joins.
    std::future<std::shared_ptr<chl::PlaybackQueryResponse>> waiter;
    auto lock = chl::QueryResponseAgentTestAccess::lockResponses(*agent);
    waiter = std::async(std::launch::async, [&] { return agent->waitReadyOrDiscard(query, deadline); });
    while(!chl::QueryResponseAgentTestAccess::waitContended(*agent) && !deadline.expired())
        std::this_thread::sleep_for(1ms);
    ASSERT_TRUE(chl::QueryResponseAgentTestAccess::waitContended(*agent));
    ASSERT_FALSE(deadline.expired());
    std::this_thread::sleep_until(deadline.expiresAt());
    ASSERT_TRUE(deadline.expired());
    chl::QueryResponseAgentTestAccess::markReadyLocked(*agent, query);
    lock.unlock();
    EXPECT_EQ(waiter.get(), nullptr);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 0u);
#else
    GTEST_SKIP() << "the mutex contention observer is omitted from Release builds";
#endif
}

TEST_F(ArchiveRequestReply, DeadlineDiscardsReadyResponse)
{
    chl::PlaybackQueryId const query{1};
    auto response = std::make_shared<chl::PlaybackQueryResponse>(query);
    response->events.emplace_back(75, 1, 1, "hot");
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stashReady(*agent, query, response, 1), chl::CL_SUCCESS);
    response.reset();

    auto const deadline = chl::rpc::RpcDeadline::after(1ms);
    std::this_thread::sleep_for(2ms);
    ASSERT_TRUE(deadline.expired());
    EXPECT_EQ(agent->waitReadyOrDiscard(query, deadline), nullptr);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 0u);
}

TEST_F(ArchiveRequestReply, DeadlineDiscardsResponseBeforeArchiveCompletes)
{
    chl::PlaybackQueryId const query{1};
    auto response = std::make_shared<chl::PlaybackQueryResponse>(query);
    response->events.emplace_back(75, 1, 1, "hot");
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, query, response, 1), chl::CL_SUCCESS);
    chl::ArchiveReadingRequest held(agent.get(), query, "chronicle", "story", 1, 100, response);
    response.reset();

    // Hold the request outside the queue so the archive cannot complete during the wait.
    expireWait(*agent, held);

    chl::StoryChunk archived("chronicle", "story", 1, 1, 100);
    ASSERT_EQ(archived.insertEvent(chl::LogEvent{1, 50, 1, 1, "late"}), 1);
    EXPECT_EQ(agent->addArchivedEventsToQueryResponse(held.queryId, held.responseIdentity, {&archived}),
              chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 0u);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent,
                                                       query,
                                                       std::make_shared<chl::PlaybackQueryResponse>(query),
                                                       1),
              chl::CL_SUCCESS);
}

TEST_F(ArchiveRequestReply, LateArchiveCompletionLeavesReplacementUntouched)
{
    chl::PlaybackQueryId const query{1};
    auto original = std::make_shared<chl::PlaybackQueryResponse>(query);
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, query, original, 1), chl::CL_SUCCESS);
    chl::ArchiveReadingRequest held(agent.get(), query, "chronicle", "old", 1, 100, original);
    original.reset();
    expireWait(*agent, held);

    auto replacement = std::make_shared<chl::PlaybackQueryResponse>(query);
    replacement->events.emplace_back(75, 1, 1, "hot");
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, query, replacement, 1), chl::CL_SUCCESS);
    chl::ArchiveReadingRequest current(agent.get(), query, "chronicle", "new", 1, 100, replacement);
    auto const deadline = chl::rpc::RpcDeadline::after(10s);

    chl::StoryChunk late("chronicle", "old", 1, 1, 100);
    ASSERT_EQ(late.insertEvent(chl::LogEvent{1, 25, 1, 1, "late"}), 1);
    EXPECT_EQ(
            agent->addArchivedEventsToQueryResponse(held.queryId, held.responseIdentity, {&late}, chl::CL_ERR_UNKNOWN),
            chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(agent->takeReady(query), nullptr);
    EXPECT_TRUE(replacement->complete);
    ASSERT_EQ(replacement->events.size(), 1u);
    EXPECT_EQ(replacement->events.front().log_record(), "hot");

    chl::StoryChunk archived("chronicle", "new", 2, 1, 100);
    ASSERT_EQ(archived.insertEvent(chl::LogEvent{2, 50, 1, 1, "current"}), 1);
    ASSERT_EQ(agent->addArchivedEventsToQueryResponse(current.queryId, current.responseIdentity, {&archived}),
              chl::CL_SUCCESS);
    ASSERT_FALSE(deadline.expired());
    auto ready = agent->waitReadyOrDiscard(query, deadline);
    ASSERT_EQ(ready, replacement);
    EXPECT_TRUE(ready->complete);
    ASSERT_EQ(ready->events.size(), 2u);
    EXPECT_EQ(ready->events[0].log_record(), "current");
    EXPECT_EQ(ready->events[1].log_record(), "hot");
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 0u);
}

TEST_F(ArchiveRequestReplyTail, DeadlineDiscardsResponseBeforeArchiveCompletes)
{
    chl::PlaybackQueryId const query{1, {1, 2, 3, 4}};
    auto const held = holdTail(*agent, query);
    expireWait(*agent, held);

    chl::StoryChunk late("chronicle", "story", 1, 1, kTailStopPoint);
    ASSERT_EQ(late.insertEvent(chl::LogEvent{1, 50, 1, 1, "late"}), 1);
    EXPECT_EQ(agent->addArchivedEventsToQueryResponse(held.queryId,
                                                      held.responseIdentity,
                                                      {&late},
                                                      chl::CL_SUCCESS,
                                                      kTailStopPoint),
              chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 0u);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashTail(*agent,
                                                           query,
                                                           std::make_shared<chl::PlaybackQueryResponse>(query),
                                                           heldTail()),
              chl::CL_SUCCESS);
}

TEST_F(ArchiveRequestReplyTail, LateArchiveCompletionLeavesReplacementUntouched)
{
    chl::PlaybackQueryId const query{1, {1, 2, 3, 4}};
    auto const held = holdTail(*agent, query);
    expireWait(*agent, held);

    auto const tail = heldTail();
    auto replacement = std::make_shared<chl::PlaybackQueryResponse>(query);
    replacement->events.emplace_back(75, 1, 1, "new hot");
    ASSERT_EQ(chl::QueryResponseAgentTestAccess::stashTail(*agent, query, replacement, tail), chl::CL_SUCCESS);

    chl::StoryChunk late("chronicle", "story", 1, 1, kTailStopPoint);
    ASSERT_EQ(late.insertEvent(chl::LogEvent{1, 50, 1, 1, "late"}), 1);
    EXPECT_EQ(agent->addArchivedEventsToQueryResponse(held.queryId,
                                                      held.responseIdentity,
                                                      {&late},
                                                      chl::CL_SUCCESS,
                                                      kTailStopPoint),
              chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(agent->takeReady(query), nullptr);
    EXPECT_EQ(chl::QueryResponseAgentTestAccess::stashedCount(*agent), 1u);
    EXPECT_EQ(replacement->next, tail.after);
    EXPECT_EQ(replacement->frontier, 0u);
    ASSERT_EQ(replacement->events.size(), 1u);
    EXPECT_EQ(replacement->events.front().log_record(), "new hot");
}

// Deleting one QueryResponseAgent leaves the other agents of the same engine
// working (#707, #743). The player holds one agent per client receiver. Every
// agent sends receive_query_response through its engine's PlaybackRpcOwner,
// and two clients whose receivers use the same provider id share that RPC ID
// on the player's engine. Before #740 the agent's destructor deregistered it,
// and the next response of every other client's agent failed with HG_NOENTRY.
//
// Each fake client receiver runs on an engine of its own, with the provider id
// the client library uses, pulls the response the agent exposes and records
// its query id.
namespace
{
constexpr uint16_t kReceiverProvider = 57;

class FakeQueryReceiver
{
public:
    explicit FakeQueryReceiver(tl::engine& engine)
        : engine_(engine)
    {
        procedure_ = engine_.define(
                "receive_query_response",
                [this](tl::request const& request, tl::bulk& source)
                {
                    std::vector<char> bytes(source.size());
                    auto target = engine_.expose({{bytes.data(), bytes.size()}}, tl::bulk_mode::write_only);
                    source.on(request.get_endpoint()) >> target;
                    chl::PlaybackQueryResponse response;
                    if(chl::rpc::deserializeBulk(bytes.data(), bytes.size(), response))
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        queries_.push_back(response.query_id);
                    }
                    request.respond(static_cast<uint64_t>(bytes.size()));
                },
                kReceiverProvider);
    }

    bool received(chl::ClientQueryId query)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::find(queries_.begin(), queries_.end(), query) != queries_.end();
    }

    bool waitFor(chl::ClientQueryId query, std::chrono::seconds timeout)
    {
        auto const until = std::chrono::steady_clock::now() + timeout;
        while(std::chrono::steady_clock::now() < until)
        {
            if(received(query))
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    }

private:
    tl::engine& engine_;
    tl::remote_procedure procedure_{};
    std::mutex mutex_;
    std::vector<chl::ClientQueryId> queries_;
};

chl::ServiceId receiverOf(tl::engine& engine)
{
    std::string const self = engine.self();
    auto const port = static_cast<uint16_t>(std::stoul(self.substr(self.rfind(':') + 1)));
    return chl::ServiceId(kProtocol, "127.0.0.1", port, kReceiverProvider);
}
} // namespace

TEST(QueryResponseAgentLifetime, DeletingAnotherClientsAgentLeavesThisOneWorking)
{
    ensureLogger();
    auto newEngine = []
    { return std::make_unique<tl::engine>(std::string(kProtocol) + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1); };
    auto stayingEngine = newEngine();
    auto leavingEngine = newEngine();
    FakeQueryReceiver stayingReceiver(*stayingEngine);
    FakeQueryReceiver leavingReceiver(*leavingEngine);

    auto owner = std::make_shared<chl::PlaybackRpcOwner>(newEngine(), chl::RpcTimeoutPolicy{});
    auto runtime = std::make_shared<chl::rpc::RpcRuntime>(6);
    owner->attach(runtime);
    owner->initializeProcedure();

    std::unique_ptr<chl::QueryResponseAgent> staying(
            chl::QueryResponseAgent::CreateQueryResponseAgent(owner, receiverOf(*stayingEngine)));
    chl::QueryResponseAgent* leaving =
            chl::QueryResponseAgent::CreateQueryResponseAgent(owner, receiverOf(*leavingEngine));
    ASSERT_NE(staying, nullptr);
    ASSERT_NE(leaving, nullptr);
    ASSERT_EQ(leaving->transferQueryResponseToClient(chl::PlaybackQueryResponse(chl::PlaybackQueryId{12})),
              chl::CL_SUCCESS);
    ASSERT_TRUE(leavingReceiver.waitFor(12, std::chrono::seconds(10)));

    delete leaving;

    EXPECT_EQ(staying->transferQueryResponseToClient(chl::PlaybackQueryResponse(chl::PlaybackQueryId{13})),
              chl::CL_SUCCESS);
    EXPECT_TRUE(stayingReceiver.waitFor(13, std::chrono::seconds(10)))
            << "the response of the agent that stayed did not arrive";
    EXPECT_FALSE(leavingReceiver.received(13));

    staying.reset();
    owner->quiesce();
    stayingEngine->finalize();
    leavingEngine->finalize();
}
