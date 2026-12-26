// How the player's archive readers wait for work. A request is read as soon as
// a reader is free, an idle agent wakes for nothing, and shutdown wakes every
// reader at once. A reader that sleeps and looks again made a replay that
// needs the archive wait up to a second before its read started.
//
// A read is counted through the request's bound: its acceptor runs once for
// the story's one archived event each time the request is read. Requests that
// can be in flight together read different stories: HDF5 crashes when two
// streams have the same archive file open.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include <thallium.hpp>

#include <ArchiveReadingAgent.h>
#include <ArchiveReadingRequestQueue.h>
#include <PlaybackQueryResponse.h>
#include <PlaybackRpcOwner.h>
#include <QueryResponseTransferAgent.h>
#include <ServiceId.h>
#include <StoryChunk.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>

#include "ArchiveTestSupport.h"

namespace chl = chronolog;
namespace tl = thallium;
using namespace std::chrono_literals;

namespace chronolog
{
struct QueryResponseAgentTestAccess
{
    static int
    stash(QueryResponseAgent& agent, PlaybackQueryId query, std::shared_ptr<PlaybackQueryResponse> const& response)
    {
        return agent.stashOwnedQueryResponse(query, response, false, 1);
    }
};
} // namespace chronolog

namespace
{
constexpr uint64_t NS = 1000000000ULL;
using Clock = std::chrono::steady_clock;

std::set<std::string> threadIds()
{
    std::set<std::string> ids;
    for(auto const& entry: std::filesystem::directory_iterator("/proc/self/task"))
        ids.insert(entry.path().filename().string());
    return ids;
}

struct ThreadUse
{
    uint64_t cpu_ns = 0;
    uint64_t wakeups = 0; // times the thread went to sleep
};

ThreadUse useOf(std::set<std::string> const& ids)
{
    ThreadUse total;
    for(auto const& id: ids)
    {
        std::ifstream schedstat("/proc/self/task/" + id + "/schedstat");
        uint64_t cpu = 0;
        schedstat >> cpu;
        total.cpu_ns += cpu;

        std::ifstream status("/proc/self/task/" + id + "/status");
        std::string word;
        while(status >> word)
        {
            if(word == "voluntary_ctxt_switches:")
            {
                uint64_t switches = 0;
                status >> switches;
                total.wakeups += switches;
            }
        }
    }
    return total;
}

class ArchiveReaderWait: public ::testing::Test
{
protected:
    void SetUp() override
    {
        static bool logger = false;
        if(!logger)
        {
            chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "archive_reader_wait_test_logger");
            logger = true;
        }
        archiveDir = std::filesystem::temp_directory_path() /
                     ("chronolog_archive_reader_wait_" + std::to_string(::getpid()));
        std::filesystem::remove_all(archiveDir);
        std::filesystem::create_directories(archiveDir);

        publishStory(0);

        owner = std::make_shared<chl::PlaybackRpcOwner>(
                std::make_unique<tl::engine>("ofi+sockets://127.0.0.1", THALLIUM_SERVER_MODE, true, 1),
                chl::RpcTimeoutPolicy{});
        agent.reset(
                chl::QueryResponseAgent::CreateQueryResponseAgent(owner,
                                                                  chl::ServiceId("ofi+sockets", "127.0.0.1", 1, 57)));
        ASSERT_NE(agent, nullptr);
    }

    void TearDown() override
    {
        readingAgent.reset();
        agent.reset();
        if(owner && owner->engine)
            owner->engine->finalize();
        owner.reset();
        std::filesystem::remove_all(archiveDir);
    }

    static std::string storyName(int story) { return "story" + std::to_string(story); }

    void publishStory(int story)
    {
        chl::StoryChunk window("chronicle", storyName(story), 1, NS, 2 * NS);
        window.insertEvent(chl::LogEvent(1, NS + 100, 5, 1, "r"));
        ASSERT_FALSE(chl::test::publishWindow(archiveDir, window).empty());
    }

    void start(int streams)
    {
        readingAgent = std::make_unique<chl::ArchiveReadingAgent>(requests, archiveDir.string());
        readingAgent->startArchiveReading(streams);
    }

    std::shared_ptr<chl::PlaybackQueryResponse> stash(chl::PlaybackQueryId id)
    {
        auto response = std::make_shared<chl::PlaybackQueryResponse>(id);
        EXPECT_EQ(chl::QueryResponseAgentTestAccess::stash(*agent, id, response), chl::CL_SUCCESS);
        return response;
    }

    void push(chl::ArchiveReadingRequestQueue& queue,
              chl::PlaybackQueryId id,
              std::shared_ptr<chl::PlaybackQueryResponse> const& response,
              std::atomic<int>& reads,
              int story = 0)
    {
        chl::ArchiveReadBound bound{10,
                                    [&reads](chl::LogEvent const&)
                                    {
                                        ++reads;
                                        return true;
                                    }};
        queue.pushReadingRequest(new chl::ArchiveReadingRequest(agent.get(),
                                                                id,
                                                                "chronicle",
                                                                storyName(story),
                                                                NS,
                                                                2 * NS,
                                                                response,
                                                                std::move(bound)));
    }

    std::shared_ptr<chl::PlaybackQueryResponse> waitReady(chl::PlaybackQueryId id, std::chrono::milliseconds timeout)
    {
        return agent->waitReadyOrDiscard(id, chl::rpc::RpcDeadline::after(timeout));
    }

    // One counter per request. The readers write them until they are joined,
    // so they outlive readingAgent however a test ends.
    std::vector<std::atomic<int>> reads = std::vector<std::atomic<int>>(1000);
    std::filesystem::path archiveDir;
    std::shared_ptr<chl::PlaybackRpcOwner> owner;
    std::unique_ptr<chl::QueryResponseAgent> agent;
    chl::ArchiveReadingRequestQueue requests;
    std::unique_ptr<chl::ArchiveReadingAgent> readingAgent;
};

TEST_F(ArchiveReaderWait, RequestToAnIdleAgentIsAnsweredAtOnce)
{
    start(1);
    std::mt19937 random(1234);
    std::uniform_int_distribution<int> pause(10, 100);

    for(uint32_t i = 1; i <= 20; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(pause(random)));
        auto response = stash({i});
        auto const pushed = Clock::now();
        push(requests, {i}, response, reads[0]);
        ASSERT_NE(waitReady({i}, 5000ms), nullptr);
        ASSERT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - pushed).count(), 100)
                << "request " << i;
    }
    EXPECT_EQ(reads[0].load(), 20);
}

TEST_F(ArchiveReaderWait, ShutdownOfAnIdleAgentDoesNotWaitForASleep)
{
    start(4);
    std::this_thread::sleep_for(100ms);

    auto const began = Clock::now();
    readingAgent->shutdownArchiveReading();
    EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - began).count(), 100);
    EXPECT_EQ(readingAgent->nativeHandleCount(), 0u);
}

TEST_F(ArchiveReaderWait, IdleAgentDoesNotWakeUp)
{
    auto const before = threadIds();
    start(4);
    std::set<std::string> readers;
    for(auto const& id: threadIds())
        if(before.count(id) == 0)
            readers.insert(id);
    ASSERT_GE(readers.size(), 4u);
    std::this_thread::sleep_for(200ms);

    ThreadUse const first = useOf(readers);
    std::this_thread::sleep_for(1100ms);
    ThreadUse const last = useOf(readers);

    // A reader that polls once a second wakes at least once per stream here,
    // and a scheduler that spins uses the whole second of CPU time.
    EXPECT_LE(last.wakeups - first.wakeups, 1u);
    EXPECT_LT(last.cpu_ns - first.cpu_ns, 20000000u);
}

// Rounds, so the queue runs empty and fills again many times: a request that
// is missed by a reader going to sleep shows as a round that is not answered.
TEST_F(ArchiveReaderWait, RequestsFromSeveralThreadsAreEachReadOnce)
{
    constexpr int kThreads = 4, kRounds = 10, kPerRound = 25;
    constexpr int kTotal = kThreads * kRounds * kPerRound;
    for(int story = 1; story < kTotal; ++story) publishStory(story);
    ASSERT_EQ(reads.size(), static_cast<std::size_t>(kTotal));
    start(2);
    std::atomic<int> answered{0};
    auto const deadline = Clock::now() + 5s;

    // A round starts when the one before is answered, so its requests arrive at
    // readers that have nothing to do.
    for(int round = 0; round < kRounds && answered.load() == round * kThreads * kPerRound; ++round)
    {
        std::vector<std::thread> producers;
        for(int t = 0; t < kThreads; ++t)
        {
            producers.emplace_back(
                    [&, base = (round * kThreads + t) * kPerRound]
                    {
                        for(int i = base; i < base + kPerRound; ++i)
                        {
                            chl::PlaybackQueryId const id{static_cast<uint32_t>(i + 1)};
                            push(requests, id, stash(id), reads[i], i);
                        }
                    });
        }
        for(auto& producer: producers) producer.join();

        for(int i = round * kThreads * kPerRound; i < (round + 1) * kThreads * kPerRound; ++i)
        {
            auto const left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
            if(left <= 0ms)
                break;
            auto response = waitReady({static_cast<uint32_t>(i + 1)}, left);
            if(response && response->events.size() == 1)
                ++answered;
        }
    }
    // no read is left running when the counts are checked
    readingAgent->shutdownArchiveReading();

    ASSERT_EQ(answered.load(), kTotal) << "not every request was answered within 5 s";
    for(int i = 0; i < kTotal; ++i) EXPECT_EQ(reads[i].load(), 1) << "request " << i + 1;
}

// Counts reads only. It does not check replies: a request pushed after the
// readers stopped is deleted with the queue and gets none.
TEST_F(ArchiveReaderWait, ShutdownWhileRequestsArriveNeitherHangsNorReadsTwice)
{
    constexpr int kIterations = 200, kPerIteration = 20;
    std::mt19937 random(99);
    std::uniform_int_distribution<int> delay_us(0, 2000);
    auto const deadline = Clock::now() + 5s;
    int total_reads = 0;
    for(int story = 1; story < kPerIteration; ++story) publishStory(story);

    for(int iteration = 0; iteration < kIterations; ++iteration)
    {
        ASSERT_LT(Clock::now(), deadline) << "only " << iteration << " shutdowns in 5 s";
        chl::ArchiveReadingRequestQueue queue;
        for(auto& count: reads) count = 0;
        std::thread producer;
        {
            chl::ArchiveReadingAgent reading(queue, archiveDir.string());
            reading.startArchiveReading(2);
            producer = std::thread(
                    [&]
                    {
                        for(int i = 0; i < kPerIteration; ++i)
                        {
                            chl::PlaybackQueryId const id{static_cast<uint32_t>(i + 1)};
                            push(queue, id, std::make_shared<chl::PlaybackQueryResponse>(id), reads[i], i);
                            std::this_thread::sleep_for(50us);
                        }
                    });
            std::this_thread::sleep_for(std::chrono::microseconds(delay_us(random)));
            reading.shutdownArchiveReading();
            producer.join();
        }
        for(int i = 0; i < kPerIteration; ++i)
        {
            ASSERT_LE(reads[i].load(), 1) << "iteration " << iteration << " request " << i + 1;
            total_reads += reads[i].load();
        }
    }
    EXPECT_GT(total_reads, 0);
}

TEST_F(ArchiveReaderWait, RequestsLeftInTheQueueAreDeletedWithIt)
{
    auto token = std::make_shared<int>(0);
    {
        chl::ArchiveReadingRequestQueue queue;
        chl::ArchiveReadBound bound{1, [token](chl::LogEvent const&) { return true; }};
        queue.pushReadingRequest(
                new chl::ArchiveReadingRequest(agent.get(),
                                               {1},
                                               "chronicle",
                                               storyName(0),
                                               NS,
                                               2 * NS,
                                               std::make_shared<chl::PlaybackQueryResponse>(chl::PlaybackQueryId{1}),
                                               std::move(bound)));
        ASSERT_EQ(token.use_count(), 2);
    }
    EXPECT_EQ(token.use_count(), 1) << "the queue did not delete the request left in it";
}
} // namespace
