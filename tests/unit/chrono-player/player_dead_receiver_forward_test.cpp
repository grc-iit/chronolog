// A reader SIGKILLed after receive_query_response has started used to leave
// the player's reply send inside an untimed forward. Each case forks a child
// that owns the player MID, and that child forks the receiver so the kill is
// a real process death. The parent bounds the child, so a hang fails the
// test instead of stalling ctest.
#include "PlaybackQueryTestSupport.h"
#include <PlaybackRpcOwner.h>
#include <QueryResponseTransferAgent.h>
#include <chrono_monitor.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace std::chrono_literals;
namespace rpc = chronolog::rpc;

namespace
{
constexpr uint16_t kDeadProvider = 59;
constexpr uint16_t kLiveProvider = 61;
constexpr std::size_t kHandlerPayloadBytes = 256 * 1024;
constexpr std::size_t kPullPayloadBytes = 8 * 1024 * 1024;
constexpr auto kDeadline = 2s;
constexpr auto kMargin = 3s;
constexpr auto kChildBudget = 20s;

struct ReceiverShared
{
    std::atomic<unsigned> handlerStarted{0};
    std::atomic<unsigned> pullStarted{0};
};

struct CaseResult
{
    int setupOk = 0;
    int returned = 0;
    int64_t elapsedMs = -1;
    int status = 0;
    int hasReply = 0;
    unsigned permitAfter = 99;
    unsigned parkedAfter = 0;
    int warningCount = 0;
    int laterQueryOk = 0;
    bool quiesced = false;
    int drainStatus = -1;
    char error[192]{};
};

struct CaseParam
{
    char const* protocol;
    char const* killMode;
    bool stopWhilePosted = false;
};

void writeAll(int fd, void const* data, std::size_t size)
{
    auto const* bytes = static_cast<char const*>(data);
    while(size)
    {
        ssize_t n = ::write(fd, bytes, size);
        if(n <= 0)
            _exit(111);
        bytes += n;
        size -= static_cast<std::size_t>(n);
    }
}

bool readAll(int fd, void* data, std::size_t size)
{
    auto* bytes = static_cast<char*>(data);
    while(size)
    {
        ssize_t n = ::read(fd, bytes, size);
        if(n <= 0)
            return false;
        bytes += n;
        size -= static_cast<std::size_t>(n);
    }
    return true;
}

void fillError(CaseResult& result, char const* text) { std::snprintf(result.error, sizeof(result.error), "%s", text); }

std::size_t countOccurrences(std::string const& text, std::string const& needle)
{
    std::size_t count = 0;
    for(auto pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) ++count;
    return count;
}

[[noreturn]] void
runDeadReceiver(std::string const& protocol, std::string const& killMode, int readyFd, ReceiverShared* shared)
{
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    if(getppid() == 1)
        _exit(2);
    thallium::engine server(protocol + "://127.0.0.1:0", THALLIUM_SERVER_MODE, true, 1);
    server.define(
            "receive_query_response",
            [&](thallium::request const& request, thallium::bulk& source)
            {
                shared->handlerStarted.store(1, std::memory_order_release);
                if(killMode == "pull")
                {
                    try
                    {
                        std::vector<char> bytes(source.size());
                        auto target = server.expose({{bytes.data(), bytes.size()}}, thallium::bulk_mode::write_only);
                        // pull_to posts the transfer and returns before it
                        // finishes. The flag is set only after that post, so
                        // the parent kills this reader while the pull is in
                        // flight rather than before it starts.
                        auto pull = source.on(request.get_endpoint()).pull_to(target);
                        shared->pullStarted.store(1, std::memory_order_release);
                        pull.wait();
                    }
                    catch(...)
                    {}
                }
                for(;;) std::this_thread::sleep_for(1s);
            },
            kDeadProvider);
    std::string const address = server.self();
    uint32_t const length = static_cast<uint32_t>(address.size());
    writeAll(readyFd, &length, sizeof(length));
    writeAll(readyFd, address.data(), address.size());
    close(readyFd);
    for(;;) std::this_thread::sleep_for(1s);
}

class LiveReceiver: public thallium::provider<LiveReceiver>
{
public:
    LiveReceiver(thallium::engine& engine, uint16_t providerId)
        : thallium::provider<LiveReceiver>(engine, providerId)
        , engine_(engine)
    {
        define("receive_query_response", &LiveReceiver::receive);
    }
    void receive(thallium::request const& request, thallium::bulk& source)
    {
        std::vector<char> bytes(source.size());
        auto target = engine_.expose({{bytes.data(), bytes.size()}}, thallium::bulk_mode::write_only);
        source.on(request.get_endpoint()) >> target;
        request.respond(static_cast<uint64_t>(bytes.size()));
    }

private:
    thallium::engine& engine_;
};

void runCase(CaseParam const& param, CaseResult& result)
{
    setenv("FI_TCP_IFACE", "lo", 1);
    chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::warn, "player_dead_receiver_forward");
    std::string const protocol = param.protocol;
    std::string const killMode = param.killMode;

    auto* shared = static_cast<ReceiverShared*>(
            mmap(nullptr, sizeof(ReceiverShared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    if(shared == MAP_FAILED)
    {
        fillError(result, "mmap receiver flags");
        return;
    }
    new(shared) ReceiverShared;
    int ready[2];
    if(pipe(ready) != 0)
    {
        fillError(result, "pipe");
        return;
    }
    pid_t const receiver = fork();
    if(receiver < 0)
    {
        fillError(result, "fork receiver");
        return;
    }
    if(receiver == 0)
    {
        close(ready[0]);
        runDeadReceiver(protocol, killMode, ready[1], shared);
    }
    close(ready[1]);
    uint32_t addressLength = 0;
    if(!readAll(ready[0], &addressLength, sizeof(addressLength)) || addressLength == 0 || addressLength > 256)
    {
        fillError(result, "receiver address");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }
    std::string address(addressLength, '\0');
    if(!readAll(ready[0], address.data(), address.size()))
    {
        fillError(result, "receiver address bytes");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }
    close(ready[0]);
    auto const deadPort = static_cast<uint16_t>(std::stoul(address.substr(address.rfind(':') + 1)));
    chronolog::ServiceId const deadRoute(protocol, "127.0.0.1", deadPort, kDeadProvider);

    auto generation = std::make_shared<rpc::NativeProcessGeneration>(2);
    auto playerRuntime = std::make_shared<rpc::RpcRuntime>(6);
    chronolog::RpcTimeoutPolicy policy;
    policy.attempt_ms = 2000;
    policy.transfer_ms = 2000;
    auto const replayBudget = param.stopWhilePosted ? 60s : kDeadline;
    policy.replay_ms = std::chrono::duration_cast<std::chrono::milliseconds>(replayBudget).count();
    auto owner = chronolog::PlaybackRpcOwner::Prepare(playerRuntime,
                                                      policy,
                                                      std::make_unique<rpc::NativeMidRuntime>(generation));
    if(owner->initialize({protocol + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}) != chronolog::CL_SUCCESS)
    {
        fillError(result, "player initialize");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }

    rpc::NativeMidRuntime liveMid(generation);
    if(liveMid.initialize({protocol + "://127.0.0.1:0", MARGO_SERVER_MODE, 1}) != chronolog::CL_SUCCESS)
    {
        fillError(result, "live receiver initialize");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }
    auto liveEngine = liveMid.engine();
    auto live = std::make_unique<LiveReceiver>(*liveEngine, kLiveProvider);
    auto const liveRoute = chronolog::test::loopbackServiceOf(*liveEngine, protocol, kLiveProvider);

    std::unique_ptr<chronolog::QueryResponseAgent> agent(
            chronolog::QueryResponseAgent::CreateQueryResponseAgent(owner, deadRoute));
    if(!agent)
    {
        fillError(result, "dead route agent");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }

    constexpr uint32_t kQueryId = 7001;
    auto response = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{kQueryId});
    std::size_t const payloadBytes = killMode == "pull" ? kPullPayloadBytes : kHandlerPayloadBytes;
    response->events.emplace_back(1, 1, 1, std::string(payloadBytes, 'd'));
    auto permit = owner->responseSources.acquire();
    auto reservation = playerRuntime->reserve(rpc::RpcDeadline::after(kDeadline));
    if(!permit || !reservation)
    {
        fillError(result, "reserve first send");
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        return;
    }

    testing::internal::CaptureStdout();
    auto const started = std::chrono::steady_clock::now();
    std::atomic<bool> sendDone{false};
    rpc::RpcResult<uint64_t> sendResult{chronolog::CL_ERR_UNKNOWN, false, std::nullopt};
    std::thread sender(
            [&]
            {
                sendResult = agent->transferOwnedQueryResponse(response,
                                                               std::move(reservation),
                                                               std::move(*permit),
                                                               rpc::RpcDeadline::after(replayBudget));
                result.elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                           std::chrono::steady_clock::now() - started)
                                           .count();
                sendDone.store(true, std::memory_order_release);
            });

    auto const handlerUntil = std::chrono::steady_clock::now() + 10s;
    while(!shared->handlerStarted.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < handlerUntil)
        std::this_thread::sleep_for(1ms);
    if(!shared->handlerStarted.load(std::memory_order_acquire))
    {
        fillError(result, "handler did not start");
        testing::internal::GetCapturedStdout();
        kill(receiver, SIGKILL);
        waitpid(receiver, nullptr, 0);
        _exit(3);
    }
    if(killMode == "pull")
    {
        auto const pullUntil = std::chrono::steady_clock::now() + 10s;
        while(!shared->pullStarted.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < pullUntil)
            std::this_thread::sleep_for(1ms);
        if(!shared->pullStarted.load(std::memory_order_acquire))
        {
            fillError(result, "pull did not start");
            testing::internal::GetCapturedStdout();
            kill(receiver, SIGKILL);
            waitpid(receiver, nullptr, 0);
            _exit(3);
        }
    }

    result.setupOk = 1;
    kill(receiver, SIGKILL);
    waitpid(receiver, nullptr, 0);

    if(param.stopWhilePosted)
    {
        // Both player-side budgets are 2 s. Allow another 2 s for scheduling
        // and native completion, well before the 60 s replay deadline.
        result.quiesced = owner->quiesceQueries(rpc::RpcDeadline::after(6s));
    }

    auto const bound = kDeadline + kMargin;
    while(!sendDone.load(std::memory_order_acquire) && std::chrono::steady_clock::now() - started < bound)
        std::this_thread::sleep_for(5ms);
    if(sendDone.load(std::memory_order_acquire))
    {
        sender.join();
        result.returned = 1;
        result.status = sendResult.status;
        result.hasReply = sendResult.reply.has_value() ? 1 : 0;
    }
    else
    {
        fillError(result, "forward still blocked past deadline and margin");
        _exit(3);
    }

    // The invoke waiter returns at the 2 s reservation deadline. The posted
    // forward waits for the replay time left plus transfer_ms and attempt_ms,
    // about 6 s here, and only then parks and releases the permit.
    if(!param.stopWhilePosted)
    {
        auto const settleUntil = std::chrono::steady_clock::now() + 8s;
        while(owner->responseSources.used() != 0 && std::chrono::steady_clock::now() < settleUntil)
            std::this_thread::sleep_for(5ms);
    }
    std::string const captured = testing::internal::GetCapturedStdout();
    result.permitAfter = owner->responseSources.used();
    result.parkedAfter = static_cast<unsigned>(owner->unsettledSources.size());
    result.warningCount =
            static_cast<int>(countOccurrences(captured, "query 7001 bulk send ended without a response; retaining"));

    if(!param.stopWhilePosted)
    {
        auto laterPermit = owner->responseSources.acquire();
        auto laterReservation = playerRuntime->reserve(rpc::RpcDeadline::after(5s));
        std::unique_ptr<chronolog::QueryResponseAgent> liveAgent(
                chronolog::QueryResponseAgent::CreateQueryResponseAgent(owner, liveRoute));
        auto later = std::make_shared<chronolog::PlaybackQueryResponse>(chronolog::PlaybackQueryId{7002});
        later->events.emplace_back(1, 1, 1, std::string(4096, 's'));
        if(laterPermit && laterReservation && liveAgent)
        {
            auto const laterResult = liveAgent->transferOwnedQueryResponse(later,
                                                                           std::move(laterReservation),
                                                                           std::move(*laterPermit),
                                                                           rpc::RpcDeadline::after(5s));
            result.laterQueryOk = laterResult.status == chronolog::CL_SUCCESS && laterResult.reply ? 1 : 0;
        }
    }

    // The provider and the engine copy each hold a thallium reference on the
    // live MID. finalize waits for running handlers; awaitApplicationReferences
    // then waits until those holders are gone.
    live.reset();
    liveMid.finalize();
    liveEngine.reset();
    liveMid.awaitApplicationReferences();
    liveMid.cleanup();
    agent.reset();
    owner->quiesce();
    owner->retirementReady = true;
    result.drainStatus = playerRuntime->drain(rpc::RpcDeadline::after(5s));
}

bool waitChild(pid_t pid, std::chrono::milliseconds budget, int& status)
{
    auto const until = std::chrono::steady_clock::now() + budget;
    for(;;)
    {
        pid_t const got = waitpid(pid, &status, WNOHANG);
        if(got == pid)
            return true;
        if(got < 0)
            return false;
        if(std::chrono::steady_clock::now() >= until)
            return false;
        std::this_thread::sleep_for(20ms);
    }
}

std::string caseName(testing::TestParamInfo<CaseParam> const& info)
{
    std::string name = std::string(info.param.protocol) + "_" + info.param.killMode;
    for(char& ch: name)
        if(ch == '+')
            ch = '_';
    if(info.param.stopWhilePosted)
        name += "_quiesce";
    return name;
}
} // namespace

class DeadReceiverForward: public testing::TestWithParam<CaseParam>
{
};

TEST_P(DeadReceiverForward, ParksAndReleasesWhenTheReaderDiesAfterTheHandlerStarts)
{
    void* const mapped = mmap(nullptr, sizeof(CaseResult), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    auto* result = new(mapped) CaseResult;
    pid_t const child = fork();
    ASSERT_GE(child, 0);
    if(child == 0)
    {
        runCase(GetParam(), *result);
        _exit(result->setupOk ? 0 : 3);
    }
    int status = 0;
    if(!waitChild(child, std::chrono::duration_cast<std::chrono::milliseconds>(kChildBudget), status))
    {
        kill(child, SIGKILL);
        waitpid(child, &status, 0);
        ADD_FAILURE() << "case child exceeded "
                      << std::chrono::duration_cast<std::chrono::milliseconds>(kChildBudget).count()
                      << " ms; returned=" << result->returned << " elapsed_ms=" << result->elapsedMs
                      << " permit=" << result->permitAfter << " parked=" << result->parkedAfter
                      << " error=" << (result->error[0] ? result->error : "-");
        munmap(result, sizeof(CaseResult));
        return;
    }
    EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0) << "child status " << status;
    EXPECT_EQ(result->setupOk, 1) << result->error;
    EXPECT_EQ(result->returned, 1) << result->error;
    EXPECT_GE(result->elapsedMs, 0);
    EXPECT_LT(result->elapsedMs, std::chrono::duration_cast<std::chrono::milliseconds>(kDeadline + kMargin).count())
            << "forward returned after the deadline and margin";
    EXPECT_EQ(result->status, chronolog::CL_ERR_OUTCOME_UNCONFIRMED);
    // The invoke waiter returns at the reservation deadline. The worker
    // keeps the posted forward until the longer forward bound, then parks.
    EXPECT_EQ(result->permitAfter, 0u);
    EXPECT_EQ(result->parkedAfter, 1u);
    EXPECT_EQ(result->warningCount, 1);
    if(GetParam().stopWhilePosted)
        EXPECT_TRUE(result->quiesced) << "query quiescence exceeded transfer_ms + attempt_ms + 2 s";
    else
        EXPECT_EQ(result->laterQueryOk, 1);
    EXPECT_EQ(result->drainStatus, chronolog::CL_SUCCESS);
    munmap(result, sizeof(CaseResult));
}

INSTANTIATE_TEST_SUITE_P(Transports,
                         DeadReceiverForward,
                         testing::Values(CaseParam{"ofi+sockets", "handler"},
                                         CaseParam{"ofi+sockets", "pull"},
                                         CaseParam{"ofi+tcp", "handler"},
                                         CaseParam{"ofi+tcp", "pull"},
                                         CaseParam{"ofi+sockets", "handler", true},
                                         CaseParam{"ofi+tcp", "handler", true}),
                         caseName);
