#include <gtest/gtest.h>

#include <ClientPortalService.h>
#include <InMemoryCatalogStore.h>
#include <KeeperRegistry.h>
#include <NativeRuntime.h>
#include <TaskClaimWire.h>
#include <VisorClientPortal.h>
#include <chrono_monitor.h>
#include <chronolog_client.h>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include <algorithm>
#include <tuple>
#include <vector>
#include <iostream>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

namespace
{
using namespace chronolog;
using namespace std::chrono_literals;
namespace tl = thallium;

constexpr uint16_t providerId = 40;
constexpr ClientId renewalClient = 100;
constexpr ClientId claimClient = 999;
constexpr uint32_t maxSeconds = 120;
constexpr uint64_t epochNs = 1'800'000'000'000'000'000;
std::string const chronicle = "chronicle";
std::string const task = "melt/temperature=1350";

class ClaimStore: public InMemoryCatalogStore
{
public:
    std::atomic<unsigned> calls{0};
    std::atomic<bool> slowClaim{false};
    std::atomic<bool> holdClaim{false};
    std::atomic<bool> throwOnCall{false};

    TaskClaimReply claimTask(TaskClaimRequest const& request, uint64_t now) override
    {
        entered();
        if(slowClaim)
            std::this_thread::sleep_for(2s);
        while(holdClaim) std::this_thread::sleep_for(1ms);
        return InMemoryCatalogStore::claimTask(request, now);
    }

    TaskClaimReply extendTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   uint64_t seconds,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        entered();
        return InMemoryCatalogStore::extendTaskClaim(chronicle, task, number, seconds, note, now);
    }

    TaskClaimReply finishTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   TaskClaimState state,
                                   std::optional<EventId> const& result,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        entered();
        return InMemoryCatalogStore::finishTaskClaim(chronicle, task, number, state, result, note, now);
    }

    TaskClaimReply
    releaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number, uint64_t now) override
    {
        entered();
        return InMemoryCatalogStore::releaseTaskClaim(chronicle, task, number, now);
    }

    TaskClaimReply takeOverTask(TaskClaimRequest const& request, uint64_t now) override
    {
        entered();
        return InMemoryCatalogStore::takeOverTask(request, now);
    }

    TaskClaimList listTaskClaims(TaskClaimQuery const& query, uint64_t now) override
    {
        entered();
        return InMemoryCatalogStore::listTaskClaims(query, now);
    }

private:
    void entered()
    {
        ++calls;
        if(throwOnCall)
            throw std::runtime_error("catalog error");
    }
};

template <typename Ready>
bool waitUntilReady(Ready ready, std::chrono::milliseconds limit)
{
    auto const deadline = std::chrono::steady_clock::now() + limit;
    while(!ready() && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(1ms);
    return ready();
}

class TaskClaimPortal: public ::testing::Test
{
protected:
    explicit TaskClaimPortal(std::string protocol = "ofi+tcp")
        : protocol(std::move(protocol))
    {}

    std::string const protocol;
    std::shared_ptr<ClaimStore> store = std::make_shared<ClaimStore>();
    VisorClientPortal portal{store};
    std::shared_ptr<rpc::NativeProcessGeneration> generation = std::make_shared<rpc::NativeProcessGeneration>(2);
    rpc::NativeMidRuntime native{generation};
    rpc::NativeMidRuntime caller{generation};
    std::shared_ptr<tl::engine> server;
    std::shared_ptr<tl::engine> client;
    tl::provider_handle handle;
    TaskClaimRequest request{chronicle, task, "agent", 60, "job 42", "request-1"};
    std::atomic<uint64_t> clockReads{0};

    void SetUp() override
    {
        ASSERT_EQ(store->insertChronicle(catalogChronicleIdOf(chronicle), chronicle), CL_SUCCESS);
        CatalogSnapshot snapshot;
        ASSERT_EQ(portal.LoadCatalog(snapshot), CL_SUCCESS);
        portal.core()->taskClaimMaxSecs = maxSeconds;
        portal.core()->taskClock = [this] { return epochNs + clockReads++; };

        RPCProviderConf conf;
        conf.SERVICE_PROVIDER_ID = providerId;
        ASSERT_EQ(native.initialize({protocol + "://127.0.0.1:0", MARGO_SERVER_MODE, 2}), CL_SUCCESS);
        server = native.engine();
        ASSERT_EQ(portal.core()->StartOwnedServices(conf, nullptr, server), CL_SUCCESS);
        portal.core()->leases.addClient(renewalClient, 300);
        ASSERT_EQ(caller.initialize({protocol, MARGO_CLIENT_MODE, 1}), CL_SUCCESS);
        client = caller.engine();
        handle = tl::provider_handle(client->lookup(server->self()), providerId);
    }

    void TearDown() override
    {
        store->holdClaim = false;
        handle = tl::provider_handle{};
        client.reset();
        caller.cleanup();
        portal.ShutdownServices();
        if(server)
        {
            native.finalize();
            portal.core()->releaseOwnedServices();
            server.reset();
            EXPECT_EQ(native.applicationReferences(), 0u);
            native.cleanup();
        }
    }

    template <typename Reply = TaskClaimReply, typename... Args>
    Reply call(char const* method, Args const&... args)
    {
        return client->define(method).on(handle).timed(4s, claimClient, args...);
    }

    TaskClaimReply extend(uint64_t number, uint64_t seconds, TaskClaimWireNote const& note = {})
    {
        return call("ExtendTaskClaim", chronicle, task, number, seconds, note);
    }

    TaskClaimList list(TaskClaimQuery const& query) { return call<TaskClaimList>("ListTaskClaims", query); }
};

TEST_F(TaskClaimPortal, AnswersWhileAnAcquireWaits)
{
    RpcTimeoutPolicy policy;
    policy.control_ms = 3000;
    // Each of the two waiting acquires takes a slot and a handler stream.
    portal.core()->bindRegistry(KeeperRegistry::Create(policy, 2));
    auto acquire = client->define("AcquireStory");
    auto renew = client->define("RenewAcquisitions").on(handle);
    tl::async_response first, second, renewed;
    std::unique_lock<std::mutex> busy(portal.core()->operationMutex);
    first = acquire.on(handle).async(renewalClient, chronicle, std::string("a"));
    second = acquire.on(handle).async(renewalClient, chronicle, std::string("b"));
    ASSERT_TRUE(waitUntilReady([&] { return portal.core()->requestsWaiting == 2; }, 1s));

    auto const start = std::chrono::steady_clock::now();
    renewed = renew.async(renewalClient, std::vector<StoryId>{});
    TaskClaimReply claimed = client->define("ClaimTask").on(handle).timed(1s, claimClient, request);
    EXPECT_EQ(claimed.status, CL_SUCCESS);
    ASSERT_TRUE(waitUntilReady([&] { return renewed.received(); }, 1s));
    RenewAcquisitionsResponseMsg renewal = renewed.wait();
    EXPECT_EQ(renewal.getErrorCode(), CL_SUCCESS);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
    EXPECT_FALSE(first.received());
    EXPECT_FALSE(second.received());
    busy.unlock();
    first.wait();
    second.wait();
}

TEST_F(TaskClaimPortal, ClaimsDoNotDelayRenewals)
{
    store->slowClaim = true;
    auto claim = client->define("ClaimTask").on(handle).timed_async(4s, claimClient, request);
    if(!waitUntilReady([&] { return store->calls == 1; }, 1s))
    {
        claim.wait();
        FAIL() << "ClaimTask did not reach the store";
    }

    auto const start = std::chrono::steady_clock::now();
    RenewAcquisitionsResponseMsg renewal =
            client->define("RenewAcquisitions").on(handle).timed(200ms, renewalClient, std::vector<StoryId>{});
    EXPECT_EQ(renewal.getErrorCode(), CL_SUCCESS);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 200ms);
    EXPECT_FALSE(claim.received());
    TaskClaimReply reply = claim.wait();
    EXPECT_EQ(reply.status, CL_SUCCESS);
}

TEST_F(TaskClaimPortal, RefusesTooLong)
{
    request.seconds = maxSeconds + 1;
    auto refused = call("ClaimTask", request);
    EXPECT_EQ(refused.status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(refused.now, epochNs);
    EXPECT_EQ(store->calls, 0u);

    --request.seconds;
    auto claimed = call("ClaimTask", request);
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    ASSERT_TRUE(claimed.claim);
    EXPECT_EQ(claimed.now, epochNs + 1);
    EXPECT_EQ(claimed.claim->claimed_at, claimed.now);
    EXPECT_EQ(claimed.left(), maxSeconds * uint64_t{1'000'000'000});
    auto const number = claimed.claim->number;
    EXPECT_EQ(extend(number, request.seconds + 1).status, CL_ERR_INVALID_ARG);
    request.after = number;
    request.request_id = "request-2";
    ++request.seconds;
    EXPECT_EQ(call("TakeOverTaskClaim", request).status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(store->calls, 1u);

    --request.seconds;
    EXPECT_EQ(extend(number, request.seconds).status, CL_SUCCESS);
    EXPECT_EQ(call("TakeOverTaskClaim", request).status, CL_SUCCESS);
    EXPECT_EQ(store->calls, 3u);
    EXPECT_EQ(clockReads, 6u);
}

TEST_F(TaskClaimPortal, ChecksItsInput)
{
    auto invalidRequest = [&](auto change)
    {
        auto invalid = request;
        change(invalid);
        EXPECT_EQ(call("ClaimTask", invalid).status, CL_ERR_INVALID_ARG);
        EXPECT_EQ(call("TakeOverTaskClaim", invalid).status, CL_ERR_INVALID_ARG);
    };
    invalidRequest([](auto& r) { r.chronicle.clear(); });
    invalidRequest([](auto& r) { r.task.clear(); });
    invalidRequest([](auto& r) { r.task.assign(kMaxTaskNameBytes + 1, 'x'); });
    invalidRequest([](auto& r) { r.task = "\xff"; });
    invalidRequest([](auto& r) { r.holder.clear(); });
    invalidRequest([](auto& r) { r.holder.assign(kMaxTaskHolderBytes + 1, 'x'); });
    invalidRequest([](auto& r) { r.holder = "\xff"; });
    invalidRequest([](auto& r) { r.note.assign(kMaxTaskNoteBytes + 1, 'x'); });
    invalidRequest([](auto& r) { r.note = "\xff"; });
    invalidRequest([](auto& r) { r.request_id.clear(); });
    invalidRequest([](auto& r) { r.request_id.assign(kMaxTaskRequestIdBytes + 1, 'x'); });
    invalidRequest([](auto& r) { r.request_id = "\xff"; });
    invalidRequest([](auto& r) { r.seconds = 0; });

    uint64_t const number = 1;
    auto change = [&](std::string const& name, std::string const& target)
    {
        EXPECT_EQ(call("ExtendTaskClaim", name, target, number, uint64_t{1}, TaskClaimWireNote{}).status,
                  CL_ERR_INVALID_ARG);
        EXPECT_EQ(call("FinishTaskClaim",
                       name,
                       target,
                       number,
                       TaskClaimState::Done,
                       TaskClaimWireResult{},
                       TaskClaimWireNote{})
                          .status,
                  CL_ERR_INVALID_ARG);
        EXPECT_EQ(call("ReleaseTaskClaim", name, target, number).status, CL_ERR_INVALID_ARG);
    };
    change("", task);
    change(chronicle, "");
    change(chronicle, std::string(kMaxTaskNameBytes + 1, 'x'));
    change(chronicle, "\xff");
    EXPECT_EQ(extend(number, 0).status, CL_ERR_INVALID_ARG);
    for(auto const& text: {std::string(kMaxTaskNoteBytes + 1, 'x'), std::string("\xff")})
    {
        TaskClaimWireNote const note{text};
        EXPECT_EQ(extend(number, 1, note).status, CL_ERR_INVALID_ARG);
        EXPECT_EQ(call("FinishTaskClaim", chronicle, task, number, TaskClaimState::Done, TaskClaimWireResult{}, note)
                          .status,
                  CL_ERR_INVALID_ARG);
    }
    EXPECT_EQ(call("FinishTaskClaim",
                   chronicle,
                   task,
                   number,
                   TaskClaimState::Held,
                   TaskClaimWireResult{},
                   TaskClaimWireNote{})
                      .status,
              CL_ERR_INVALID_ARG);

    auto invalidQuery = [&](auto change)
    {
        TaskClaimQuery query;
        query.chronicle = chronicle;
        change(query);
        EXPECT_EQ(list(query).status, CL_ERR_INVALID_ARG);
    };
    invalidQuery([](auto& q) { q.chronicle.clear(); });
    invalidQuery([](auto& q) { q.prefix.assign(kMaxTaskNameBytes + 1, 'x'); });
    invalidQuery([](auto& q) { q.prefix = "\xff"; });
    invalidQuery([](auto& q) { q.exact = true; });
    invalidQuery([](auto& q) { q.states = {static_cast<TaskClaimState>(0)}; });
    invalidQuery([](auto& q) { q.states = {static_cast<TaskClaimState>(255)}; });
    invalidQuery([](auto& q) { q.after.assign(kMaxTaskNameBytes + 1, 'x'); });
    invalidQuery([](auto& q) { q.after = "\xff"; });
    invalidQuery(
            [](auto& q)
            {
                q.exact = true;
                q.prefix = task;
                q.after = task;
            });
    invalidQuery([](auto& q) { q.limit = 0; });
    invalidQuery([](auto& q) { q.limit = kMaxTaskClaimListLimit + 1; });
    EXPECT_EQ(store->calls, 0u);
}

TEST_F(TaskClaimPortal, ShutdownAnswers)
{
    store->slowClaim = true;
    auto inFlight = client->define("ClaimTask").on(handle).timed_async(4s, claimClient, request);
    if(!waitUntilReady([&] { return store->calls == 1; }, 1s))
    {
        inFlight.wait();
        FAIL() << "ClaimTask did not reach the store";
    }

    portal.ShutdownServices();
    EXPECT_FALSE(portal.core()->quiesce(rpc::RpcDeadline::after(50ms)));
    auto later = request;
    later.task = "another task";
    later.request_id = "request-2";
    auto refused = call("ClaimTask", later);
    EXPECT_EQ(refused.status, CL_ERR_SHUTDOWN_INCOMPLETE);
    EXPECT_EQ(refused.request_id, later.request_id);
    TaskClaimReply claimed = inFlight.wait();
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    ASSERT_TRUE(claimed.claim);

    EXPECT_TRUE(portal.core()->quiesce(rpc::RpcDeadline::after(1s)));
    auto const number = claimed.claim->number;
    EXPECT_EQ(extend(number, 60).status, CL_ERR_SHUTDOWN_INCOMPLETE);
    EXPECT_EQ(call("FinishTaskClaim",
                   chronicle,
                   task,
                   number,
                   TaskClaimState::Done,
                   TaskClaimWireResult{},
                   TaskClaimWireNote{})
                      .status,
              CL_ERR_SHUTDOWN_INCOMPLETE);
    EXPECT_EQ(call("ReleaseTaskClaim", chronicle, task, number).status, CL_ERR_SHUTDOWN_INCOMPLETE);
    auto takeover = call("TakeOverTaskClaim", request);
    EXPECT_EQ(takeover.status, CL_ERR_SHUTDOWN_INCOMPLETE);
    EXPECT_EQ(takeover.request_id, request.request_id);
    EXPECT_EQ(list({chronicle, "", false, {}, ""}).status, CL_ERR_SHUTDOWN_INCOMPLETE);
    EXPECT_EQ(store->calls, 1u);
    EXPECT_EQ(clockReads, 1u);
}

TEST_F(TaskClaimPortal, LogsClientTextOnOneLine)
{
    ASSERT_EQ(chrono_monitor::initialize("console", "", LogLevel::info, "task_claim_portal"), 0);
    request.task = "work\nnext\r\t\xe2\x80\xa8";
    request.holder = "agent\"\\";
    testing::internal::CaptureStdout();
    auto reply = call("ClaimTask", request);
    bool const settled = portal.core()->quiesce(rpc::RpcDeadline::after(1s));
    std::fflush(stdout);
    auto const log = testing::internal::GetCapturedStdout();

    EXPECT_EQ(reply.status, CL_SUCCESS);
    EXPECT_TRUE(settled);
    EXPECT_EQ(std::count(log.begin(), log.end(), '\n'), 1);
    EXPECT_NE(log.find(R"(task="work\x0anext\x0d\x09\xe2\x80\xa8")"), std::string::npos);
    EXPECT_NE(log.find(R"(holder="agent\"\\")"), std::string::npos);
}

// Runs this program again as a client in a process of its own.
int runClient(std::vector<std::string> words)
{
    char executable[] = "/proc/self/exe";
    std::vector<char*> args{executable};
    for(auto& word: words) args.push_back(word.data());
    args.push_back(nullptr);
    pid_t child;
    if(posix_spawn(&child, executable, nullptr, nullptr, args.data(), environ) != 0)
        return -1;
    int status = 0;
    pid_t waited;
    do {
        waited = waitpid(child, &status, 0);
    } while(waited < 0 && errno == EINTR);
    return waited == child && WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

std::string portOf(tl::engine const& engine)
{
    std::string const address = engine.self();
    return address.substr(address.rfind(':') + 1);
}

// The client and visor each own the native runtime of their process.
TEST_F(TaskClaimPortal, ClientAndPortalUseTheSameWireTypes)
{
    portal.core()->bindRegistry(KeeperRegistry::Create(RpcTimeoutPolicy{}, 2));
    EXPECT_EQ(runClient({"--task-claim-client", portOf(*server)}), 0);
}

TEST_F(TaskClaimPortal, LargestListIsAnsweredInAFractionOfTheLimit)
{
    std::string const text(kMaxTaskNoteBytes, 'n');
    EventId const result{std::string(256, 'c'), std::string(256, 's'), 123, 456, 7};
    for(uint32_t i = 0; i < kMaxTaskClaimListLimit; ++i)
    {
        TaskClaimRequest full{chronicle, std::to_string(i), text, 60, text, std::to_string(i)};
        full.task.resize(kMaxTaskNameBytes, 't');
        full.request_id.resize(kMaxTaskRequestIdBytes, 'r');
        auto claimed = store->InMemoryCatalogStore::claimTask(full, epochNs);
        ASSERT_EQ(claimed.status, CL_SUCCESS);
        ASSERT_EQ(store->InMemoryCatalogStore::finishTaskClaim(chronicle,
                                                               full.task,
                                                               claimed.claim->number,
                                                               TaskClaimState::Done,
                                                               result,
                                                               std::nullopt,
                                                               epochNs)
                          .status,
                  CL_SUCCESS);
    }
    auto const start = std::chrono::steady_clock::now();
    auto page = list({chronicle, "", false, {}, "", kMaxTaskClaimListLimit});
    auto const took = std::chrono::steady_clock::now() - start;
    std::cout << "list of 1,000 after " << std::chrono::duration_cast<std::chrono::microseconds>(took).count()
              << " us\n";
    ASSERT_EQ(page.status, CL_SUCCESS);
    ASSERT_EQ(page.claims.size(), kMaxTaskClaimListLimit);
    EXPECT_EQ(page.claims.back().result, result);
    EXPECT_LT(took, kTaskClaimAnswerLimit / 4);
}

// The protocol, and whether the client closes its connection before it exits.
class TaskClaimDepartedClient
    : public TaskClaimPortal
    , public ::testing::WithParamInterface<std::tuple<char const*, bool>>
{
protected:
    TaskClaimDepartedClient()
        : TaskClaimPortal(std::get<0>(GetParam()))
    {}
};

TEST_P(TaskClaimDepartedClient, DoesNotHoldUpTheStop)
{
    portal.core()->bindRegistry(KeeperRegistry::Create(RpcTimeoutPolicy{}, 2));
    store->holdClaim = true;
    ASSERT_EQ(runClient({"--task-claim-client-leaves",
                         portOf(*server),
                         protocol,
                         std::get<1>(GetParam()) ? "closes" : "exits"}),
              0);
    // The client is gone and the catalog has not answered yet.
    ASSERT_EQ(store->calls, 1u);
    ASSERT_EQ(portal.core()->taskClaimRequests, 1u);

    auto const start = std::chrono::steady_clock::now();
    portal.ShutdownServices();
    store->holdClaim = false;
    EXPECT_TRUE(portal.core()->quiesce(rpc::RpcDeadline::after(15s)));
    auto const took = std::chrono::steady_clock::now() - start;
    EXPECT_LT(took, kTaskClaimAnswerLimit + 3s);
    std::cout << "stop after " << std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms\n";
    // The answer that did not arrive leaves the claim as it was committed.
    auto kept = store->listTaskClaims({chronicle, task, true, {}, ""}, epochNs);
    ASSERT_EQ(kept.claims.size(), 1u);
    EXPECT_EQ(kept.claims[0].state, TaskClaimState::Held);
    EXPECT_EQ(kept.claims[0].request_id, request.request_id);
}

INSTANTIATE_TEST_SUITE_P(Transports,
                         TaskClaimDepartedClient,
                         ::testing::Combine(::testing::Values("ofi+tcp", "ofi+sockets"), ::testing::Bool()),
                         [](auto const& info)
                         {
                             std::string name = std::get<0>(info.param);
                             name[3] = '_';
                             return name + (std::get<1>(info.param) ? "_closes" : "_exits");
                         });

// Claims a task, gives up before the catalog has answered, and leaves.
int leaveBeforeTheAnswer(uint16_t port, std::string const& protocol, bool closes)
{
    ClientPortalServiceConf conf;
    conf.PROTO_CONF = protocol;
    conf.PORT = port;
    conf.PROVIDER_ID = providerId;
    conf.RPC_POLICY.control_ms = 500;
    auto client = std::make_unique<Client>(conf);
    if(client->Connect() != CL_SUCCESS)
        return 2;
    if(client->ClaimTask({chronicle, task, "agent", 60, "job 42", "request-1"}).status != CL_ERR_OUTCOME_UNCONFIRMED)
        return 3;
    if(closes)
        client.reset();
    _exit(0);
}

void checkClientWireTypes(uint16_t port)
{
    ClientPortalServiceConf conf;
    conf.PORT = port;
    conf.PROVIDER_ID = providerId;
    Client library(conf);
    ASSERT_EQ(library.Connect(), CL_SUCCESS);

    TaskClaimRequest request{chronicle, task, "agent", 60, "job 42", "request-1"};
    auto claimed = library.ClaimTask(request);
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    ASSERT_TRUE(claimed.claim);
    auto const number = claimed.claim->number;
    auto extended = library.ExtendTaskClaim(chronicle, task, number, 90, std::nullopt);
    ASSERT_EQ(extended.status, CL_SUCCESS);
    ASSERT_TRUE(extended.claim);
    EXPECT_EQ(extended.claim->note, request.note);
    auto noted = library.ExtendTaskClaim(chronicle, task, number, 90, std::string{"job 43"});
    ASSERT_EQ(noted.status, CL_SUCCESS);
    ASSERT_TRUE(noted.claim);
    EXPECT_EQ(noted.claim->note, "job 43");

    EventId const result{chronicle, "results", 123, 456, 7};
    auto finished = library.FinishTaskClaim(chronicle, task, number, TaskClaimState::Done, result, std::string{});
    ASSERT_EQ(finished.status, CL_SUCCESS);
    ASSERT_TRUE(finished.claim);
    EXPECT_EQ(finished.claim->note, "");
    ASSERT_TRUE(finished.claim->result);
    EXPECT_EQ(finished.claim->result->chronicle, result.chronicle);
    EXPECT_EQ(finished.claim->result->story, result.story);
    EXPECT_EQ(finished.claim->result->time, result.time);
    EXPECT_EQ(finished.claim->result->client_id, result.client_id);
    EXPECT_EQ(finished.claim->result->index, result.index);
    auto cleared = library.FinishTaskClaim(chronicle, task, number, TaskClaimState::Done, std::nullopt, std::nullopt);
    ASSERT_EQ(cleared.status, CL_SUCCESS);
    ASSERT_TRUE(cleared.claim);
    EXPECT_FALSE(cleared.claim->result);

    request.request_id = "request-2";
    request.after = number;
    auto taken = library.TakeOverTaskClaim(request);
    ASSERT_EQ(taken.status, CL_SUCCESS);
    ASSERT_TRUE(taken.claim);
    EXPECT_GT(taken.claim->number, number);
    ASSERT_TRUE(taken.previous);
    EXPECT_EQ(taken.previous->number, number);
    auto repeated = library.TakeOverTaskClaim(request);
    ASSERT_EQ(repeated.status, CL_SUCCESS);
    ASSERT_TRUE(repeated.claim);
    EXPECT_EQ(repeated.claim->number, taken.claim->number);
    ASSERT_TRUE(repeated.previous);
    EXPECT_EQ(repeated.previous->number, number);
    EXPECT_EQ(library.ReleaseTaskClaim(chronicle, task, taken.claim->number).status, CL_SUCCESS);

    auto history = library.ListTaskClaims({chronicle, task, true, {}, ""});
    ASSERT_EQ(history.status, CL_SUCCESS);
    ASSERT_EQ(history.claims.size(), 2u);
    EXPECT_EQ(history.claims[0].state, TaskClaimState::Released);
    EXPECT_EQ(history.claims[1].state, TaskClaimState::Done);
    EXPECT_EQ(library.Disconnect(), CL_SUCCESS);
}

TEST_F(TaskClaimPortal, StoreExceptionsAreAnswered)
{
    store->throwOnCall = true;
    auto claimed = call("ClaimTask", request);
    EXPECT_EQ(claimed.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(claimed.request_id, request.request_id);
    EXPECT_EQ(extend(1, 60).status, CL_ERR_UNKNOWN);
    EXPECT_EQ(call("FinishTaskClaim",
                   chronicle,
                   task,
                   uint64_t{1},
                   TaskClaimState::Done,
                   TaskClaimWireResult{},
                   TaskClaimWireNote{})
                      .status,
              CL_ERR_UNKNOWN);
    EXPECT_EQ(call("ReleaseTaskClaim", chronicle, task, uint64_t{1}).status, CL_ERR_UNKNOWN);
    auto takeover = call("TakeOverTaskClaim", request);
    EXPECT_EQ(takeover.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(takeover.request_id, request.request_id);
    EXPECT_EQ(list({chronicle, "", false, {}, ""}).status, CL_ERR_UNKNOWN);
    EXPECT_EQ(store->calls, 6u);

    store->throwOnCall = false;
    auto empty = list({chronicle, "", false, {}, ""});
    EXPECT_EQ(empty.status, CL_SUCCESS);
    EXPECT_TRUE(empty.claims.empty());
}
} // namespace

int main(int argc, char** argv)
{
    if(argc == 3 && std::string_view(argv[1]) == "--task-claim-client")
    {
        checkClientWireTypes(static_cast<uint16_t>(std::stoul(argv[2])));
        return ::testing::Test::HasFailure() ? EXIT_FAILURE : EXIT_SUCCESS;
    }

    if(argc == 5 && std::string_view(argv[1]) == "--task-claim-client-leaves")
        return leaveBeforeTheAnswer(static_cast<uint16_t>(std::stoul(argv[2])),
                                    argv[3],
                                    std::string_view(argv[4]) == "closes");

    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
