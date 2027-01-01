#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include "TaskClaimWire.h"
#include <private/RpcBulkSerialization.h>
#include <cereal/types/string.hpp>
#include <cereal/types/tuple.hpp>
#include <cereal/types/vector.hpp>
#include <gtest/gtest.h>
#include <array>
#include <future>
#include <iostream>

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
using test::TaskClaimRpc;
using Clock = std::chrono::steady_clock;

TaskClaimRequest const request{"project", "simulate/100", "agent", 42, "scheduler 7", ""};
TaskClaimQuery const query{"project", "simulate/", false, {TaskClaimState::Held}, "", 12};
EventId const result{"project", "results", 123, 456, 7};
constexpr std::array methods{TaskClaimRpc::Claim,
                             TaskClaimRpc::Extend,
                             TaskClaimRpc::Finish,
                             TaskClaimRpc::Release,
                             TaskClaimRpc::TakeOver,
                             TaskClaimRpc::List};

bool generatedId(std::string const& id)
{
    return id.size() == 32 && id.find_first_not_of("0123456789abcdef") == std::string::npos;
}

void expectWithin(char const* name, Clock::time_point start, std::chrono::milliseconds limit)
{
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start);
    std::cout << name << ": " << elapsed.count() << " ms" << std::endl;
    EXPECT_LE(elapsed, limit);
}

class TaskClaimClient: public ::testing::Test
{
protected:
    void SetUp() override
    {
        peer.portal.RPC_POLICY.control_ms = 250;
        peer.portal.RPC_POLICY.attempt_ms = 2000;
    }

    void TearDown() override
    {
        if(client)
        {
            auto owner = context();
            client.reset();
            EXPECT_TRUE(peer.until([&] { return owner->cleanupComplete.load(); }));
        }
    }

    void connect()
    {
        client = std::make_unique<Client>(peer.portal);
        ASSERT_EQ(CL_SUCCESS, client->Connect());
    }

    std::shared_ptr<ClientRpcContext> context()
    {
        return ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, {})->context();
    }

    test::PeerTaskClaimRpc& rpcFor(TaskClaimRpc method) { return peer.state().taskClaim(method); }

    template <class... Args>
    std::tuple<Args...> received(TaskClaimRpc method)
    {
        std::tuple<Args...> args;
        auto bytes = rpcFor(method).lastRequest();
        EXPECT_FALSE(bytes.empty());
        EXPECT_TRUE(rpc::deserializeBulk(bytes.data(), bytes.size(), args));
        return args;
    }

    test::NativePeer peer{"ofi+tcp"};
    std::unique_ptr<Client> client;
};

TEST_F(TaskClaimClient, GeneratesAndReturnsRequestIds)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto first = client->ClaimTask(request);
    ASSERT_EQ(CL_SUCCESS, first.status);
    EXPECT_TRUE(generatedId(first.request_id));
    auto [firstId, firstRequest] = received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim);
    EXPECT_EQ(client->client_id(), firstId);
    EXPECT_EQ(first.request_id, firstRequest.request_id);
    EXPECT_EQ(request.chronicle, firstRequest.chronicle);
    EXPECT_EQ(request.task, firstRequest.task);
    EXPECT_EQ(request.holder, firstRequest.holder);
    EXPECT_EQ(request.note, firstRequest.note);
    EXPECT_EQ(request.seconds, firstRequest.seconds);

    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    auto start = Clock::now();
    auto second = client->ClaimTask(request);
    expectWithin("dropped claim", start, 750ms);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, second.status);
    EXPECT_TRUE(generatedId(second.request_id));
    EXPECT_NE(first.request_id, second.request_id);
    EXPECT_EQ(second.request_id, std::get<1>((received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim))).request_id);

    auto repeat = request;
    repeat.request_id = second.request_id;
    auto repeated = client->ClaimTask(repeat);
    EXPECT_EQ(CL_SUCCESS, repeated.status);
    EXPECT_EQ(second.request_id, repeated.request_id);
    EXPECT_EQ(second.request_id, std::get<1>((received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim))).request_id);

    repeat.request_id = "provided-by-caller";
    repeat.after = 11;
    auto takeover = client->TakeOverTaskClaim(repeat);
    EXPECT_EQ(CL_SUCCESS, takeover.status);
    auto [takeoverId, takeoverRequest] = received<ClientId, TaskClaimRequest>(TaskClaimRpc::TakeOver);
    EXPECT_EQ(client->client_id(), takeoverId);
    EXPECT_EQ(repeat.request_id, takeover.request_id);
    EXPECT_EQ(repeat.request_id, takeoverRequest.request_id);
    EXPECT_EQ(repeat.after, takeoverRequest.after);
}

TEST_F(TaskClaimClient, DroppedRepliesDistinguishChangesFromList)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto check = [&](TaskClaimRpc method, char const* name, auto call, int status)
    {
        rpcFor(method).dropReplies = 1;
        auto start = Clock::now();
        auto reply = call();
        expectWithin(name, start, 750ms);
        EXPECT_EQ(status, reply.status);
        EXPECT_EQ(1u, rpcFor(method).calls.load());
        return reply;
    };
    check(
            TaskClaimRpc::Extend,
            "dropped extend",
            [&] { return client->ExtendTaskClaim("project", "task", 11, 10); },
            CL_ERR_OUTCOME_UNCONFIRMED);
    check(
            TaskClaimRpc::Finish,
            "dropped finish",
            [&] { return client->FinishTaskClaim("project", "task", 11, TaskClaimState::Done); },
            CL_ERR_OUTCOME_UNCONFIRMED);
    check(
            TaskClaimRpc::Release,
            "dropped release",
            [&] { return client->ReleaseTaskClaim("project", "task", 11); },
            CL_ERR_OUTCOME_UNCONFIRMED);
    auto takeover = check(
            TaskClaimRpc::TakeOver,
            "dropped takeover",
            [&] { return client->TakeOverTaskClaim(request); },
            CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(generatedId(takeover.request_id));
    EXPECT_EQ(takeover.request_id,
              std::get<1>((received<ClientId, TaskClaimRequest>(TaskClaimRpc::TakeOver))).request_id);
    check(TaskClaimRpc::List, "dropped list", [&] { return client->ListTaskClaims(query); }, CL_ERR_DEADLINE_EXCEEDED);
}

TEST_F(TaskClaimClient, DroppedClaimDoesNotBlockLaterOperations)
{
    peer.state().roster = true;
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    auto start = Clock::now();
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, client->ClaimTask(request).status);
    expectWithin("claim before metadata calls", start, 750ms);
    EXPECT_EQ(CL_SUCCESS, client->CreateChronicle(request.chronicle));
    EXPECT_EQ(CL_SUCCESS, client->AcquireStory(request.chronicle, "story").first);
    EXPECT_EQ(CL_SUCCESS, client->ClaimTask(request).status);
}

TEST_F(TaskClaimClient, AnswersWhileAcquireAndWriteWait)
{
    peer.portal.RPC_POLICY.control_ms = 5000;
    peer.state().roster = true;
    ASSERT_NO_FATAL_FAILURE(connect());
    auto [status, story] = client->AcquireStory("project", "writing");
    ASSERT_EQ(CL_SUCCESS, status);
    ASSERT_NE(nullptr, story);
    peer.state().blockAcquires = true;
    peer.state().blockRecords = true;
    auto acquire = std::async(std::launch::async, [&] { return client->AcquireStory("project", "waiting").first; });
    ASSERT_TRUE(peer.until([&] { return peer.state().acquisitions == 2; }));
    auto write = std::async(std::launch::async, [&] { return story->append_event("event").status; });
    ASSERT_TRUE(peer.until([&] { return peer.state().records == 1; }));

    auto start = Clock::now();
    EXPECT_EQ(CL_SUCCESS, client->ClaimTask(request).status);
    expectWithin("claim during acquire and write", start, 1000ms);
    EXPECT_EQ(std::future_status::timeout, acquire.wait_for(0ms));
    EXPECT_EQ(std::future_status::timeout, write.wait_for(0ms));

    peer.state().blockAcquires = false;
    peer.state().blockRecords = false;
    EXPECT_EQ(CL_SUCCESS, acquire.get());
    EXPECT_EQ(CL_SUCCESS, write.get());
}

TEST_F(TaskClaimClient, ConcurrentFirstCallsHaveTwoSlots)
{
    peer.portal.RPC_POLICY.control_ms = 1500;
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).dropReplies = 2;
    std::promise<void> startCalls;
    auto start = startCalls.get_future().share();
    auto call = [&]
    {
        start.wait();
        return client->ClaimTask(request);
    };
    auto one = std::async(std::launch::async, call);
    auto two = std::async(std::launch::async, call);
    startCalls.set_value();
    ASSERT_TRUE(peer.until([&] { return rpcFor(TaskClaimRpc::Claim).calls == 2; }));
    auto capacity = client->TakeOverTaskClaim(request);
    EXPECT_EQ(CL_ERR_RPC_CAPACITY, capacity.status);
    EXPECT_TRUE(generatedId(capacity.request_id));
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::TakeOver).calls.load());
    EXPECT_EQ(CL_SUCCESS, client->CreateChronicle("project"));
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, one.get().status);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, two.get().status);
    int status = CL_ERR_RPC_CAPACITY;
    ASSERT_TRUE(peer.until(
            [&]
            {
                status = client->ListTaskClaims(query).status;
                return status != CL_ERR_RPC_CAPACITY;
            }));
    EXPECT_EQ(CL_SUCCESS, status);
}

TEST_F(TaskClaimClient, UsesFrozenPolicyWithoutTakingSharedPolicyMutex)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto owner = context();
    auto held = RpcPolicyContextTestAccess::holdPolicy(*owner->policy);
    auto start = Clock::now();
    EXPECT_EQ(CL_SUCCESS, client->ClaimTask(request).status);
    expectWithin("claim during policy contention", start, 750ms);
}

TEST_F(TaskClaimClient, ExpiryBeforeDispatchIsDefinite)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto owner = context();
    auto lock = std::unique_lock(owner->metadataMutex);
    auto start = Clock::now();
    auto pending = std::async(std::launch::async, [&] { return client->ClaimTask(request); });
    auto reply = pending.get();
    expectWithin("claim expiry before dispatch", start, 750ms);
    EXPECT_EQ(CL_ERR_DEADLINE_EXCEEDED, reply.status);
    EXPECT_TRUE(generatedId(reply.request_id));
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Claim).calls.load());
}

TEST_F(TaskClaimClient, ValidatesBeforeSending)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto invalid = request;
    invalid.chronicle.clear();
    auto claim = client->ClaimTask(invalid);
    EXPECT_EQ(CL_ERR_INVALID_ARG, claim.status);
    EXPECT_TRUE(generatedId(claim.request_id));
    invalid = request;
    invalid.note.assign(257, 'n');
    invalid.request_id = "my-request";
    auto takeover = client->TakeOverTaskClaim(invalid);
    EXPECT_EQ(CL_ERR_INVALID_ARG, takeover.status);
    EXPECT_EQ(invalid.request_id, takeover.request_id);
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->ExtendTaskClaim("project", "task", 11, 0).status);
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->ExtendTaskClaim("project", "task", 11, 1, "\xff").status);
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->FinishTaskClaim("project", "task", 11, TaskClaimState::Held).status);
    EXPECT_EQ(CL_ERR_INVALID_ARG,
              client->FinishTaskClaim("project", "task", 11, TaskClaimState::Failed, {}, std::string(257, 'n')).status);
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->ReleaseTaskClaim("project", std::string(1025, 'n'), 11).status);
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->ReleaseTaskClaim("project", "\xff", 11).status);
    for(auto const& [chronicle, task]: {std::pair{"", "task"}, std::pair{"project", ""}})
    {
        EXPECT_EQ(CL_ERR_INVALID_ARG, client->ExtendTaskClaim(chronicle, task, 11, 1).status);
        EXPECT_EQ(CL_ERR_INVALID_ARG, client->FinishTaskClaim(chronicle, task, 11, TaskClaimState::Done).status);
        EXPECT_EQ(CL_ERR_INVALID_ARG, client->ReleaseTaskClaim(chronicle, task, 11).status);
    }
    auto invalidQuery = query;
    invalidQuery.limit = 0;
    EXPECT_EQ(CL_ERR_INVALID_ARG, client->ListTaskClaims(invalidQuery).status);
    for(auto method: methods) EXPECT_EQ(0u, rpcFor(method).calls.load());
}

TEST_F(TaskClaimClient, WorksWithoutReaderOrKeeperAndAfterReconnect)
{
    client = std::make_unique<Client>(peer.portal);
    auto checkDisconnected = [&]
    {
        auto claim = client->ClaimTask(request);
        auto takeover = client->TakeOverTaskClaim(request);
        EXPECT_EQ(CL_ERR_NO_CONNECTION, claim.status);
        EXPECT_EQ(CL_ERR_NO_CONNECTION, takeover.status);
        EXPECT_TRUE(generatedId(claim.request_id));
        EXPECT_TRUE(generatedId(takeover.request_id));
        EXPECT_EQ(CL_ERR_NO_CONNECTION, client->ExtendTaskClaim("project", "task", 11, 10).status);
        EXPECT_EQ(CL_ERR_NO_CONNECTION, client->FinishTaskClaim("project", "task", 11, TaskClaimState::Done).status);
        EXPECT_EQ(CL_ERR_NO_CONNECTION, client->ReleaseTaskClaim("project", "task", 11).status);
        EXPECT_EQ(CL_ERR_NO_CONNECTION, client->ListTaskClaims(query).status);
    };
    checkDisconnected();
    for(auto method: methods) EXPECT_EQ(0u, rpcFor(method).calls.load());

    ASSERT_EQ(CL_SUCCESS, client->Connect());
    rpcFor(TaskClaimRpc::Claim).status = CL_ERR_TASK_CLAIM_HELD;
    EXPECT_EQ(CL_ERR_TASK_CLAIM_HELD, client->ClaimTask(request).status);
    EXPECT_EQ(CL_SUCCESS, client->TakeOverTaskClaim(request).status);

    EXPECT_EQ(CL_SUCCESS, client->ExtendTaskClaim("project", "task", 11, 10, "").status);
    auto [extendId, extendChronicle, extendTask, extendNumber, seconds, extendNote] =
            received<ClientId, std::string, std::string, uint64_t, uint64_t, TaskClaimWireNote>(TaskClaimRpc::Extend);
    EXPECT_EQ(client->client_id(), extendId);
    EXPECT_EQ("project", extendChronicle);
    EXPECT_EQ("task", extendTask);
    EXPECT_EQ(11u, extendNumber);
    EXPECT_EQ(10u, seconds);
    ASSERT_TRUE(extendNote.value);
    EXPECT_TRUE(extendNote.value->empty());

    for(auto outcome: {TaskClaimState::Done, TaskClaimState::Failed})
    {
        EXPECT_EQ(CL_SUCCESS, client->FinishTaskClaim("project", "task", 11, outcome, result).status);
        auto [finishId, chronicle, task, number, state, savedResult, note] =
                received<ClientId,
                         std::string,
                         std::string,
                         uint64_t,
                         TaskClaimState,
                         TaskClaimWireResult,
                         TaskClaimWireNote>(TaskClaimRpc::Finish);
        EXPECT_EQ(client->client_id(), finishId);
        EXPECT_EQ("project", chronicle);
        EXPECT_EQ("task", task);
        EXPECT_EQ(11u, number);
        EXPECT_EQ(outcome, state);
        EXPECT_EQ(result, savedResult.value);
        EXPECT_FALSE(note.value.has_value());
    }

    EXPECT_EQ(CL_SUCCESS, client->ReleaseTaskClaim("project", "task", 11).status);
    auto [releaseId, releaseChronicle, releaseTask, releaseNumber] =
            received<ClientId, std::string, std::string, uint64_t>(TaskClaimRpc::Release);
    EXPECT_EQ(client->client_id(), releaseId);
    EXPECT_EQ("project", releaseChronicle);
    EXPECT_EQ("task", releaseTask);
    EXPECT_EQ(11u, releaseNumber);
    EXPECT_EQ(CL_SUCCESS, client->ListTaskClaims(query).status);
    auto [listId, savedQuery] = received<ClientId, TaskClaimQuery>(TaskClaimRpc::List);
    EXPECT_EQ(client->client_id(), listId);
    EXPECT_EQ(query.chronicle, savedQuery.chronicle);
    EXPECT_EQ(query.prefix, savedQuery.prefix);
    EXPECT_EQ(query.states, savedQuery.states);
    EXPECT_EQ(query.limit, savedQuery.limit);
    EXPECT_EQ(0u, peer.state().acquisitions.load());
    EXPECT_EQ(0u, peer.state().records.load());

    ASSERT_EQ(CL_SUCCESS, client->Disconnect());
    checkDisconnected();
    for(auto method: methods) EXPECT_EQ(method == TaskClaimRpc::Finish ? 2u : 1u, rpcFor(method).calls.load());
    ASSERT_EQ(CL_SUCCESS, client->Connect());
    rpcFor(TaskClaimRpc::Claim).status = CL_SUCCESS;
    EXPECT_EQ(CL_SUCCESS, client->ClaimTask(request).status);
}

TEST_F(TaskClaimClient, LastFacadeCanBeDestroyedWhileClaimWaits)
{
    peer.portal.RPC_POLICY.control_ms = 1500;
    ASSERT_NO_FATAL_FAILURE(connect());
    auto owner = context();
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    auto start = Clock::now();
    auto pending = std::async(std::launch::async, [facade = client.get()] { return facade->ClaimTask(request); });
    ASSERT_TRUE(peer.until([&] { return rpcFor(TaskClaimRpc::Claim).calls == 1; }));
    ASSERT_EQ(std::future_status::timeout, pending.wait_for(0ms));
    client.reset();
    auto reply = pending.get();
    expectWithin("claim during destruction", start, 2000ms);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, reply.status);
    EXPECT_TRUE(generatedId(reply.request_id));
    EXPECT_TRUE(peer.until([&] { return owner->cleanupComplete.load(); }));
    EXPECT_EQ(1u, peer.state().disconnects.load());
}

TEST_F(TaskClaimClient, TruncatedRepliesCannotConfirmAChange)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).replyFormat = test::TaskClaimReplyFormat::Empty;
    auto claim = client->ClaimTask(request);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, claim.status);
    EXPECT_TRUE(generatedId(claim.request_id));
    EXPECT_FALSE(claim.claim);

    rpcFor(TaskClaimRpc::Extend).replyFormat = test::TaskClaimReplyFormat::StatusOnly;
    auto extend = client->ExtendTaskClaim("project", "task", 11, 10);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, extend.status);
    EXPECT_FALSE(extend.claim);
}

TEST_F(TaskClaimClient, SuccessMustConfirmTheRequestedChange)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto outgoing = request;
    outgoing.request_id = "request-id";
    TaskClaimReply reply;
    reply.status = CL_SUCCESS;
    reply.request_id = outgoing.request_id;
    auto check = [&](TaskClaimRpc method, auto call)
    {
        rpcFor(method).replyOverride.store(rpc::serializeBulk(reply));
        auto result = call();
        EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, result.status);
        EXPECT_FALSE(result.claim);
        return result;
    };
    auto claim = [&] { return client->ClaimTask(outgoing); };
    EXPECT_EQ(outgoing.request_id, check(TaskClaimRpc::Claim, claim).request_id);

    reply.claim.emplace();
    auto& saved = *reply.claim;
    saved.chronicle = outgoing.chronicle;
    saved.task = outgoing.task;
    saved.request_id = outgoing.request_id;
    // Enough time left, so that only the wrong field can refuse the answer.
    saved.until = 3600'000'000'000;
    EXPECT_EQ(outgoing.request_id, check(TaskClaimRpc::Claim, claim).request_id);
    saved.number = 11;
    saved.request_id = "another-request";
    auto takeover = [&] { return client->TakeOverTaskClaim(outgoing); };
    EXPECT_EQ(outgoing.request_id, check(TaskClaimRpc::TakeOver, takeover).request_id);

    saved.request_id = outgoing.request_id;
    saved.task = "another-task";
    check(TaskClaimRpc::Extend, [&] { return client->ExtendTaskClaim(outgoing.chronicle, outgoing.task, 11, 10); });
    saved.task = outgoing.task;
    saved.state = TaskClaimState::Done;
    saved.number = 12;
    check(TaskClaimRpc::Finish,
          [&] { return client->FinishTaskClaim(outgoing.chronicle, outgoing.task, 11, TaskClaimState::Done); });
    saved.number = 11;
    check(TaskClaimRpc::Release, [&] { return client->ReleaseTaskClaim(outgoing.chronicle, outgoing.task, 11); });
    saved.state = TaskClaimState::Released;
    saved.chronicle = "another-project";
    check(TaskClaimRpc::Release, [&] { return client->ReleaseTaskClaim(outgoing.chronicle, outgoing.task, 11); });
}

TEST_F(TaskClaimClient, AnswerAfterTheClaimEndedIsUnconfirmed)
{
    peer.portal.RPC_POLICY.control_ms = 20000;
    peer.portal.RPC_POLICY.attempt_ms = 20000;
    ASSERT_NO_FATAL_FAILURE(connect());
    for(auto method: methods) rpcFor(method).delayMs = 1100;
    // The same delay for a claim of 1 s and one of 60 s: the first answer is
    // too late, although it comes long before the RPC deadline.
    auto check = [&](TaskClaimRpc method, char const* name, auto call)
    {
        auto start = Clock::now();
        auto late = call(1);
        expectWithin(name, start, 10000ms);
        EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, late.status) << name;
        EXPECT_FALSE(late.claim) << name;
        EXPECT_EQ(0u, late.left()) << name;
        EXPECT_EQ(1u, rpcFor(method).calls.load()) << name;
        auto inTime = call(60);
        EXPECT_EQ(CL_SUCCESS, inTime.status) << name;
        EXPECT_EQ(60'000'000'000u, inTime.left()) << name;
        return late;
    };
    auto outgoing = request;
    outgoing.request_id = "request-id";
    outgoing.after = 11;
    auto claim = check(TaskClaimRpc::Claim,
                       "late claim",
                       [&](uint64_t seconds)
                       {
                           outgoing.seconds = seconds;
                           return client->ClaimTask(outgoing);
                       });
    EXPECT_EQ(outgoing.request_id, claim.request_id);
    auto takeover = check(TaskClaimRpc::TakeOver,
                          "late takeover",
                          [&](uint64_t seconds)
                          {
                              outgoing.seconds = seconds;
                              return client->TakeOverTaskClaim(outgoing);
                          });
    EXPECT_EQ(outgoing.request_id, takeover.request_id);
    check(TaskClaimRpc::Extend,
          "late extension",
          [&](uint64_t seconds) { return client->ExtendTaskClaim("project", "task", 11, seconds); });

    // These two end the claim, so they have no time that could be over.
    EXPECT_EQ(CL_SUCCESS, client->FinishTaskClaim("project", "task", 11, TaskClaimState::Done).status);
    EXPECT_EQ(CL_SUCCESS, client->ReleaseTaskClaim("project", "task", 11).status);
}

TEST_F(TaskClaimClient, RepeatedRequestShortlyBeforeTheEndIsUnconfirmed)
{
    peer.portal.RPC_POLICY.control_ms = 20000;
    peer.portal.RPC_POLICY.attempt_ms = 20000;
    ASSERT_NO_FATAL_FAILURE(connect());
    auto outgoing = request;
    outgoing.request_id = "request-id";
    // The visor answers with the claim it made for the first copy.
    TaskClaimReply first;
    first.status = CL_SUCCESS;
    first.own = true;
    first.now = 1'000'000'000'000;
    first.request_id = outgoing.request_id;
    auto& saved = first.claim.emplace();
    saved.chronicle = outgoing.chronicle;
    saved.task = outgoing.task;
    saved.request_id = outgoing.request_id;
    saved.number = 11;
    auto repeat = [&](TaskClaimRpc method, std::chrono::nanoseconds left)
    {
        saved.until = first.now + left.count();
        rpcFor(method).replyOverride.store(rpc::serializeBulk(first));
        return method == TaskClaimRpc::Claim ? client->ClaimTask(outgoing) : client->TakeOverTaskClaim(outgoing);
    };
    for(auto method: {TaskClaimRpc::Claim, TaskClaimRpc::TakeOver})
    {
        rpcFor(method).delayMs = 100;
        for(auto left: {std::chrono::nanoseconds(1), std::chrono::nanoseconds(90ms)})
        {
            auto late = repeat(method, left);
            EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, late.status);
            EXPECT_EQ(outgoing.request_id, late.request_id);
            EXPECT_FALSE(late.claim);
        }
        auto inTime = repeat(method, 60s);
        EXPECT_EQ(CL_SUCCESS, inTime.status);
        ASSERT_TRUE(inTime.claim);
        EXPECT_EQ(11u, inTime.claim->number);
    }
    // A refusal is an answer whatever time the other claim has left.
    first.status = CL_ERR_TASK_CLAIM_HELD;
    EXPECT_EQ(CL_ERR_TASK_CLAIM_HELD, repeat(TaskClaimRpc::Claim, 1ns).status);
}

TEST_F(TaskClaimClient, RejectsPositiveReplyStatuses)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::TakeOver).status = 7;
    auto takeover = client->TakeOverTaskClaim(request);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, takeover.status);
    EXPECT_TRUE(generatedId(takeover.request_id));
    EXPECT_FALSE(takeover.claim);
    rpcFor(TaskClaimRpc::List).status = 1;
    EXPECT_EQ(CL_ERR_DEADLINE_EXCEEDED, client->ListTaskClaims(query).status);
}

TEST_F(TaskClaimClient, ReconnectsWhileAClaimWaits)
{
    peer.portal.RPC_POLICY.control_ms = 1500;
    peer.state().registryFaithful = true;
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    auto pending = std::async(std::launch::async, [&] { return client->ClaimTask(request); });
    ASSERT_TRUE(peer.until([&] { return rpcFor(TaskClaimRpc::Claim).calls == 1; }));
    ASSERT_EQ(CL_SUCCESS, client->Disconnect());
    EXPECT_EQ(CL_ERR_NO_CONNECTION, client->ListTaskClaims(query).status);
    ASSERT_EQ(CL_SUCCESS, client->Connect());
    ASSERT_EQ(std::future_status::timeout, pending.wait_for(0ms));
    EXPECT_EQ(CL_SUCCESS, client->ClaimTask(request).status);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, pending.get().status);
}

TEST(TaskClaimClientLifetime, DeadlineThenImmediateTeardown)
{
    constexpr auto delay = 60000u;
    auto start = Clock::now();
    {
        test::NativePeer peer("ofi+tcp");
        peer.portal.RPC_POLICY.control_ms = 250;
        peer.portal.RPC_POLICY.attempt_ms = 2000;
        auto client = std::make_unique<Client>(peer.portal);
        ASSERT_EQ(CL_SUCCESS, client->Connect());
        auto owner = ChronologClientImpl::GetClientImplInstance(peer.portal, WRITER_MODE, {})->context();
        peer.state().taskClaim(TaskClaimRpc::Claim).delayMs = delay;
        peer.state().taskClaim(TaskClaimRpc::List).delayMs = delay;
        auto startClaim = Clock::now();
        auto claim = client->ClaimTask(request);
        expectWithin("claim before delayed reply", startClaim, 750ms);
        EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, claim.status);
        EXPECT_TRUE(generatedId(claim.request_id));
        auto startList = Clock::now();
        EXPECT_EQ(CL_ERR_DEADLINE_EXCEEDED, client->ListTaskClaims(query).status);
        expectWithin("list before delayed reply", startList, 750ms);
        EXPECT_EQ(1u, peer.state().taskClaim(TaskClaimRpc::Claim).calls.load());
        EXPECT_EQ(1u, peer.state().taskClaim(TaskClaimRpc::List).calls.load());
        client.reset();
        EXPECT_TRUE(peer.until([&] { return owner->cleanupComplete.load(); }));
    }
    expectWithin("peer teardown after delayed replies", start, 8000ms);
}
} // namespace
