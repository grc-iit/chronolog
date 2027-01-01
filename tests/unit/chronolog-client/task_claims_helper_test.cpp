#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include "TaskClaimWire.h"
#include "TaskClaims.h"
#include <private/RpcBulkSerialization.h>
#include <cereal/types/string.hpp>
#include <cereal/types/tuple.hpp>
#include <cereal/types/vector.hpp>
#include <gtest/gtest.h>
#include <array>
#include <future>

using namespace chronolog;
using namespace std::chrono_literals;

namespace chronolog::task_claims_test
{
void setTiming(std::function<std::chrono::steady_clock::time_point()>,
               std::function<uint64_t()>,
               std::function<void(std::chrono::milliseconds)>,
               uint32_t writeTimeoutMs);
}

namespace
{
using Clock = std::chrono::steady_clock;
using test::TaskClaimRpc;

std::string const chronicle = "project", story = "task.outcomes", task = "simulate/100", holder = "worker";
EventId const resultId{"project", "results", 10, 20, 30};
constexpr uint64_t second = 1000000000;
constexpr uint64_t visorNow = 120 * second;
constexpr uint64_t hostNow = 10000 * second;

TaskClaim makeClaim(uint64_t number)
{
    return {chronicle,
            task,
            holder,
            "scheduler 7",
            "req",
            number,
            visorNow,
            visorNow + 60 * second,
            TaskClaimState::Held,
            {}};
}

class TaskClaimsHelper: public ::testing::Test
{
protected:
    void SetUp() override
    {
        peer.portal.RPC_POLICY.control_ms = 150;
        peer.portal.RPC_POLICY.replay_ms = 1500;
        peer.portal.RPC_POLICY.attempt_ms = 1500;
        state().keeperCount = 1;
        state().replayEnabled = true;
        state().replayCompleteThrough = visorNow - 20 * second;
        state().captureReadPredicates = true;
        task_claims_test::setTiming(
                [&]
                {
                    if(onNow)
                        onNow();
                    return (fixedNow ? *fixedNow : Clock::now()) + advanced;
                },
                [] { return hostNow; },
                [&](std::chrono::milliseconds pause)
                {
                    ++pauses;
                    advanced += pause;
                    if(onPause)
                        onPause();
                },
                200);
    }

    void TearDown() override
    {
        task_claims_test::setTiming({}, {}, {}, 0);
        helper.reset();
        if(connected)
        {
            EXPECT_EQ(CL_SUCCESS, client->Disconnect());
        }
        client.reset();
        if(context)
        {
            EXPECT_TRUE(peer.until([&] { return context->cleanupComplete.load(); }));
        }
    }

    void connect(bool reader = true)
    {
        ClientQueryServiceConf query{"ofi+tcp", "127.0.0.1", 0, 75};
        auto facade = ChronologClientImpl::GetClientImplInstance(peer.portal,
                                                                 reader ? READER_MODE : WRITER_MODE,
                                                                 reader ? query : ClientQueryServiceConf{});
        context = facade->context();
        client = reader ? std::make_unique<Client>(peer.portal, query) : std::make_unique<Client>(peer.portal);
        ASSERT_EQ(CL_SUCCESS, client->Connect());
        connected = true;
        helper = std::make_unique<TaskClaims>(*client, chronicle, timing);
    }

    test::PeerState& state() { return peer.state(); }

    test::PeerTaskClaimRpc& rpcFor(TaskClaimRpc method) { return state().taskClaim(method); }

    template <class... Args>
    std::tuple<Args...> received(TaskClaimRpc method)
    {
        std::tuple<Args...> args;
        auto bytes = rpcFor(method).lastRequest();
        EXPECT_FALSE(bytes.empty());
        EXPECT_TRUE(rpc::deserializeBulk(bytes.data(), bytes.size(), args));
        return args;
    }

    void answerClaim(int status = CL_SUCCESS,
                     bool own = true,
                     std::optional<TaskClaim> previous = {},
                     uint64_t until = visorNow + 60 * second,
                     uint64_t claimedAt = visorNow)
    {
        auto claim = makeClaim(8);
        claim.until = until;
        claim.claimed_at = claimedAt;
        TaskClaimReply reply{status, own, visorNow, "req", claim, std::move(previous)};
        rpcFor(TaskClaimRpc::Claim).replyOverride.store(rpc::serializeBulk(reply));
        if(rpcFor(TaskClaimRpc::List).replyOverride.load().empty())
            listClaims({claim});
    }

    void listClaims(std::vector<TaskClaim> claims, bool more = false)
    {
        rpcFor(TaskClaimRpc::List)
                .replyOverride.store(rpc::serializeBulk(TaskClaimList{CL_SUCCESS, visorNow, claims, more}));
    }

    void addOutcome(std::string kind,
                    std::string number,
                    std::optional<EventId> result = std::nullopt,
                    std::string const& taskName = task,
                    uint64_t time = 0)
    {
        unsigned index = state().replayEventCount.load();
        ASSERT_LT(index, std::size(state().replayFields));
        EventFields fields{std::move(kind), "archived-worker", {{"task.name", taskName}}, {}};
        if(!number.empty())
            fields.attributes.emplace("task.claim_number", std::move(number));
        if(result)
            fields.links.push_back({"result", *result});
        auto encoded = encodeEventFields(fields);
        auto& target = state().replayFields[index];
        ASSERT_LE(encoded.size(), sizeof(target.bytes));
        std::memcpy(target.bytes, encoded.data(), encoded.size());
        target.size = encoded.size();
        state().replayTimes[index] = time;
        state().replayEventCount = index + 1;
    }

    EventFields writtenFields(unsigned index)
    {
        auto const& saved = state().eventFields[index];
        EventFields fields;
        EXPECT_LE(saved.size, sizeof(saved.bytes));
        EXPECT_EQ(CL_SUCCESS,
                  decodeEventFields(std::string_view(saved.bytes, std::min(saved.size, sizeof(saved.bytes))), fields));
        return fields;
    }

    void expectFinish(TaskClaimState outcome,
                      std::optional<EventId> const& result,
                      std::optional<std::string> const& note = {})
    {
        auto [id, chron, name, number, finish, savedResult, savedNote] =
                received<ClientId,
                         std::string,
                         std::string,
                         uint64_t,
                         TaskClaimState,
                         TaskClaimWireResult,
                         TaskClaimWireNote>(TaskClaimRpc::Finish);
        EXPECT_EQ(client->client_id(), id);
        EXPECT_EQ(chronicle, chron);
        EXPECT_EQ(task, name);
        EXPECT_EQ(8u, number);
        EXPECT_EQ(outcome, finish);
        EXPECT_EQ(result, savedResult.value);
        EXPECT_EQ(note, savedNote.value);
    }

    void expectUnknownAndRelease(TaskResult const& answer, int status)
    {
        EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
        EXPECT_EQ(status, answer.status);
        EXPECT_FALSE(answer.reason.empty());
        EXPECT_EQ("req", answer.request_id);
        auto [id, chron, name, number] = received<ClientId, std::string, std::string, uint64_t>(TaskClaimRpc::Release);
        EXPECT_EQ(client->client_id(), id);
        EXPECT_EQ(chronicle, chron);
        EXPECT_EQ(task, name);
        EXPECT_EQ(8u, number);
    }

    test::NativePeer peer{"ofi+tcp", true};
    std::shared_ptr<ClientRpcContext> context;
    std::unique_ptr<Client> client;
    std::unique_ptr<TaskClaims> helper;
    bool connected = false;
    TaskClaimsTiming timing{500ms, 160ms, 220ms, 320ms, 30ms};
    StartTask request{task, holder, 60, "scheduler 7", "req"};
    // Set, the clock of the helper moves by its pauses only.
    std::optional<Clock::time_point> fixedNow;
    std::chrono::milliseconds advanced{0};
    unsigned pauses = 0;
    std::function<void()> onPause, onNow;
};

TEST_F(TaskClaimsHelper, MapsClaimRefusalsAndKeepsReply)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    struct Case
    {
        int status;
        bool own;
        TaskAnswer answer;
    };
    for(auto const& [status, own, expected]: std::array{Case{CL_ERR_TASK_CLAIM_HELD, true, TaskAnswer::AlreadyYours},
                                                        Case{CL_ERR_TASK_CLAIM_HELD, false, TaskAnswer::Held},
                                                        Case{CL_ERR_TASK_DONE, true, TaskAnswer::Done},
                                                        Case{CL_ERR_TASK_FAILED_BEFORE, true, TaskAnswer::FailedBefore},
                                                        Case{CL_ERR_TASK_CLAIM_LOST, false, TaskAnswer::Unknown},
                                                        Case{CL_ERR_INVALID_ARG, false, TaskAnswer::Refused},
                                                        Case{CL_ERR_NOT_EXIST, false, TaskAnswer::Refused},
                                                        Case{CL_ERR_DESTROY_PENDING, false, TaskAnswer::Refused}})
    {
        SCOPED_TRACE(status);
        answerClaim(status, own);
        auto answer = helper->start(request);
        EXPECT_EQ(expected, answer.answer);
        EXPECT_EQ(status, answer.status);
        EXPECT_EQ(task, answer.task);
        EXPECT_EQ("req", answer.request_id);
        EXPECT_EQ(visorNow, answer.now);
        ASSERT_TRUE(answer.claim);
        EXPECT_EQ(8u, answer.claim->number);
        EXPECT_FALSE(answer.reason.empty());
    }
    EXPECT_EQ(8u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(0u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, DroppedReplyRepeatsTheSameGeneratedRequest)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    listClaims({makeClaim(1)});
    request.request_id.clear();
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    std::string idFromFirstRequest;
    onPause = [&]
    {
        auto [id, claim] = received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim);
        idFromFirstRequest = claim.request_id;
        state().replayCompleteThrough = UINT64_MAX;
    };
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(1u, state().replayCalls.load());
    ASSERT_TRUE(answer.claim);
    EXPECT_EQ(1u, answer.claim->number);
    EXPECT_FALSE(idFromFirstRequest.empty());
    EXPECT_EQ(idFromFirstRequest, answer.request_id);
    EXPECT_EQ(idFromFirstRequest, (std::get<1>(received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim))).request_id);
}

TEST_F(TaskClaimsHelper, RepeatedClaimStillChecksExpiredPredecessor)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Expired;
    previous.until = visorNow - 10 * second;
    answerClaim(CL_SUCCESS, true, previous);
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    auto answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_GE(state().replayCalls.load(), 1u);
}

TEST_F(TaskClaimsHelper, RetryThatFindsTheClaimEndedNeverStarts)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    onPause = [&] { answerClaim(CL_ERR_TASK_CLAIM_LOST); };
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_CLAIM_LOST, answer.status);
    EXPECT_FALSE(answer.reason.empty());
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(0u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, NoAnswerByTheClaimDeadlineReturnsTheRequestId)
{
    timing.ask_for = 40ms;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Claim).dropReplies = 1;
    request.request_id.clear();
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, answer.status);
    EXPECT_FALSE(answer.reason.empty());
    EXPECT_FALSE(answer.request_id.empty());
    EXPECT_EQ(answer.request_id, (std::get<1>(received<ClientId, TaskClaimRequest>(TaskClaimRpc::Claim))).request_id);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(0u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, StartWaitsForAVisorThatIsShuttingDown)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).status = CL_ERR_SHUTDOWN_INCOMPLETE;
    state().acquireStatus = CL_ERR_SHUTDOWN_INCOMPLETE;
    onPause = [&]
    {
        if(pauses == 2)
            answerClaim();
        else if(pauses == 4)
            state().acquireStatus = CL_SUCCESS;
    };
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_EQ(3u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(3u, state().acquisitions.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
}

TEST_F(TaskClaimsHelper, StartIsUnknownWhenTheVisorShutsDownUntilTheDeadline)
{
    fixedNow = Clock::now();
    timing.ask_for = 60s;
    timing.pause = 20s;
    ASSERT_NO_FATAL_FAILURE(connect());
    rpcFor(TaskClaimRpc::Claim).status = CL_ERR_SHUTDOWN_INCOMPLETE;
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_SHUTDOWN_INCOMPLETE, answer.status);
    // At 0, 20 and 40 s; at 60 s no time is left.
    EXPECT_EQ(3u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(0u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, DoesNotPauseWhenThereIsNoTimeForAnotherTry)
{
    timing.ask_for = 100ms;
    timing.pause = 1s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Claim).status = CL_ERR_RPC_CAPACITY;
    EXPECT_EQ(TaskAnswer::Unknown, helper->start(request).answer);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Claim).calls.load());
    EXPECT_EQ(0u, pauses);
}

TEST_F(TaskClaimsHelper, CompleteEmptyReplayStartsAndFiltersByKindAndName)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_EQ(CL_SUCCESS, answer.status);
    EXPECT_EQ(1u, state().acquisitions.load());
    EXPECT_EQ(0u, state().existingAcquisitions.load());
    EXPECT_EQ(1u, state().replayCalls.load());
    EventPredicate predicate{{"task.done", "task.failed"}, {}, {{"task.name", task}}, {}, {}};
    EXPECT_EQ(rpc::serializeBulk(predicate), state().replayPredicate.snapshot());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
}

TEST_F(TaskClaimsHelper, StartAsksOnceWhetherTheClaimIsStillHeldAfterTheLookup)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_EQ(CL_SUCCESS, answer.status);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::List).calls.load());
    auto [id, query] = received<ClientId, TaskClaimQuery>(TaskClaimRpc::List);
    EXPECT_EQ(client->client_id(), id);
    EXPECT_EQ(rpc::serializeBulk(TaskClaimQuery{chronicle, task, true, {}, "", 1}), rpc::serializeBulk(query));
}

TEST_F(TaskClaimsHelper, ClaimEndedByOthersDuringTheLookupNeverStarts)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Released;
    previous.until = visorNow - 50 * second;
    answerClaim(CL_SUCCESS, true, previous);
    auto released = makeClaim(8), expired = makeClaim(8);
    released.state = TaskClaimState::Released;
    expired.state = TaskClaimState::Expired;
    struct Case
    {
        char const* name;
        int status;
        std::vector<TaskClaim> claims;
    };
    unsigned asked = 0;
    for(auto const& one: {Case{"released", CL_SUCCESS, {released}},
                          Case{"taken over", CL_SUCCESS, {makeClaim(9)}},
                          Case{"expired", CL_SUCCESS, {expired}},
                          Case{"a new catalog", CL_SUCCESS, {}},
                          Case{"chronicle destroyed", CL_ERR_NOT_EXIST, {}}})
    {
        SCOPED_TRACE(one.name);
        rpcFor(TaskClaimRpc::List)
                .replyOverride.store(
                        rpc::serializeBulk(TaskClaimList{one.status, visorNow + second, one.claims, false}));
        auto answer = helper->start(request);
        EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
        EXPECT_EQ(CL_ERR_TASK_CLAIM_LOST, answer.status);
        EXPECT_EQ("The task claim ended during the outcome lookup.", answer.reason);
        EXPECT_EQ("req", answer.request_id);
        EXPECT_EQ(visorNow + second, answer.now);
        EXPECT_FALSE(answer.claim);
        ASSERT_TRUE(answer.previous);
        EXPECT_EQ(7u, answer.previous->number);
        EXPECT_EQ(++asked, rpcFor(TaskClaimRpc::List).calls.load());
    }
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Finish).calls.load());
}

TEST_F(TaskClaimsHelper, StartsWhenTheVisorDoesNotAnswerAfterTheLookup)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    rpcFor(TaskClaimRpc::List).dropReplies = 1;
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_EQ(CL_SUCCESS, answer.status);
    ASSERT_TRUE(answer.claim);
    EXPECT_EQ(8u, answer.claim->number);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::List).calls.load());
    EXPECT_EQ(0u, pauses);
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
}

TEST_F(TaskClaimsHelper, ClaimThatExpiresDuringTheQuestionAfterTheLookupNeverStarts)
{
    fixedNow = Clock::now();
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim(CL_SUCCESS, true, {}, visorNow + second);
    bool asked = false;
    onNow = [&]
    {
        if(!asked && rpcFor(TaskClaimRpc::List).calls.load() != 0)
        {
            asked = true;
            advanced += 2s;
        }
    };
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
    EXPECT_TRUE(asked);
}

TEST_F(TaskClaimsHelper, ShortCoverageReleasesTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayCompleteThrough = visorNow - 61 * second;
    expectUnknownAndRelease(helper->start(request), CL_ERR_PARTIAL_RESULT);
    EXPECT_GT(state().replayCalls.load(), 1u);
}

TEST_F(TaskClaimsHelper, PartialReplyWithAnOutcomeStillReleasesTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayComplete = false;
    addOutcome("task.done", "7");
    expectUnknownAndRelease(helper->start(request), CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Finish).calls.load());
}

TEST_F(TaskClaimsHelper, AbsentKeepersOrPlayerReleaseTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    expectUnknownAndRelease(helper->start(request), CL_ERR_NO_KEEPERS);
    state().acquireStatus = CL_SUCCESS;
    state().replayEnabled = false;
    auto noPlayer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Unknown, noPlayer.answer);
    EXPECT_FALSE(noPlayer.reason.empty());
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Release).calls.load());
    EXPECT_EQ(0u, state().replayCalls.load());
}

TEST_F(TaskClaimsHelper, StartWaitsForKeepersAndPlayerAfterARestart)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "7", resultId);
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    state().replayBadAck = true; // CL_ERR_NO_PLAYERS
    onPause = [&]
    {
        if(pauses == 1)
            state().acquireStatus = CL_SUCCESS;
        else
            state().replayBadAck = false;
    };
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_DONE, answer.status);
    EXPECT_EQ(2u, pauses);
    EXPECT_EQ(2u, state().replayCalls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
    expectFinish(TaskClaimState::Done, resultId, "from an earlier record");
}

TEST_F(TaskClaimsHelper, StartWithoutKeepersAsksUntilItsLimit)
{
    fixedNow = Clock::now();
    timing.look_up_for = 30s;
    timing.pause = 10s;
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    expectUnknownAndRelease(helper->start(request), CL_ERR_NO_KEEPERS);
    // At 0, 10 and 20 s; at 30 s no time is left.
    EXPECT_EQ(3u, state().acquisitions.load());
    EXPECT_EQ(20s, advanced);
}

TEST_F(TaskClaimsHelper, WriterOnlyClientReleasesTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    answerClaim();
    expectUnknownAndRelease(helper->start(request), CL_ERR_NOT_READER_MODE);
    EXPECT_EQ(0u, state().acquisitions.load());
    EXPECT_EQ(0u, state().replayCalls.load());
}

TEST_F(TaskClaimsHelper, DisabledLookupAndRedoDoNotAcquireOrReplay)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    request.look_up = false;
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    request.look_up = true;
    request.after = 7;
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    EXPECT_EQ(0u, state().acquisitions.load());
    EXPECT_EQ(0u, state().replayCalls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::List).calls.load());
}

TEST_F(TaskClaimsHelper, RecordsRequireReadableNumbersAndExcludeTheNewClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "");
    addOutcome("task.failed", "bad");
    addOutcome("task.done", "18446744073709551616");
    addOutcome("task.failed", "8");
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Start, answer.answer);
    EXPECT_FALSE(answer.outcome_record);
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Finish).calls.load());
}

TEST_F(TaskClaimsHelper, IgnoresOtherTaskNamesAndKinds)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "10", {}, "simulate/200");
    addOutcome("task.failed", "11", {}, "simulate/1000");
    addOutcome("task.note", "12");
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Finish).calls.load());
}

TEST_F(TaskClaimsHelper, FindsOutcomeStampedAfterTheVisorReply)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayFilterRange = true;
    addOutcome("task.done", "7", resultId, task, visorNow + 2 * second);
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ((EventId{chronicle, story, visorNow + 2 * second, 1, 0}), answer.outcome_record);
    expectFinish(TaskClaimState::Done, resultId, "from an earlier record");
}

TEST_F(TaskClaimsHelper, FindsOutcomeStampedAtThePredecessorsExpiry)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Expired;
    previous.until = visorNow;
    answerClaim(CL_SUCCESS, true, previous);
    state().replayFilterRange = true;
    state().replayCompleteThrough = visorNow + 1;
    addOutcome("task.failed", "7", resultId, task, visorNow);
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::FailedBefore, answer.answer);
    EXPECT_EQ((EventId{chronicle, story, visorNow, 1, 0}), answer.outcome_record);
    expectFinish(TaskClaimState::Failed, resultId, "from an earlier record");
}

TEST_F(TaskClaimsHelper, EarlierOutcomeUsesHighestNumberAndResultLink)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "7", resultId);
    addOutcome("task.failed", "5");
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_DONE, answer.status);
    EXPECT_EQ((EventId{chronicle, story, 150, 1, 0}), answer.outcome_record);
    expectFinish(TaskClaimState::Done, resultId, "from an earlier record");
    EXPECT_EQ(0u, state().durableCalls.load());
}

TEST_F(TaskClaimsHelper, TiedClaimNumbersUseTheNewestOutcome)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "7", resultId);
    addOutcome("task.failed", "7");
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::FailedBefore, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_FAILED_BEFORE, answer.status);
    EventId earlier{chronicle, story, 151, 1, 1};
    EXPECT_EQ(earlier, answer.outcome_record);
    expectFinish(TaskClaimState::Failed, earlier, "from an earlier record");
}

TEST_F(TaskClaimsHelper, UnansweredFinishDoesNotHideFoundOutcome)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    addOutcome("task.done", "7");
    rpcFor(TaskClaimRpc::Finish).dropReplies = 1;
    auto answer = helper->start(request);
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_DONE, answer.status);
    EXPECT_TRUE(answer.outcome_record);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Finish).calls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
}

TEST_F(TaskClaimsHelper, ExpiredPredecessorRequiresAReadToItsEnd)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Expired;
    previous.until = visorNow - 10 * second;
    answerClaim(CL_SUCCESS, true, previous);
    onPause = [&] { state().replayCompleteThrough = previous.until; };
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    EXPECT_EQ(2u, state().replayCalls.load());
}

// An outcome was written just before the previous claim was released.
TEST_F(TaskClaimsHelper, OutcomeWrittenBeforeAReleaseIsFound)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    struct Case
    {
        char const* name;
        uint64_t number, written, claimedAt, until;
    };
    uint64_t const required = visorNow - 5 * second;
    for(auto const& one:
        {// Its time ran out before the finish. The next start could not complete its lookup.
         Case{"claim 6 expired", 6, visorNow - 9 * second, visorNow - 8 * second, required},
         // The holder came back, released its own claim and asked again.
         Case{"claim 7 itself", 7, visorNow - second, visorNow - 500 * second, visorNow + 100 * second},
         // It worked and was released, and the lookup of the next start was not complete.
         Case{"claim 6 released", 6, visorNow - 3 * second, visorNow - 2 * second, visorNow + 2 * second}})
    {
        SCOPED_TRACE(one.name);
        auto previous = makeClaim(7);
        previous.state = TaskClaimState::Released;
        previous.claimed_at = one.claimedAt;
        previous.until = one.until;
        answerClaim(CL_SUCCESS, true, previous);
        state().replayEventCount = 0;
        state().replayCompleteThrough = one.written;
        onPause = [&]
        {
            if(state().replayEventCount.load() == 0)
                addOutcome("task.done", std::to_string(one.number), resultId, task, one.written);
            state().replayCompleteThrough = visorNow;
        };
        EXPECT_EQ(TaskAnswer::Done, helper->start(request).answer);
        expectFinish(TaskClaimState::Done, resultId, "from an earlier record");
    }
    EXPECT_EQ(6u, state().replayCalls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Release).calls.load());
}

TEST_F(TaskClaimsHelper, ChecksFreshnessAgainstReleasedPredecessorToTheNanosecond)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Released;
    previous.claimed_at = visorNow - 500 * second;
    for(auto [until, required]: std::array{std::pair{visorNow - 10 * second, visorNow - 10 * second},
                                           std::pair{visorNow + 100 * second, visorNow},
                                           // Released long ago: nothing to wait for.
                                           std::pair{visorNow - 70 * second, visorNow - 60 * second}})
    {
        SCOPED_TRACE(until);
        previous.until = until;
        answerClaim(CL_SUCCESS, true, previous);
        state().replayCompleteThrough = required - 1;
        expectUnknownAndRelease(helper->start(request), CL_ERR_PARTIAL_RESULT);
        state().replayCompleteThrough = required;
        EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    }
}

TEST_F(TaskClaimsHelper, IncompleteLookupOfAShortClaimAsksForALongerOne)
{
    fixedNow = Clock::now();
    timing.look_up_for = 30s;
    timing.pause = 1s;
    ASSERT_NO_FATAL_FAILURE(connect());
    state().replayCompleteThrough = visorNow - 61 * second;
    auto const hint = "A longer task claim gives the lookup more time.";
    answerClaim(CL_SUCCESS, true, {}, visorNow + 5 * second);
    auto answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_PARTIAL_RESULT);
    EXPECT_NE(std::string::npos, answer.reason.find(hint)) << answer.reason;
    // Here the limit of the lookup ends it, not the claim.
    answerClaim(CL_SUCCESS, true, {}, visorNow + 60 * second);
    answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(std::string::npos, answer.reason.find(hint)) << answer.reason;
}

TEST_F(TaskClaimsHelper, NoHintWhenALongerClaimWouldNotHelp)
{
    fixedNow = Clock::now();
    timing.look_up_for = 30s;
    timing.pause = 1s;
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim(CL_SUCCESS, true, {}, visorNow + 10 * second);
    state().acquireStatus = CL_ERR_DESTROY_PENDING;
    auto answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(std::string::npos, answer.reason.find("longer")) << answer.reason;
    EXPECT_EQ(1u, state().acquisitions.load());

    // The claim lasts as long as the lookup may take. The reply took 10 ms, so it ends just before.
    state().acquireStatus = CL_SUCCESS;
    state().replayCompleteThrough = visorNow - 61 * second;
    answerClaim(CL_SUCCESS, true, {}, visorNow + 30 * second);
    auto const calls = rpcFor(TaskClaimRpc::Claim).calls.load();
    bool answered = false;
    onNow = [&]
    {
        if(!answered && rpcFor(TaskClaimRpc::Claim).calls.load() > calls)
        {
            answered = true;
            advanced += 10ms;
        }
    };
    answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_PARTIAL_RESULT);
    EXPECT_TRUE(answered);
    EXPECT_EQ(std::string::npos, answer.reason.find("longer")) << answer.reason;
}

TEST_F(TaskClaimsHelper, ChecksFreshnessAgainstClaimedAtToTheNanosecond)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto claimedAt = visorNow - 10 * second;
    auto required = claimedAt - 60 * second;
    answerClaim(CL_SUCCESS, true, {}, visorNow + 60 * second, claimedAt);
    state().replayCompleteThrough = required - 1;
    expectUnknownAndRelease(helper->start(request), CL_ERR_PARTIAL_RESULT);
    state().replayCompleteThrough = required;
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
}

TEST_F(TaskClaimsHelper, ChecksFreshnessAgainstExpiredPredecessorToTheNanosecond)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    auto previous = makeClaim(7);
    previous.state = TaskClaimState::Expired;
    previous.until = visorNow - 10 * second;
    answerClaim(CL_SUCCESS, true, previous);
    state().replayCompleteThrough = previous.until - 1;
    expectUnknownAndRelease(helper->start(request), CL_ERR_PARTIAL_RESULT);
    state().replayCompleteThrough = previous.until;
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
}

TEST_F(TaskClaimsHelper, NeverStartsWhenClaimExpiresBeforeLookup)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim(CL_SUCCESS, true, {}, visorNow + second);
    unsigned observed = 0;
    onNow = [&]
    {
        unsigned calls = rpcFor(TaskClaimRpc::Claim).calls.load();
        if(calls > observed)
        {
            observed = calls;
            advanced += 2s;
        }
    };
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
    request.look_up = false;
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
    request.look_up = true;
    request.after = 7;
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(0u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, ClaimExpiresAfterACompleteReplay)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim(CL_SUCCESS, true, {}, visorNow + second);
    bool replaySeen = false;
    onNow = [&]
    {
        if(!replaySeen && state().replayCalls.load() != 0)
        {
            replaySeen = true;
            advanced += 2s;
        }
    };
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(1u, state().replayCalls.load());
}

TEST_F(TaskClaimsHelper, ClaimExpiresWhileWaitingForCompleteCoverage)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim(CL_SUCCESS, true, {}, visorNow + 100000000);
    state().replayCompleteThrough = 1;
    onPause = [&]
    {
        advanced += 100ms;
        state().replayCompleteThrough = visorNow;
    };
    expectUnknownAndRelease(helper->start(request), CL_ERR_TASK_CLAIM_LOST);
}

TEST_F(TaskClaimsHelper, UnconfirmedReleaseIsReported)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    rpcFor(TaskClaimRpc::Release).dropReplies = 1;
    auto answer = helper->start(request);
    expectUnknownAndRelease(answer, CL_ERR_NO_KEEPERS);
    EXPECT_NE(std::string::npos, answer.reason.find("may still be held"));
}

TEST_F(TaskClaimsHelper, ReportsWhenReleaseCanLeaveTheClaimHeld)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    for(auto status: {CL_ERR_UNKNOWN, CL_ERR_SHUTDOWN_INCOMPLETE, CL_ERR_TASK_DONE, CL_ERR_NOT_AUTHORIZED})
    {
        SCOPED_TRACE(status);
        rpcFor(TaskClaimRpc::Release).status = status;
        auto answer = helper->start(request);
        expectUnknownAndRelease(answer, CL_ERR_NO_KEEPERS);
        EXPECT_NE(std::string::npos, answer.reason.find("may still be held"));
    }
    for(auto status: {CL_SUCCESS, CL_ERR_TASK_CLAIM_LOST, CL_ERR_NOT_EXIST})
    {
        rpcFor(TaskClaimRpc::Release).status = status;
        auto answer = helper->start(request);
        EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
        EXPECT_EQ(std::string::npos, answer.reason.find("may still be held"));
    }
}

TEST_F(TaskClaimsHelper, ReadStopsAtLookupDeadlineAndClientCanReplayAgain)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayDropResponse = true;
    auto started = Clock::now();
    auto answer = helper->start(request);
    EXPECT_LT(Clock::now() - started, 800ms);
    expectUnknownAndRelease(answer, CL_ERR_QUERY_TIMED_OUT);
    EXPECT_EQ(1u, state().replayCalls.load());
    state().replayDropResponse = false;
    addOutcome("task.done", "7");
    std::vector<Event> events;
    ReplayInfo info;
    ASSERT_EQ(CL_SUCCESS, client->ReplayStory(chronicle, story, 0, visorNow, events, info));
    ASSERT_EQ(1u, events.size());
    EXPECT_EQ("ev-0", events.front().log_record());
}

TEST_F(TaskClaimsHelper, LostReadIsRepeatedWithinTheLookupTime)
{
    peer.portal.RPC_POLICY.replay_ms = RpcTimeoutPolicy{}.replay_ms;
    timing.look_up_for = 30s;
    timing.read_for = 200ms;
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayDropResponse = true;
    onPause = [&] { state().replayDropResponse = false; };
    auto started = Clock::now();
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    EXPECT_LT(Clock::now() - started, 10s);
    EXPECT_EQ(1u, pauses);
    EXPECT_EQ(2u, state().replayCalls.load());
}

TEST_F(TaskClaimsHelper, ReadAfterALostOneGetsTheRestOfTheLookupTime)
{
    fixedNow = Clock::now();
    timing.look_up_for = 1s;
    timing.read_for = 100ms;
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayDropResponse = true;
    std::vector<Clock::time_point> reads{Clock::now()};
    onPause = [&]
    {
        reads.push_back(Clock::now());
        advanced += 500ms;
    };
    expectUnknownAndRelease(helper->start(request), CL_ERR_QUERY_TIMED_OUT);
    ASSERT_GE(reads.size(), 2u);
    // The first read ends after 0.1 s, the second one after what is left, about 0.5 s.
    EXPECT_LT(reads[1] - reads[0], 450ms);
    EXPECT_EQ(2u, state().replayCalls.load());
    EXPECT_GE(Clock::now() - reads[1], 450ms);
}

TEST_F(TaskClaimsHelper, LookupDeadlineKeepsShorterClientReplayBudget)
{
    peer.portal.RPC_POLICY.replay_ms = 50;
    timing.look_up_for = 160ms;
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    state().replayDropResponse = true;
    expectUnknownAndRelease(helper->start(request), CL_ERR_QUERY_TIMED_OUT);
    EXPECT_GE(state().replayCalls.load(), 2u);
}

TEST_F(TaskClaimsHelper, FinishWritesOutcomeFieldsAndUsesExplicitResult)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    auto answer = helper->finish({task, 8, TaskClaimState::Failed, resultId, "output.txt", "exit 2"});
    EXPECT_EQ(TaskAnswer::FailedBefore, answer.answer);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    ASSERT_EQ(1u, state().eventCount.load());
    EXPECT_TRUE(state().events[0].durable);
    EXPECT_STREQ("output.txt", state().events[0].record);
    EventFields expected{"task.failed",
                         holder,
                         {{"task.name", task}, {"task.claim_number", "8"}, {"error.type", "exit 2"}},
                         {{"result", resultId}}};
    EXPECT_EQ(expected, writtenFields(0));
    EXPECT_EQ((EventId{chronicle, story, state().events[0].time, client->client_id(), state().events[0].eventIndex}),
              answer.outcome_record);
    auto [id, query] = received<ClientId, TaskClaimQuery>(TaskClaimRpc::List);
    EXPECT_EQ(client->client_id(), id);
    EXPECT_EQ(chronicle, query.chronicle);
    EXPECT_EQ(task, query.prefix);
    EXPECT_TRUE(query.exact);
    expectFinish(TaskClaimState::Failed, resultId);
}

TEST_F(TaskClaimsHelper, NoWalFallsBackToAcceptedAndUsesOutcomeId)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableStatus = CL_ERR_DURABILITY_UNAVAILABLE;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", "ignored"});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(1u, state().durableCalls.load());
    EXPECT_EQ(1u, state().records.load());
    ASSERT_EQ(2u, state().eventCount.load());
    EXPECT_FALSE(state().events[1].durable);
    EXPECT_STREQ("done", state().events[1].record);
    EXPECT_EQ((EventFields{"task.done", holder, {{"task.name", task}, {"task.claim_number", "8"}}, {}}),
              writtenFields(1));
    EXPECT_EQ(state().events[1].eventIndex, answer.outcome_record->index);
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, UnansweredAcceptedWriteRetriesAndLinksTheAcknowledgedEvent)
{
    peer.portal.RPC_POLICY.append_ms = 80;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableStatus = CL_ERR_DURABILITY_UNAVAILABLE;
    state().recordDelayMs = 220;
    onPause = [&] { state().recordDelayMs = 0; };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(1u, pauses);
    EXPECT_EQ(2u, state().records.load());
    ASSERT_TRUE(peer.until([&] { return state().eventCount.load() == 3; }));
    auto const& acknowledged = state().events[1];
    auto const& unanswered = state().events[2];
    EXPECT_LT(unanswered.eventIndex, acknowledged.eventIndex);
    EXPECT_EQ(acknowledged.eventIndex, answer.outcome_record->index);
    EXPECT_EQ(acknowledged.time, answer.outcome_record->time);
    EXPECT_EQ(writtenFields(1), writtenFields(2));
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, ThreeUnansweredAcceptedWritesStillFinishTheClaim)
{
    peer.portal.RPC_POLICY.append_ms = 80;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableStatus = CL_ERR_DURABILITY_UNAVAILABLE;
    state().recordDelayMs = 220;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ(CL_SUCCESS, answer.status);
    EXPECT_TRUE(answer.record_missing);
    EXPECT_FALSE(answer.outcome_record);
    EXPECT_NE(std::string::npos, answer.reason.find("may be missing"));
    EXPECT_EQ(3u, state().records.load());
    EXPECT_EQ(2u, pauses);
    ASSERT_TRUE(peer.until([&] { return state().eventCount.load() == 4; }));
    expectFinish(TaskClaimState::Done, {});
}

TEST_F(TaskClaimsHelper, UnansweredDurableWriteRetriesTheSameEventThreeTimes)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableDelayMs = 500;
    auto recover = std::async(std::launch::async,
                              [&]
                              {
                                  if(!peer.until([&] { return state().durableCalls.load() == 2; }))
                                      return false;
                                  // The peer snapshots its delay on entry to each call.
                                  std::this_thread::sleep_for(30ms);
                                  state().durableDelayMs = 0;
                                  return true;
                              });
    auto answer = helper->finish({task, 8, TaskClaimState::Failed, {}, "", "exit 1"});
    EXPECT_TRUE(recover.get());
    EXPECT_EQ(TaskAnswer::FailedBefore, answer.answer);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    ASSERT_EQ(3u, state().durableCalls.load());
    ASSERT_TRUE(peer.until([&] { return state().eventCount.load() == 3; }));
    for(auto i: {0, 1, 2})
    {
        EXPECT_EQ(answer.outcome_record->time, state().events[i].time);
        EXPECT_EQ(answer.outcome_record->client_id, state().events[i].clientId);
        EXPECT_EQ(answer.outcome_record->index, state().events[i].eventIndex);
    }
    EXPECT_STREQ("failed", state().events[2].record);
    expectFinish(TaskClaimState::Failed, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, ThreeUnansweredWritesStillFinishTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableDelayMs = 320;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_EQ(CL_SUCCESS, answer.status);
    EXPECT_TRUE(answer.record_missing);
    EXPECT_FALSE(answer.reason.empty());
    EXPECT_FALSE(answer.outcome_record);
    EXPECT_EQ(3u, state().durableCalls.load());
    EXPECT_EQ(0u, state().records.load());
    ASSERT_TRUE(peer.until([&] { return state().eventCount.load() == 3; }));
    expectFinish(TaskClaimState::Done, {});
}

TEST_F(TaskClaimsHelper, LostClaimLeavesItsOutcomeRecord)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(9), makeClaim(8)});
    rpcFor(TaskClaimRpc::Finish).status = CL_ERR_TASK_CLAIM_LOST;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, resultId, "", ""});
    EXPECT_EQ(TaskAnswer::Lost, answer.answer);
    EXPECT_EQ(CL_ERR_TASK_CLAIM_LOST, answer.status);
    EXPECT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, resultId);
}

TEST_F(TaskClaimsHelper, MissingHolderStillSendsFinish)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(9)}, true);
    rpcFor(TaskClaimRpc::Finish).status = CL_ERR_TASK_CLAIM_LOST;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, resultId, "", ""});
    EXPECT_EQ(TaskAnswer::Lost, answer.answer);
    EXPECT_TRUE(answer.record_missing);
    EXPECT_EQ(0u, state().acquisitions.load());
    expectFinish(TaskClaimState::Done, resultId);
}

TEST_F(TaskClaimsHelper, UnconfirmedFinishReportsWhetherItsRecordWasWritten)
{
    fixedNow = Clock::now();
    timing.pause = 8s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    FinishTask const finish{task, 8, TaskClaimState::Done, {}, "", ""};
    listClaims({makeClaim(8)});
    // Two calls of each finish, at 0 and 8 s of the 15 s.
    rpcFor(TaskClaimRpc::Finish).dropReplies = 4;
    auto written = helper->finish(finish);
    EXPECT_EQ(TaskAnswer::Unknown, written.answer);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, written.status);
    EXPECT_TRUE(written.outcome_record);
    EXPECT_FALSE(written.record_missing);
    expectFinish(TaskClaimState::Done, written.outcome_record);

    rpcFor(TaskClaimRpc::List).replyOverride.store("");
    rpcFor(TaskClaimRpc::List).status = CL_ERR_UNKNOWN;
    auto missing = helper->finish(finish);
    EXPECT_EQ(TaskAnswer::Unknown, missing.answer);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, missing.status);
    EXPECT_FALSE(missing.outcome_record);
    EXPECT_TRUE(missing.record_missing);
    EXPECT_EQ(4u, rpcFor(TaskClaimRpc::Finish).calls.load());
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, {});
}

TEST_F(TaskClaimsHelper, RetriesUnansweredListBeforeWritingTheOutcome)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    rpcFor(TaskClaimRpc::List).dropReplies = 1;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_TRUE(answer.outcome_record);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::List).calls.load());
    EXPECT_EQ(1u, state().durableCalls.load());
}

TEST_F(TaskClaimsHelper, FinishWaitsForKeepersAfterARestart)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    onPause = [&]
    {
        if(pauses == 2)
            state().acquireStatus = CL_SUCCESS;
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_EQ(2u, pauses);
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, FinishWaitsLongerThanAKeeperNeedsToNoticeANewVisor)
{
    fixedNow = Clock::now();
    timing.pause = 1s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    onPause = [&]
    {
        if(advanced >= 12s)
            state().acquireStatus = CL_SUCCESS;
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    ASSERT_TRUE(answer.outcome_record);
    EXPECT_EQ(12s, advanced);
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, FinishWaitsForAVisorThatIsShuttingDown)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::List).status = CL_ERR_SHUTDOWN_INCOMPLETE;
    state().acquireStatus = CL_ERR_SHUTDOWN_INCOMPLETE;
    onPause = [&]
    {
        if(pauses == 1)
            listClaims({makeClaim(8)});
        else
            state().acquireStatus = CL_SUCCESS;
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(2u, pauses);
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, VisorShutdownAfterTheRecordRepeatsOnlyTheFinishOfTheClaim)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    rpcFor(TaskClaimRpc::Finish).status = CL_ERR_SHUTDOWN_INCOMPLETE;
    onPause = [&]
    {
        if(pauses == 2)
            rpcFor(TaskClaimRpc::Finish).status = CL_SUCCESS;
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(3u, rpcFor(TaskClaimRpc::Finish).calls.load());
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, FinishGoesOnWhenNoVisorRunsAfterTheShutdown)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    auto& finish = rpcFor(TaskClaimRpc::Finish);
    finish.status = CL_ERR_SHUTDOWN_INCOMPLETE;
    onPause = [&]
    {
        if(pauses == 1)
        {
            finish.status = CL_SUCCESS;
            finish.dropReplies = 1;
        }
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(3u, finish.calls.load());
    EXPECT_EQ(1u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, VisorShutdownUntilTheLimitLeavesFinishUnknown)
{
    fixedNow = Clock::now();
    timing.pause = 3s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    rpcFor(TaskClaimRpc::Finish).status = CL_ERR_SHUTDOWN_INCOMPLETE;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_SHUTDOWN_INCOMPLETE, answer.status);
    EXPECT_TRUE(answer.outcome_record);
    // At 0, 3, 6, 9 and 12 s of the 15 s.
    EXPECT_EQ(5u, rpcFor(TaskClaimRpc::Finish).calls.load());
    EXPECT_EQ(1u, state().durableCalls.load());
}

TEST_F(TaskClaimsHelper, FinishWritesAgainWhenTheKeeperHadNoSpace)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableStatus = CL_ERR_DURABILITY_FULL;
    onPause = [&]
    {
        if(pauses == 2)
            state().durableStatus = CL_SUCCESS;
    };
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_FALSE(answer.record_missing);
    EXPECT_EQ(3u, state().durableCalls.load());
    EXPECT_EQ(0u, state().records.load());
    expectFinish(TaskClaimState::Done, answer.outcome_record);
}

TEST_F(TaskClaimsHelper, FinishWithoutSpaceStillFinishesTheClaimAfterItsLimit)
{
    fixedNow = Clock::now();
    timing.pause = 3s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().durableStatus = CL_ERR_DURABILITY_FULL;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_TRUE(answer.record_missing);
    // At 0, 3, 6, 9 and 12 s of the 15 s.
    EXPECT_EQ(5u, state().durableCalls.load());
    EXPECT_EQ(0u, state().records.load());
    expectFinish(TaskClaimState::Done, {});
}

TEST_F(TaskClaimsHelper, FinishWithoutKeepersStillFinishesTheClaimAfterItsLimit)
{
    fixedNow = Clock::now();
    timing.pause = 3s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(8)});
    state().acquireStatus = CL_ERR_NO_KEEPERS;
    auto answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
    EXPECT_EQ(TaskAnswer::Done, answer.answer);
    EXPECT_TRUE(answer.record_missing);
    EXPECT_FALSE(answer.outcome_record);
    // At 0, 3, 6, 9 and 12 s of the 15 s.
    EXPECT_EQ(5u, state().acquisitions.load());
    EXPECT_EQ(12s, advanced);
    EXPECT_EQ(0u, state().durableCalls.load());
    expectFinish(TaskClaimState::Done, {});
}

TEST_F(TaskClaimsHelper, InvalidFinishArgumentsAreRefusedBeforeAnyCall)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    std::array invalid{FinishTask{task, 0, TaskClaimState::Done, {}, "", ""},
                       FinishTask{"", 8, TaskClaimState::Done, {}, "", ""},
                       FinishTask{task, 8, TaskClaimState::Released, {}, "", ""},
                       FinishTask{task, 8, TaskClaimState::Done, EventId{"", "results", 10, 20, 30}, "", ""},
                       FinishTask{task, 8, TaskClaimState::Done, EventId{"project", "results", 0, 20, 30}, "", ""},
                       FinishTask{task, 8, TaskClaimState::Failed, {}, "", "\xff"},
                       FinishTask{task, 8, TaskClaimState::Failed, {}, "", std::string(kMaxFieldsBlockBytes, 'e')}};
    for(auto const& finish: invalid)
    {
        auto answer = helper->finish(finish);
        EXPECT_EQ(TaskAnswer::Refused, answer.answer);
        EXPECT_EQ(CL_ERR_INVALID_ARG, answer.status);
    }
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::List).calls.load());
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Finish).calls.load());
    EXPECT_EQ(0u, state().acquisitions.load());
    EXPECT_EQ(0u, state().durableCalls.load());
}

TEST_F(TaskClaimsHelper, FieldsTooLargeWithTheHolderFinishWithoutARecord)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    auto held = makeClaim(8);
    held.holder = std::string(kMaxTaskHolderBytes, 'h');
    listClaims({held});
    EventFields fields{"task.failed", {}, {{"task.name", task}, {"task.claim_number", "8"}, {"error.type", ""}}, {}};
    std::string const errorType(kMaxFieldsBlockBytes - encodeEventFields(fields).size(), 'e');
    fields.attributes["error.type"] = errorType;
    ASSERT_EQ(CL_SUCCESS, checkEventFields(fields));
    fields.actor = held.holder;
    ASSERT_NE(CL_SUCCESS, checkEventFields(fields));
    auto answer = helper->finish({task, 8, TaskClaimState::Failed, {}, "", errorType});
    EXPECT_EQ(TaskAnswer::FailedBefore, answer.answer);
    EXPECT_TRUE(answer.record_missing);
    EXPECT_FALSE(answer.outcome_record);
    EXPECT_EQ("The outcome record may be missing.", answer.reason);
    EXPECT_EQ(0u, state().durableCalls.load());
    EXPECT_EQ(0u, state().records.load());
    expectFinish(TaskClaimState::Failed, {});
}

TEST_F(TaskClaimsHelper, ConcurrentFinishesBothWrite)
{
    peer.portal.RPC_POLICY.control_ms = 800;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    listClaims({makeClaim(9), makeClaim(8)});
    state().delay = true;
    auto first =
            std::async(std::launch::async, [&] { return helper->finish({task, 8, TaskClaimState::Done, {}, "", ""}); });
    ASSERT_TRUE(peer.until([&] { return state().acquisitions.load() == 1; }));
    auto other =
            std::async(std::launch::async, [&] { return helper->finish({task, 9, TaskClaimState::Done, {}, "", ""}); });
    auto earlier = first.get();
    auto second = other.get();
    EXPECT_EQ(TaskAnswer::Done, earlier.answer);
    EXPECT_EQ(TaskAnswer::Done, second.answer);
    EXPECT_TRUE(earlier.outcome_record);
    EXPECT_TRUE(second.outcome_record);
    EXPECT_FALSE(earlier.record_missing);
    EXPECT_FALSE(second.record_missing);
    EXPECT_EQ(2u, state().durableCalls.load());
    EXPECT_EQ(1u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, ConcurrentStartAndFinishBothWriteTheirOutcomes)
{
    peer.portal.RPC_POLICY.control_ms = 800;
    timing.look_up_for = 1s;
    ASSERT_NO_FATAL_FAILURE(connect());
    auto other = makeClaim(9);
    other.task = "simulate/200";
    listClaims({other, makeClaim(8)});
    answerClaim();
    state().delay = true;
    auto startThenFinish = std::async(std::launch::async,
                                      [&]
                                      {
                                          auto answer = helper->start(request);
                                          if(answer.answer == TaskAnswer::Start)
                                              answer = helper->finish({task, 8, TaskClaimState::Done, {}, "", ""});
                                          return answer;
                                      });
    ASSERT_TRUE(peer.until([&] { return state().acquisitions.load() == 1; }));
    auto finish = std::async(std::launch::async,
                             [&] { return helper->finish({other.task, 9, TaskClaimState::Done, {}, "", ""}); });
    auto earlier = startThenFinish.get();
    auto second = finish.get();
    EXPECT_EQ(TaskAnswer::Done, earlier.answer);
    EXPECT_EQ(TaskAnswer::Done, second.answer);
    EXPECT_TRUE(earlier.outcome_record);
    EXPECT_TRUE(second.outcome_record);
    EXPECT_FALSE(earlier.record_missing);
    EXPECT_FALSE(second.record_missing);
    EXPECT_EQ(2u, state().durableCalls.load());
    EXPECT_EQ(1u, state().acquisitions.load());
}

TEST_F(TaskClaimsHelper, ConfirmExtendsOrReportsLost)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    EXPECT_EQ(TaskAnswer::Start, helper->confirm(task, 8, 60, hostNow).answer);
    for(int status:
        {CL_ERR_TASK_CLAIM_HELD, CL_ERR_TASK_CLAIM_LOST, CL_ERR_NOT_EXIST, CL_ERR_TASK_DONE, CL_ERR_TASK_FAILED_BEFORE})
    {
        SCOPED_TRACE(status);
        rpcFor(TaskClaimRpc::Extend).status = status;
        auto answer = helper->confirm(task, 8, 60, hostNow + 31 * second);
        EXPECT_EQ(TaskAnswer::Lost, answer.answer);
        EXPECT_EQ(status, answer.status);
    }
    EXPECT_EQ(6u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmWithThirtyOneSecondsLeftMayStartUnconfirmed)
{
    timing.confirm_first = 60ms;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    auto answer = helper->confirm(task, 8, 60, hostNow + 31 * second);
    EXPECT_EQ(TaskAnswer::StartUnconfirmed, answer.answer);
    EXPECT_EQ(CL_ERR_OUTCOME_UNCONFIRMED, answer.status);
    EXPECT_FALSE(answer.reason.empty());
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmTakesAVisorThatIsShuttingDownForASilentOne)
{
    timing.confirm_first = 60ms;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    auto& extend = rpcFor(TaskClaimRpc::Extend);
    extend.status = CL_ERR_SHUTDOWN_INCOMPLETE;
    auto enough = helper->confirm(task, 8, 60, hostNow + 31 * second);
    EXPECT_EQ(TaskAnswer::StartUnconfirmed, enough.answer);
    EXPECT_EQ(CL_ERR_SHUTDOWN_INCOMPLETE, enough.status);

    auto tooLittle = helper->confirm(task, 8, 60, hostNow + 29 * second);
    EXPECT_EQ(TaskAnswer::Unknown, tooLittle.answer);

    auto calls = extend.calls.load();
    pauses = 0;
    onPause = [&] { extend.status = CL_ERR_TASK_CLAIM_LOST; };
    EXPECT_EQ(TaskAnswer::Lost, helper->confirm(task, 8, 60, hostNow + 29 * second).answer);
    EXPECT_EQ(calls + 2, extend.calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmWithTwentyNineSecondsLeftRetriesAndStaysUnknown)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).status = CL_ERR_NO_CONNECTION;
    auto answer = helper->confirm(task, 8, 60, hostNow + 29 * second);
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_NO_CONNECTION, answer.status);
    EXPECT_GE(advanced, 240ms);
    EXPECT_GT(rpcFor(TaskClaimRpc::Extend).calls.load(), 1u);
}

TEST_F(TaskClaimsHelper, ConfirmSkipsAnotherTryWhenItWouldCrossTheMargin)
{
    timing.pause = 1s;
    timing.confirm_first = 2s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    EXPECT_EQ(TaskAnswer::StartUnconfirmed, helper->confirm(task, 8, 60, hostNow + 31 * second).answer);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Extend).calls.load());
    EXPECT_EQ(0u, pauses);
}

TEST_F(TaskClaimsHelper, ConfirmRetriesAfterAnUnansweredCallCrossesTheMargin)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    rpcFor(TaskClaimRpc::Extend).status = CL_ERR_NO_CONNECTION;
    auto answer = helper->confirm(task, 8, 60, hostNow + 30 * second + 50000000);
    EXPECT_EQ(TaskAnswer::Unknown, answer.answer);
    EXPECT_EQ(CL_ERR_NO_CONNECTION, answer.status);
    EXPECT_GT(rpcFor(TaskClaimRpc::Extend).calls.load(), 1u);
}

TEST_F(TaskClaimsHelper, ConfirmCantStartUnconfirmedAfterTheClaimExpires)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    bool jumped = false;
    onNow = [&]
    {
        if(!jumped && rpcFor(TaskClaimRpc::Extend).calls.load() != 0)
        {
            jumped = true;
            advanced += 35s;
        }
    };
    EXPECT_EQ(TaskAnswer::Unknown, helper->confirm(task, 8, 60, hostNow + 31 * second).answer);
    EXPECT_EQ(1u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmUsesVisorAnswerEvenAfterTheClaimExpires)
{
    timing.confirm_longest = 40s;
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    bool jumped = false;
    onNow = [&]
    {
        if(!jumped && rpcFor(TaskClaimRpc::Extend).calls.load() != 0)
        {
            jumped = true;
            advanced += 35s;
        }
    };
    EXPECT_EQ(TaskAnswer::Start, helper->confirm(task, 8, 60, hostNow + 31 * second).answer);
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmRefusesZeroClaimNumberWithoutCallingTheVisor)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    auto answer = helper->confirm(task, 0, 60, hostNow + 600 * second);
    EXPECT_EQ(TaskAnswer::Refused, answer.answer);
    EXPECT_EQ(CL_ERR_INVALID_ARG, answer.status);
    EXPECT_EQ(0u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, ConfirmGivesRestartingVisorTimeToReportLoss)
{
    ASSERT_NO_FATAL_FAILURE(connect(false));
    rpcFor(TaskClaimRpc::Extend).dropReplies = 1;
    onPause = [&] { rpcFor(TaskClaimRpc::Extend).status = CL_ERR_TASK_CLAIM_LOST; };
    auto answer = helper->confirm(task, 8, 60, hostNow + 600 * second);
    EXPECT_EQ(TaskAnswer::Lost, answer.answer);
    EXPECT_EQ(2u, rpcFor(TaskClaimRpc::Extend).calls.load());
}

TEST_F(TaskClaimsHelper, AcquiresAgainAfterCallerReleasesOutcomeStory)
{
    ASSERT_NO_FATAL_FAILURE(connect());
    answerClaim();
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    ASSERT_EQ(CL_SUCCESS, client->ReleaseStory(chronicle, story));
    listClaims({makeClaim(8)});
    EXPECT_EQ(TaskAnswer::Done, helper->finish({task, 8, TaskClaimState::Done, {}, "", ""}).answer);
    ASSERT_EQ(CL_SUCCESS, client->ReleaseStory(chronicle, story));
    EXPECT_EQ(TaskAnswer::Start, helper->start(request).answer);
    EXPECT_EQ(3u, state().acquisitions.load());
    EXPECT_EQ(2u, state().releases.load());
}
} // namespace
