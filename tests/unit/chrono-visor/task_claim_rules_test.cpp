#include <algorithm>
#include <limits>

#include <gtest/gtest.h>

#include <TaskClaimRules.h>

namespace
{
using namespace chronolog;
namespace rules = task_claim_rules;
using State = TaskClaimState;
using Change = rules::Change;

constexpr uint64_t now = 10'000'000'000;
constexpr uint64_t end = now + 5'000'000'000;
constexpr uint64_t number = 100;

TaskClaimRequest request(uint64_t after = 0)
{
    return {"project", "task", "holder", 5, "new note", "new request", after};
}

TaskClaim current(State state, uint64_t until = end)
{
    return {"project", "task", "holder", "old note", "old request", number, now - 1, until, state, {}};
}

void expectInsert(rules::Decision const& decision, std::optional<State> previous)
{
    ASSERT_EQ(decision.reply.status, CL_SUCCESS);
    EXPECT_EQ(decision.write, rules::Write::Insert);
    ASSERT_TRUE(decision.reply.claim);
    auto const& claim = *decision.reply.claim;
    EXPECT_EQ(claim.state, State::Held);
    EXPECT_EQ(claim.claimed_at, now);
    EXPECT_EQ(claim.until, end);
    EXPECT_EQ(claim.note, "new note");
    EXPECT_EQ(decision.reply.request_id, "new request");
    EXPECT_EQ(decision.reply.left(), end - now);
    ASSERT_EQ(decision.reply.previous.has_value(), previous.has_value());
    if(previous)
    {
        EXPECT_EQ(decision.reply.previous->state, *previous);
        EXPECT_EQ(decision.reply.previous->number, number);
        EXPECT_EQ(decision.reply.previous->note, "old note");
    }
}

TEST(TaskClaimRules, ClaimNoneReleasedOrExpired)
{
    expectInsert(rules::start(request(), now, end, nullptr, false), {});
    auto released = current(State::Released);
    expectInsert(rules::start(request(), now, end, &released, false), State::Released);
    auto expired = current(State::Held, now);
    expectInsert(rules::start(request(), now, end, &expired, false), State::Expired);
    EXPECT_EQ(expired.state, State::Held);
}

TEST(TaskClaimRules, LiveRepeatPreservesEveryField)
{
    auto old = current(State::Held, end + 10);
    for(bool takeover: {false, true})
    {
        auto req = request(number - 1);
        req.request_id = old.request_id;
        auto decision = rules::start(req, now, end, &old, takeover);
        ASSERT_EQ(decision.reply.status, CL_SUCCESS);
        EXPECT_EQ(decision.write, rules::Write::None);
        EXPECT_FALSE(decision.reply.previous);
        ASSERT_TRUE(decision.reply.claim);
        EXPECT_EQ(decision.reply.claim->number, number);
        EXPECT_EQ(decision.reply.claim->note, old.note);
        EXPECT_EQ(decision.reply.claim->claimed_at, old.claimed_at);
        EXPECT_EQ(decision.reply.claim->until, old.until);
        EXPECT_EQ(decision.reply.left(), old.until - now);
        EXPECT_EQ(decision.reply.request_id, req.request_id);
    }
}

TEST(TaskClaimRules, ClaimHeldReportsWhetherHolderMatches)
{
    auto old = current(State::Held);
    auto req = request(number);
    for(bool same: {true, false})
    {
        req.holder = same ? old.holder : "another holder";
        auto decision = rules::start(req, now, end, &old, false);
        ASSERT_EQ(decision.reply.status, CL_ERR_TASK_CLAIM_HELD);
        EXPECT_EQ(decision.reply.own, same);
        EXPECT_EQ(decision.write, rules::Write::None);
        EXPECT_EQ(decision.reply.left(), end - now);
        EXPECT_FALSE(decision.reply.previous);
    }
}

TEST(TaskClaimRules, ClaimDoneNeedsItsNumber)
{
    auto old = current(State::Done);
    expectInsert(rules::start(request(number), now, end, &old, false), State::Done);
    auto const decision = rules::start(request(number - 1), now, end, &old, false);
    EXPECT_EQ(decision.reply.status, CL_ERR_TASK_DONE);
    EXPECT_EQ(decision.write, rules::Write::None);
    EXPECT_EQ(decision.reply.left(), 0u);
}

TEST(TaskClaimRules, ClaimFailedNeedsItsNumber)
{
    auto old = current(State::Failed);
    expectInsert(rules::start(request(number), now, end, &old, false), State::Failed);
    auto const decision = rules::start(request(), now, end, &old, false);
    EXPECT_EQ(decision.reply.status, CL_ERR_TASK_FAILED_BEFORE);
    EXPECT_EQ(decision.write, rules::Write::None);
}

TEST(TaskClaimRules, DelayedCopyAfterReleaseOrExpiryIsLost)
{
    auto req = request(number);
    req.request_id = "old request";
    for(auto const& old: {current(State::Released), current(State::Held, now)})
        for(bool takeover: {false, true})
        {
            auto decision = rules::start(req, now, end, &old, takeover);
            ASSERT_EQ(decision.reply.status, CL_ERR_TASK_CLAIM_LOST);
            ASSERT_TRUE(decision.reply.claim);
            EXPECT_EQ(decision.reply.claim->state, old.state == State::Held ? State::Expired : State::Released);
            EXPECT_EQ(decision.write, rules::Write::None);
            EXPECT_FALSE(decision.reply.previous);
        }
}

TEST(TaskClaimRules, RequestHistoryBlocksOnlyAnInsert)
{
    auto old = current(State::Held);
    auto req = request(number);
    auto takeover = rules::start(req, now, end, &old, true);
    auto refused = rules::checkRequestHistory(takeover, &old, true);
    ASSERT_EQ(refused.reply.status, CL_ERR_TASK_CLAIM_LOST);
    ASSERT_TRUE(refused.reply.claim);
    EXPECT_EQ(refused.reply.claim->state, State::Held);
    EXPECT_EQ(refused.reply.claim->number, number);
    EXPECT_EQ(refused.reply.request_id, req.request_id);
    EXPECT_FALSE(refused.reply.previous);
    EXPECT_EQ(refused.write, rules::Write::None);
    EXPECT_EQ(rules::checkRequestHistory(std::move(takeover), &old, false).write, rules::Write::Insert);

    EXPECT_EQ(rules::checkRequestHistory(rules::start(req, now, end, &old, false), &old, true).reply.status,
              CL_ERR_TASK_CLAIM_HELD);
    req.request_id = old.request_id;
    auto repeat = rules::checkRequestHistory(rules::start(req, now, end, &old, true), &old, true);
    EXPECT_EQ(repeat.reply.status, CL_SUCCESS);
    EXPECT_EQ(repeat.write, rules::Write::None);
}

struct StateCase
{
    char const* name;
    State state;
    uint64_t until;
    int extend;
    int finish;
    int release;
    State previous;
};

class TaskClaimRulesByState: public ::testing::TestWithParam<StateCase>
{
};

TEST_P(TaskClaimRulesByState, Extend)
{
    auto const cell = GetParam();
    auto old = current(cell.state, cell.until);
    auto decision = rules::change({Change::Extend, number, "extended", 1}, now, &old, true);
    ASSERT_EQ(decision.reply.status, cell.extend);
    ASSERT_TRUE(decision.reply.claim);
    EXPECT_EQ(decision.reply.claim->number, number);
    EXPECT_TRUE(decision.reply.request_id.empty());
    EXPECT_FALSE(decision.reply.previous);
    if(cell.extend == CL_SUCCESS)
    {
        EXPECT_EQ(decision.write, rules::Write::Update);
        EXPECT_EQ(decision.reply.claim->state, State::Held);
        EXPECT_EQ(decision.reply.claim->until, std::max(cell.until, now + 1'000'000'000));
        EXPECT_EQ(decision.reply.claim->note, "extended");
    }
    else
    {
        EXPECT_EQ(decision.write, rules::Write::None);
    }
}

TEST_P(TaskClaimRulesByState, Finish)
{
    auto const cell = GetParam();
    auto old = current(cell.state, cell.until);
    old.result = EventId{"prior", "story", 1, 2, 3};
    EventId const result{"new", "story", 4, 5, 6};
    auto decision = rules::change({Change::Finish, number, "corrected", 0, State::Failed, result}, now, &old, true);
    ASSERT_EQ(decision.reply.status, cell.finish);
    ASSERT_TRUE(decision.reply.claim);
    if(cell.finish == CL_SUCCESS)
    {
        EXPECT_EQ(decision.write, rules::Write::Update);
        EXPECT_EQ(decision.reply.claim->state, State::Failed);
        EXPECT_EQ(decision.reply.claim->result, result);
        EXPECT_EQ(decision.reply.claim->note, "corrected");
        auto correction =
                rules::change({Change::Finish, number, {}, 0, State::Done}, now, &*decision.reply.claim, true);
        ASSERT_TRUE(correction.reply.claim);
        EXPECT_EQ(correction.reply.claim->state, State::Done);
        EXPECT_FALSE(correction.reply.claim->result);
        EXPECT_EQ(correction.reply.claim->note, "corrected");
    }
    else
    {
        EXPECT_EQ(decision.write, rules::Write::None);
    }
}

TEST_P(TaskClaimRulesByState, Release)
{
    auto const cell = GetParam();
    auto old = current(cell.state, cell.until);
    auto decision = rules::change({Change::Release, number}, now, &old, true);
    ASSERT_EQ(decision.reply.status, cell.release);
    ASSERT_TRUE(decision.reply.claim);
    EXPECT_EQ(decision.reply.claim->state, cell.release == CL_SUCCESS ? State::Released : old.state);
    EXPECT_EQ(decision.write,
              cell.release == CL_SUCCESS && cell.state != State::Released ? rules::Write::Update : rules::Write::None);
}

TEST_P(TaskClaimRulesByState, Takeover)
{
    auto const cell = GetParam();
    auto old = current(cell.state, cell.until);
    expectInsert(rules::start(request(number), now, end, &old, true), cell.previous);
}

INSTANTIATE_TEST_SUITE_P(
        Current,
        TaskClaimRulesByState,
        ::testing::Values(
                StateCase{"Held", State::Held, end, CL_SUCCESS, CL_SUCCESS, CL_SUCCESS, State::Replaced},
                StateCase{"TimeOver", State::Held, now, CL_SUCCESS, CL_SUCCESS, CL_SUCCESS, State::Expired},
                StateCase{"Done", State::Done, end, CL_ERR_TASK_DONE, CL_SUCCESS, CL_ERR_TASK_DONE, State::Done},
                StateCase{"Failed",
                          State::Failed,
                          end,
                          CL_ERR_TASK_FAILED_BEFORE,
                          CL_SUCCESS,
                          CL_ERR_TASK_FAILED_BEFORE,
                          State::Failed},
                StateCase{"Released",
                          State::Released,
                          end,
                          CL_ERR_TASK_CLAIM_LOST,
                          CL_ERR_TASK_CLAIM_LOST,
                          CL_SUCCESS,
                          State::Released}),
        [](auto const& cell) { return cell.param.name; });

TEST(TaskClaimRules, CurrentNumberRequired)
{
    auto old = current(State::Held, now);
    for(auto const& update: {rules::Update{Change::Extend, number - 1, {}, 1},
                             rules::Update{Change::Finish, number - 1},
                             rules::Update{Change::Release, number - 1}})
    {
        auto stale = rules::change(update, now, &old, true);
        EXPECT_EQ(stale.reply.status, CL_ERR_TASK_CLAIM_LOST);
        EXPECT_EQ(stale.write, rules::Write::None);
        ASSERT_TRUE(stale.reply.claim);
        EXPECT_EQ(stale.reply.claim->state, State::Expired);
        EXPECT_EQ(rules::change(update, now, &old, false).reply.status, CL_ERR_NOT_EXIST);
        EXPECT_EQ(rules::change(update, now, nullptr, false).reply.status, CL_ERR_NOT_EXIST);
    }
    EXPECT_EQ(rules::start(request(number - 1), now, end, &old, true).reply.status, CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(rules::start(request(number), now, end, nullptr, true).reply.status, CL_ERR_NOT_EXIST);
}

TEST(TaskClaimRules, EndTimeFitsSignedNanoseconds)
{
    constexpr uint64_t maxTime = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(rules::endTime(1, maxTime - 1'000'000'000), maxTime);
    EXPECT_FALSE(rules::endTime(1, maxTime - 999'999'999));
    EXPECT_FALSE(rules::endTime(0, now));
    EXPECT_FALSE(rules::endTime(std::numeric_limits<uint64_t>::max(), now));
    EXPECT_FALSE(rules::endTime(1, std::numeric_limits<uint64_t>::max()));
}
} // namespace
