// Unit tests for storyCoverage: each keeper's bound in event order, the story
// bound (the lowest of them), complete_through and the keepers holding it
// back, from the hot fetch replies of a replay.
//
// A keeper that answered with a claim covers every event below its
// final_below. A truncated reply holds a prefix, in event order, of what the
// keeper could send, so it covers up to and including its last served event
// when that is lower. A keeper that did not answer, was not fetched, or makes
// no claim covers nothing. complete_through is the story bound's time,
// clamped to the range's end.
//
// Each case models what the keepers hold and what the archive has, builds
// the replies the way the keeper's fetchRange does, replays them the way
// PlaybackService::prepareQuery does (splitHotRange, planReplay, the archive
// read) and checks by brute force that no event held anywhere at or below
// the story bound is missing from the reply.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <deque>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <HotRangeSplit.h>
#include <ReplayCoverage.h>

namespace chl = chronolog;
using chl::EventOrderPoint;
using chl::EventSequence;
using chl::FrontierState;
using chl::HoldingBackReason;

namespace
{
constexpr chl::StoryId kStory = 9;
constexpr uint64_t kStart = 100;
constexpr uint64_t kEnd = 1000;
// the player's hot fetch cap
constexpr std::size_t kMaxEvents = 262144;

chl::LogEvent event(uint64_t time, chl::ClientId client, chl::chrono_index index)
{
    return chl::LogEvent(kStory,
                         time,
                         client,
                         index,
                         "event@" + std::to_string(time) + ":" + std::to_string(client) + ":" + std::to_string(index));
}

EventSequence keyOf(chl::LogEvent const& log_event)
{
    return EventSequence{log_event.time(), log_event.clientId, log_event.index()};
}

// What one keeper holds for the story, and how its hot fetch goes.
struct KeeperModel
{
    enum class Fetch
    {
        ANSWERED,
        NO_ANSWER,
        NOT_FETCHED
    };

    std::string address;
    Fetch fetch = Fetch::ANSWERED;
    chl::SealedFrontier frontier{0, FrontierState::CLAIM};
    uint64_t known_W = 0;
    std::size_t max_events = kMaxEvents;
    // events of the sealed chunks it retains, each with whether its chunk is
    // visible in the archive
    std::vector<std::pair<chl::LogEvent, bool>> retained;
    // events it admitted into chunks not sealed yet, all at or above
    // final_below when it makes a claim
    std::vector<chl::LogEvent> unsealed;
    bool include_open = false;
};

struct StoryModel
{
    // a deque, so a reference keeper() returned stays valid as more are added
    std::deque<KeeperModel> keepers;
    // every event the archive has
    std::vector<chl::LogEvent> archive;

    KeeperModel& keeper(std::string const& address, uint64_t final_below)
    {
        keepers.emplace_back();
        keepers.back().address = address;
        keepers.back().frontier = chl::SealedFrontier{final_below, FrontierState::CLAIM};
        return keepers.back();
    }

    // an event of a chunk the archive shows, which the keeper still retains
    void retainVisible(KeeperModel& keeper, chl::LogEvent const& log_event)
    {
        keeper.retained.emplace_back(log_event, true);
        archive.push_back(log_event);
    }

    // an event of a chunk the grapher has not confirmed written
    void retainUnconfirmed(KeeperModel& keeper, chl::LogEvent const& log_event)
    {
        keeper.retained.emplace_back(log_event, false);
    }

    // an event the keeper freed: only once its known_W covered it and the
    // archive showed its chunk
    void freed(KeeperModel const& keeper, chl::LogEvent const& log_event)
    {
        ASSERT_LT(log_event.time(), keeper.known_W) << "a keeper frees only below its known_W";
        archive.push_back(log_event);
    }
};

// story_range_fetch with KeeperChunkRetentionStore::fetchRange: every
// retained event in [start, end) in EventSequence order, leaving out those of
// archive-visible chunks below known_W, cut at max_events; the frontier is
// sent whether or not the reply is truncated.
chl::HotRangeResponse fetchLikeKeeper(KeeperModel const& keeper, uint64_t start, uint64_t end)
{
    chl::HotRangeResponse response;
    response.known_W = keeper.known_W;
    std::map<EventSequence, std::pair<chl::LogEvent, bool>> merged;
    for(auto const& held: keeper.retained)
    {
        response.hot_floor = std::min(response.hot_floor, held.first.time());
        if(held.first.time() < start || held.first.time() >= end)
        {
            continue;
        }
        auto emplaced = merged.emplace(keyOf(held.first), held);
        emplaced.first->second.second = emplaced.first->second.second || held.second;
    }
    if(keeper.include_open)
    {
        for(auto const& open: keeper.unsealed)
        {
            if(start <= open.time() && open.time() < end)
            {
                merged.try_emplace(keyOf(open), open, false);
            }
        }
    }
    std::size_t served = 0;
    for(auto const& entry: merged)
    {
        bool const visible = entry.second.second;
        if(visible && entry.second.first.time() < keeper.known_W)
        {
            continue;
        }
        if(served >= keeper.max_events)
        {
            response.truncated = true;
            break;
        }
        (visible ? response.events : response.unconfirmed_events).push_back(entry.second.first);
        ++served;
    }
    response.final_below = keeper.frontier.value;
    response.frontier_state = keeper.frontier.state;
    return response;
}

struct ReplayOutcome
{
    chl::StoryCoverage coverage;
    uint64_t boundary = 0; // B
    // every keeper answered and one reports known_W 0: the whole range is
    // read from the archive though no keeper failed
    bool answeredWithoutWatermark = false;
    // every keeper answered and none truncated its reply
    bool answeredInFull = false;
    chl::ReplayPlan plan;
    // the reply's complete once the archive read is done: the reading agent
    // refuses a request ArchiveReadingRequest::is_valid rejects (start 0, or
    // start >= end) and answers it short, which clears complete
    bool complete = false;
    // the reply's events: the hot events and what the archive read returned
    std::set<EventSequence> reply;
};

// What PlaybackService::prepareQuery and the archive read make of the
// keepers' replies.
ReplayOutcome replay(StoryModel const& story, uint64_t start, uint64_t end)
{
    std::vector<chl::HotRangeResponse> hot;
    hot.reserve(story.keepers.size()); // the roster points into it
    std::vector<int> reply_of;
    bool all_answered = true, any_truncated = false;
    for(auto const& keeper: story.keepers)
    {
        if(keeper.fetch == KeeperModel::Fetch::NOT_FETCHED)
        {
            reply_of.push_back(-1);
            all_answered = false;
            continue;
        }
        if(keeper.fetch == KeeperModel::Fetch::NO_ANSWER)
        {
            // what KeeperHotFetchClient::unansweredResponse gives
            chl::HotRangeResponse unanswered;
            unanswered.answered = false;
            hot.push_back(unanswered);
        }
        else
        {
            hot.push_back(fetchLikeKeeper(keeper, start, end));
        }
        reply_of.push_back(static_cast<int>(hot.size()) - 1);
        all_answered = all_answered && hot.back().answered;
        any_truncated = any_truncated || hot.back().truncated;
    }
    std::vector<chl::KeeperReply> roster;
    for(std::size_t k = 0; k < story.keepers.size(); ++k)
    {
        roster.push_back(chl::KeeperReply{story.keepers[k].address, (reply_of[k] < 0) ? nullptr : &hot[reply_of[k]]});
    }

    ReplayOutcome outcome;
    outcome.coverage = chl::storyCoverage(roster, start, end);
    auto split = chl::splitHotRange(hot, start, end);
    outcome.boundary = split.boundary;
    outcome.answeredWithoutWatermark = all_answered && split.answeredWithoutWatermark;
    outcome.answeredInFull = all_answered && !any_truncated;
    outcome.plan = chl::planReplay(split, start, end, all_answered, any_truncated);
    bool const archive_refused = outcome.plan.archiveNeeded && !(start > 0 && start < outcome.plan.archiveEnd);
    outcome.complete = outcome.plan.complete && !archive_refused;
    for(auto const& log_event: split.hotEvents) { outcome.reply.insert(keyOf(log_event)); }
    if(outcome.plan.archiveNeeded && !archive_refused)
    {
        for(auto const& log_event: story.archive)
        {
            if(log_event.time() >= start && log_event.time() < outcome.plan.archiveEnd)
            {
                outcome.reply.insert(keyOf(log_event));
            }
        }
    }
    return outcome;
}

// Every event of [start, end) that a keeper holds (retained or not sealed
// yet) or the archive has, that lies at or below the story bound in event
// order or below complete_through, and that the reply lacks.
std::vector<EventSequence>
missedBelowBound(StoryModel const& story, uint64_t start, uint64_t end, ReplayOutcome const& outcome)
{
    std::set<EventSequence> held;
    for(auto const& keeper: story.keepers)
    {
        for(auto const& retained: keeper.retained) { held.insert(keyOf(retained.first)); }
        for(auto const& unsealed: keeper.unsealed) { held.insert(keyOf(unsealed)); }
    }
    for(auto const& archived: story.archive) { held.insert(keyOf(archived)); }
    std::vector<EventSequence> missed;
    for(auto const& key: held)
    {
        uint64_t const time = std::get<0>(key);
        if(time < start || time >= end)
        {
            continue;
        }
        bool const covered = (key <= outcome.coverage.bound) || (time < outcome.coverage.complete_through);
        if(covered && outcome.reply.count(key) == 0)
        {
            missed.push_back(key);
        }
    }
    return missed;
}

std::vector<std::string> describe(std::vector<chl::HoldingBack> const& holding_back)
{
    std::vector<std::string> described;
    for(auto const& entry: holding_back)
    {
        described.push_back(entry.keeper + " " + chl::holdingBackReasonName(entry.reason));
    }
    return described;
}

std::string join(std::vector<std::string> const& described)
{
    std::string joined;
    for(auto const& entry: described) { joined += (joined.empty() ? "" : ", ") + entry; }
    return joined;
}

std::string describe(std::vector<EventSequence> const& keys)
{
    std::string described;
    for(auto const& key: keys) { described += " " + chl::to_string(EventOrderPoint::atEvent(key)); }
    return described;
}

// Replays the story over [kStart, kEnd) and checks the brute-force property.
ReplayOutcome replayAndCheck(StoryModel const& story, uint64_t start = kStart, uint64_t end = kEnd)
{
    ReplayOutcome outcome = replay(story, start, end);
    auto missed = missedBelowBound(story, start, end, outcome);
    EXPECT_TRUE(missed.empty()) << "bound " << outcome.coverage.bound << ", complete_through "
                                << outcome.coverage.complete_through << ", missed" << describe(missed);
    // a reply every keeper answered in full is complete
    EXPECT_TRUE(!outcome.answeredInFull || outcome.complete);
    return outcome;
}

bool inReply(ReplayOutcome const& outcome, uint64_t time, chl::ClientId client, chl::chrono_index index)
{
    return outcome.reply.count(EventSequence{time, client, index}) > 0;
}

chl::HotRangeResponse claim(uint64_t final_below)
{
    chl::HotRangeResponse response;
    response.final_below = final_below;
    response.frontier_state = FrontierState::CLAIM;
    return response;
}
} // namespace

TEST(ReplayCoverage, StoryBoundIsTheLowestOfThreeKeepers)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    story.retainUnconfirmed(k1, event(400, 1, 0));
    k1.unsealed.push_back(event(520, 1, 1));
    auto& k2 = story.keeper("k2", 300);
    story.retainUnconfirmed(k2, event(250, 2, 0));
    k2.unsealed.push_back(event(310, 2, 1));
    auto& k3 = story.keeper("k3", 700);
    story.retainVisible(k3, event(650, 3, 0));
    k3.unsealed.push_back(event(720, 3, 1));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(300));
    EXPECT_EQ(outcome.coverage.complete_through, 300u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 claim"}));
    // k2's unsealed event at 310 is not in the reply, and the bound stops below it
    EXPECT_FALSE(inReply(outcome, 310, 2, 1));
}

TEST(ReplayCoverage, KeepersAtTheSameLowestClaimAreAllListed)
{
    StoryModel story;
    story.keeper("k1", 400);
    story.keeper("k2", 600);
    story.keeper("k3", 400);

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(400));
    EXPECT_EQ(outcome.coverage.complete_through, 400u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim", "k3 claim"}));
}

TEST(ReplayCoverage, KeeperThatDidNotAnswerClaimsNothing)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    story.retainUnconfirmed(k1, event(150, 1, 0));
    auto& k2 = story.keeper("k2", 600);
    k2.fetch = KeeperModel::Fetch::NO_ANSWER;
    story.retainUnconfirmed(k2, event(120, 2, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 no_answer"}));
    // only k2 has the event at 120, and the reply lacks it
    EXPECT_FALSE(inReply(outcome, 120, 2, 0));
}

TEST(ReplayCoverage, KeeperTheFanOutNeverFetchedClaimsNothing)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    story.retainUnconfirmed(k1, event(150, 1, 0));
    auto& k2 = story.keeper("k2", 600);
    k2.fetch = KeeperModel::Fetch::NOT_FETCHED;
    story.retainUnconfirmed(k2, event(120, 2, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 no_answer"}));
    EXPECT_FALSE(inReply(outcome, 120, 2, 0));
}

TEST(ReplayCoverage, KeeperInModeOffClaimsNothing)
{
    StoryModel story;
    story.keeper("k1", 500);
    auto& k2 = story.keeper("k2", 0);
    k2.frontier = chl::SealedFrontier{0, FrontierState::MODE_OFF};
    k2.unsealed.push_back(event(110, 2, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 mode_off"}));
}

TEST(ReplayCoverage, KeeperBeforeItsRestartGateClaimsNothing)
{
    StoryModel story;
    story.keeper("k1", 500);
    auto& k2 = story.keeper("k2", 0);
    k2.frontier = chl::SealedFrontier{0, FrontierState::RESTART_GATE};
    k2.unsealed.push_back(event(110, 2, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 restart_gate"}));
}

TEST(ReplayCoverage, KeeperAnsweringWithFrontierStateNoneCountsAsNoAnswer)
{
    StoryModel story;
    story.keeper("k1", 500);
    auto& k2 = story.keeper("k2", 0);
    k2.frontier = chl::SealedFrontier{0, FrontierState::NONE};
    k2.unsealed.push_back(event(110, 2, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 no_answer"}));
}

// Only CLAIM makes a claim: a final_below sent with any other state, or with a
// state this player does not know, is not used.
TEST(ReplayCoverage, FinalBelowWithoutAClaimIsNotUsed)
{
    std::vector<std::pair<FrontierState, HoldingBackReason>> const states{
            {FrontierState::NONE, HoldingBackReason::NO_ANSWER},
            {FrontierState::MODE_OFF, HoldingBackReason::MODE_OFF},
            {FrontierState::RESTART_GATE, HoldingBackReason::RESTART_GATE},
            {static_cast<FrontierState>(4), HoldingBackReason::NO_ANSWER},
            {static_cast<FrontierState>(255), HoldingBackReason::NO_ANSWER}};
    for(auto const& state: states)
    {
        chl::HotRangeResponse response = claim(900);
        response.frontier_state = state.first;
        auto bound = chl::keeperBound(&response, kStart);
        EXPECT_EQ(bound.bound, EventOrderPoint::atTime(0)) << static_cast<unsigned>(state.first);
        EXPECT_EQ(bound.reason, state.second) << static_cast<unsigned>(state.first);
    }
    // a reply the player marked unanswered, whatever it carries
    chl::HotRangeResponse unanswered = claim(900);
    unanswered.answered = false;
    auto bound = chl::keeperBound(&unanswered, kStart);
    EXPECT_EQ(bound.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(bound.reason, HoldingBackReason::NO_ANSWER);
    bound = chl::keeperBound(nullptr, kStart);
    EXPECT_EQ(bound.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(bound.reason, HoldingBackReason::NO_ANSWER);

    chl::HotRangeResponse other = claim(700);
    std::vector<chl::KeeperReply> roster{{"k1", &other}, {"k2", &unanswered}};
    auto coverage = chl::storyCoverage(roster, kStart, kEnd);
    EXPECT_EQ(coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(coverage.complete_through, 0u);
    EXPECT_EQ(describe(coverage.holding_back), (std::vector<std::string>{"k2 no_answer"}));
}

TEST(ReplayCoverage, ClaimOfZeroIsABoundOfZeroWithReasonClaim)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 0);
    k1.unsealed.push_back(event(110, 1, 0));
    story.keeper("k2", 500);

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim"}));
}

TEST(ReplayCoverage, EveryKeeperAtZeroIsListedWithItsReasonInRosterOrder)
{
    StoryModel story;
    story.keeper("k1", 0).fetch = KeeperModel::Fetch::NO_ANSWER;
    story.keeper("k2", 800);
    story.keeper("k3", 0).frontier = chl::SealedFrontier{0, FrontierState::MODE_OFF};
    story.keeper("k4", 0);
    story.keeper("k5", 0).fetch = KeeperModel::Fetch::NOT_FETCHED;
    story.keeper("k6", 0).frontier = chl::SealedFrontier{0, FrontierState::RESTART_GATE};

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(outcome.coverage.complete_through, 0u);
    EXPECT_EQ(describe(outcome.coverage.holding_back),
              (std::vector<std::string>{"k1 no_answer", "k3 mode_off", "k4 claim", "k5 no_answer", "k6 restart_gate"}));
}

TEST(ReplayCoverage, EmptyRosterClaimsNothing)
{
    auto coverage = chl::storyCoverage({}, kStart, kEnd);
    EXPECT_EQ(coverage.bound, EventOrderPoint::atTime(0));
    EXPECT_EQ(coverage.complete_through, 0u);
    ASSERT_EQ(coverage.holding_back.size(), 1u);
    EXPECT_EQ(coverage.holding_back[0].keeper, "");
    EXPECT_EQ(coverage.holding_back[0].reason, HoldingBackReason::NO_ROSTER);
}

TEST(ReplayCoverage, TruncatedReplyWhoseLastServedEventIsBelowFinalBelowStopsAtThatEvent)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.max_events = 2;
    story.retainUnconfirmed(k1, event(200, 1, 0));
    story.retainUnconfirmed(k1, event(250, 3, 1));
    story.retainUnconfirmed(k1, event(260, 1, 1)); // cut
    auto& k2 = story.keeper("k2", 600);
    story.retainUnconfirmed(k2, event(250, 2, 0)); // before the bound at the same time
    story.retainUnconfirmed(k2, event(250, 4, 0)); // after it

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(250, 3, 1));
    EXPECT_EQ(outcome.coverage.complete_through, 250u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 truncated"}));
    EXPECT_TRUE(inReply(outcome, 250, 2, 0));
    EXPECT_TRUE(inReply(outcome, 250, 3, 1));
    EXPECT_FALSE(inReply(outcome, 260, 1, 1));
}

TEST(ReplayCoverage, TruncatedReplyWhoseFinalBelowIsLowerStopsAtFinalBelow)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 200);
    k1.max_events = 2;
    story.retainUnconfirmed(k1, event(150, 1, 0));
    story.retainUnconfirmed(k1, event(300, 1, 1));
    story.retainUnconfirmed(k1, event(310, 1, 2)); // cut
    k1.unsealed.push_back(event(205, 1, 3));
    story.keeper("k2", 600);

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(200));
    EXPECT_EQ(outcome.coverage.complete_through, 200u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim"}));
}

// Truncated is given only when the last served event is strictly below the
// claim; at final_below's time the event lies above the claim.
TEST(ReplayCoverage, TruncatedReplyEndingAtFinalBelowsTimeStopsAtFinalBelow)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 300);
    k1.max_events = 1;
    story.retainUnconfirmed(k1, event(300, 1, 0));
    story.retainUnconfirmed(k1, event(300, 1, 1)); // cut

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(300));
    EXPECT_EQ(outcome.coverage.complete_through, 300u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim"}));

    // one tick lower, the event is below the claim
    StoryModel lower;
    auto& k2 = lower.keeper("k2", 300);
    k2.max_events = 1;
    lower.retainUnconfirmed(k2, event(299, 1, 0));
    lower.retainUnconfirmed(k2, event(299, 1, 1)); // cut
    outcome = replayAndCheck(lower);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(299, 1, 0));
    EXPECT_EQ(outcome.coverage.complete_through, 299u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 truncated"}));
}

TEST(ReplayCoverage, TruncatedReplyWithNoEventsStopsAtTheFetchStart)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.max_events = 0;
    story.retainUnconfirmed(k1, event(150, 1, 0)); // cut
    story.keeper("k2", 600);

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(kStart));
    EXPECT_EQ(outcome.coverage.complete_through, kStart);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 truncated"}));

    // with a claim below the fetch start, the claim is lower
    StoryModel below;
    auto& k3 = below.keeper("k3", 50);
    k3.max_events = 0;
    below.retainUnconfirmed(k3, event(150, 3, 0)); // cut
    outcome = replayAndCheck(below);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(50));
    EXPECT_EQ(outcome.coverage.complete_through, 50u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k3 claim"}));
}

// The last served key is the larger of the last keys of events and
// unconfirmed_events, whichever list has it.
TEST(ReplayCoverage, LastServedKeyIsTheLaterOfTheTwoListsLastEvents)
{
    {
        SCOPED_TRACE("last served in unconfirmed_events");
        StoryModel story;
        auto& k1 = story.keeper("k1", 500);
        k1.max_events = 2;
        story.retainVisible(k1, event(300, 1, 5));
        story.retainUnconfirmed(k1, event(320, 2, 0));
        story.retainVisible(k1, event(330, 1, 6)); // cut
        auto outcome = replayAndCheck(story);
        EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(320, 2, 0));
        EXPECT_EQ(outcome.coverage.complete_through, 320u);
        EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 truncated"}));
    }
    {
        SCOPED_TRACE("last served in events");
        StoryModel story;
        auto& k1 = story.keeper("k1", 500);
        k1.max_events = 2;
        story.retainUnconfirmed(k1, event(280, 9, 0));
        story.retainVisible(k1, event(300, 1, 5));
        story.retainUnconfirmed(k1, event(310, 1, 6)); // cut
        auto outcome = replayAndCheck(story);
        EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(300, 1, 5));
        EXPECT_EQ(outcome.coverage.complete_through, 300u);
    }
    {
        SCOPED_TRACE("both lists end at one time, the cut among equal-time events");
        StoryModel story;
        auto& k1 = story.keeper("k1", 500);
        k1.max_events = 2;
        story.retainVisible(k1, event(300, 2, 0));
        story.retainUnconfirmed(k1, event(300, 7, 0));
        // cut; unconfirmed, so the archive does not have it either
        story.retainUnconfirmed(k1, event(300, 9, 0));
        auto outcome = replayAndCheck(story);
        EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(300, 7, 0));
        EXPECT_EQ(outcome.coverage.complete_through, 300u);
        EXPECT_FALSE(inReply(outcome, 300, 9, 0));
    }
    {
        SCOPED_TRACE("crafted reply, events last");
        chl::HotRangeResponse response = claim(500);
        response.truncated = true;
        response.events.push_back(event(200, 1, 0));
        response.events.push_back(event(240, 4, 2));
        response.unconfirmed_events.push_back(event(240, 4, 1));
        auto bound = chl::keeperBound(&response, kStart);
        EXPECT_EQ(bound.bound, EventOrderPoint::atEvent(240, 4, 2));
        EXPECT_EQ(bound.reason, HoldingBackReason::TRUNCATED);
    }
    {
        SCOPED_TRACE("crafted reply, unconfirmed_events last");
        chl::HotRangeResponse response = claim(500);
        response.truncated = true;
        response.events.push_back(event(240, 4, 1));
        response.unconfirmed_events.push_back(event(200, 1, 0));
        response.unconfirmed_events.push_back(event(240, 5, 0));
        auto bound = chl::keeperBound(&response, kStart);
        EXPECT_EQ(bound.bound, EventOrderPoint::atEvent(240, 5, 0));
        EXPECT_EQ(bound.reason, HoldingBackReason::TRUNCATED);
    }
}

// A reply that is not truncated covers up to final_below whatever it served.
TEST(ReplayCoverage, UntruncatedReplyIsBoundByFinalBelowAlone)
{
    chl::HotRangeResponse response = claim(500);
    response.events.push_back(event(200, 1, 0));
    response.unconfirmed_events.push_back(event(450, 1, 1));
    auto bound = chl::keeperBound(&response, kStart);
    EXPECT_EQ(bound.bound, EventOrderPoint::atTime(500));
    EXPECT_EQ(bound.reason, HoldingBackReason::CLAIM);
}

TEST(ReplayCoverage, OpenEventsReachTheReplayWithoutAdvancingCompleteThrough)
{
    StoryModel story;
    auto& keeper = story.keeper("keeper", 500);
    auto const sealed = event(400, 1, 0);
    auto const open = event(600, 1, 1);
    story.retainUnconfirmed(keeper, sealed);
    keeper.unsealed.push_back(open);
    auto const sealed_only = replay(story, kStart, kEnd);
    EXPECT_EQ(sealed_only.reply, (std::set<EventSequence>{keyOf(sealed)}));
    EXPECT_EQ(sealed_only.coverage.complete_through, 500u);

    keeper.include_open = true;
    auto const with_open = replay(story, kStart, kEnd);
    EXPECT_EQ(with_open.reply, (std::set<EventSequence>{keyOf(sealed), keyOf(open)}));
    EXPECT_EQ(with_open.coverage.complete_through, sealed_only.coverage.complete_through);
}

TEST(ReplayCoverage, SeveralEventsAtTheBoundsTimeFromDifferentClients)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.max_events = 2;
    story.retainUnconfirmed(k1, event(300, 5, 0));
    story.retainUnconfirmed(k1, event(300, 5, 2));
    story.retainUnconfirmed(k1, event(300, 5, 4)); // cut
    story.retainUnconfirmed(k1, event(300, 8, 0)); // cut
    auto& k2 = story.keeper("k2", 600);
    story.retainUnconfirmed(k2, event(300, 1, 0));
    story.retainUnconfirmed(k2, event(300, 5, 1));
    story.retainUnconfirmed(k2, event(300, 5, 3));
    story.retainUnconfirmed(k2, event(300, 9, 0));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(300, 5, 2));
    // no part of the tick 300 is claimed
    EXPECT_EQ(outcome.coverage.complete_through, 300u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 truncated"}));
    // up to (300, 5, 2) the reply has every event, from both keepers
    EXPECT_TRUE(inReply(outcome, 300, 1, 0));
    EXPECT_TRUE(inReply(outcome, 300, 5, 0));
    EXPECT_TRUE(inReply(outcome, 300, 5, 1));
    EXPECT_TRUE(inReply(outcome, 300, 5, 2));
    // after it, k1's cut events are missing
    EXPECT_FALSE(inReply(outcome, 300, 5, 4));
    EXPECT_FALSE(inReply(outcome, 300, 8, 0));
}

// A late chunk (sealed after the grapher's W passed its end) is served in
// unconfirmed_events until the archive shows it, below B and below the
// keeper's own known_W. Its events count: the bound passes them, and the
// reply has them from the keeper, not from the archive.
TEST(ReplayCoverage, LateChunkBelowTheBoundaryAndKnownWIsInTheReply)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.known_W = 400;
    story.retainUnconfirmed(k1, event(150, 1, 0));
    story.retainUnconfirmed(k1, event(160, 1, 1));
    story.retainVisible(k1, event(420, 1, 2));
    story.freed(k1, event(200, 1, 3));
    auto& k2 = story.keeper("k2", 600);
    k2.known_W = 400;
    story.retainVisible(k2, event(380, 2, 0)); // below its known_W: left to the archive
    story.freed(k2, event(300, 2, 1));

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(500));
    EXPECT_EQ(outcome.coverage.complete_through, 500u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim"}));
    EXPECT_TRUE(inReply(outcome, 150, 1, 0));
    EXPECT_TRUE(inReply(outcome, 160, 1, 1));
    EXPECT_TRUE(inReply(outcome, 200, 1, 3));
    EXPECT_TRUE(inReply(outcome, 380, 2, 0));
}

// fetchRange leaves out archive-visible events below known_W but not a late
// chunk's: those use up max_events, and the bound stops at the last of them.
TEST(ReplayCoverage, LateChunkEventsUseUpTheCap)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.known_W = 400;
    k1.max_events = 2;
    story.retainVisible(k1, event(120, 1, 0)); // left out, not counted
    story.retainUnconfirmed(k1, event(150, 1, 1));
    story.retainUnconfirmed(k1, event(160, 1, 2));
    story.retainVisible(k1, event(420, 1, 3)); // cut
    story.keeper("k2", 600).known_W = 400;

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atEvent(160, 1, 2));
    EXPECT_EQ(outcome.coverage.complete_through, 160u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 truncated"}));
    EXPECT_TRUE(inReply(outcome, 120, 1, 0));
    EXPECT_TRUE(inReply(outcome, 150, 1, 1));
    EXPECT_TRUE(inReply(outcome, 160, 1, 2));
}

TEST(ReplayCoverage, CompleteThroughIsClampedToTheEnd)
{
    StoryModel story;
    story.keeper("k1", 2000);
    story.keeper("k2", 1500);

    auto outcome = replayAndCheck(story);
    EXPECT_EQ(outcome.coverage.bound, EventOrderPoint::atTime(1500));
    EXPECT_EQ(outcome.coverage.complete_through, kEnd);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k2 claim"}));
}

// A keeper keeps known_w in memory only: after a restart it reports known_W 0
// until the grapher's next report, and before the restart it may have freed
// archived events above the B the other keepers give. When an answered keeper
// reports known_W 0, the archive is read over the whole range. This covers a
// keeper restart while the grapher keeps running; a keeper and its grapher
// restarting together is a documented limit (HotRangeSplit.h).
TEST(ReplayCoverage, RestartedKeepersFreedEventAboveBIsReadFromTheArchive)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.known_W = 300; // under a high watermark it freed an archived event at 200
    story.freed(k1, event(200, 1, 0));
    k1.known_W = 0; // then restarted with a valid floor reservation, holding nothing
    auto& k2 = story.keeper("k2", 500);
    k2.known_W = 100; // the last watermark it heard

    auto outcome = replayAndCheck(story, 1, kEnd);
    EXPECT_EQ(outcome.boundary, 100u);
    EXPECT_EQ(outcome.coverage.complete_through, 500u);
    EXPECT_EQ(describe(outcome.coverage.holding_back), (std::vector<std::string>{"k1 claim", "k2 claim"}));
    EXPECT_TRUE(outcome.plan.archiveNeeded);
    EXPECT_EQ(outcome.plan.archiveEnd, kEnd);
    EXPECT_TRUE(outcome.plan.complete);
    EXPECT_TRUE(inReply(outcome, 200, 1, 0));
}

TEST(ReplayCoverage, EveryKeeperWithAWatermarkKeepsTheArchiveReadAtB)
{
    StoryModel story;
    auto& k1 = story.keeper("k1", 500);
    k1.known_W = 300;
    story.freed(k1, event(200, 1, 0));
    auto& k2 = story.keeper("k2", 500);
    k2.known_W = 100;

    auto outcome = replayAndCheck(story, 1, kEnd);
    EXPECT_EQ(outcome.boundary, 300u);
    EXPECT_EQ(outcome.coverage.complete_through, 500u);
    EXPECT_EQ(outcome.plan.archiveEnd, 300u);
    EXPECT_TRUE(inReply(outcome, 200, 1, 0));
}

// A keeper that has never heard a watermark for the story, such as one that
// never held any of it, reports known_W 0 like a restarted one, and the player
// cannot tell them apart: the archive is read over the whole range for it too.
// (A keeper that has freed its last chunk holds nothing but still reports its
// known_W.)
TEST(ReplayCoverage, KeeperHoldingNothingWithoutAWatermarkReadsTheArchiveOverTheWholeRange)
{
    StoryModel story;
    story.keeper("k1", 500);
    auto& k2 = story.keeper("k2", 500);
    k2.known_W = 100;
    story.freed(k2, event(50, 2, 0));
    story.retainUnconfirmed(k2, event(150, 2, 1));

    auto outcome = replayAndCheck(story, 1, kEnd);
    EXPECT_EQ(outcome.boundary, 100u);
    EXPECT_EQ(outcome.coverage.complete_through, 500u);
    EXPECT_EQ(outcome.plan.archiveEnd, kEnd);
    EXPECT_TRUE(inReply(outcome, 50, 2, 0));
    EXPECT_TRUE(inReply(outcome, 150, 2, 1));
}

// Brute force over random stories: several keepers, equal-time events from
// several clients, archive-visible chunks below known_W, late chunks below B
// and known_W, caps that cut among equal-time events, and restarted keepers
// that freed chunks under a watermark they no longer report (known_W 0),
// holding nothing or the chunks recovered from their WAL. Each keeper's state
// is one the keeper can be in: it frees only archive-visible events below the
// watermark it knew, and with a claim it holds nothing unsealed below
// final_below. A restarted keeper that has taken a lower watermark from a
// restarted grapher is left out: a keeper and its grapher restarting together
// is a documented limit (HotRangeSplit.h). Some ranges are empty. No event
// held anywhere at or below the story bound may be missing from the reply,
// and a reply every keeper answered in full must be complete: the model's
// archive read refuses an empty request as the reading agent does.
TEST(ReplayCoverage, NoEventAtOrBelowTheStoryBoundIsMissingFromTheReply)
{
    constexpr int kIterations = 20000;
    std::mt19937_64 random(0x7a11c0de);
    auto uniform = [&random](uint64_t low, uint64_t high)
    { return std::uniform_int_distribution<uint64_t>(low, high)(random); };
    auto chance = [&random](double p) { return std::bernoulli_distribution(p)(random); };

    std::map<std::string, int> seen; // how often each case came up
    int failures = 0;
    for(int iteration = 0; iteration < kIterations && failures < 5; ++iteration)
    {
        StoryModel story;
        uint64_t const start = uniform(1, 60);
        // empty ranges too: ReplayStory refuses neither equal endpoints
        uint64_t const end = chance(0.03) ? start : uniform(start, 140);
        std::size_t const keeper_count = chance(0.03) ? 0 : uniform(1, 4);
        std::map<chl::ClientId, chl::chrono_index> next_index;
        for(std::size_t k = 0; k < keeper_count; ++k)
        {
            KeeperModel& keeper = story.keeper("k" + std::to_string(k + 1), 0);
            double const fetch = std::uniform_real_distribution<double>(0, 1)(random);
            keeper.fetch = (fetch < 0.85)   ? KeeperModel::Fetch::ANSWERED
                           : (fetch < 0.93) ? KeeperModel::Fetch::NO_ANSWER
                                            : KeeperModel::Fetch::NOT_FETCHED;
            double const state = std::uniform_real_distribution<double>(0, 1)(random);
            bool const claims = state < 0.8;
            if(claims)
            {
                keeper.frontier = chl::SealedFrontier{uniform(0, 150), FrontierState::CLAIM};
            }
            else
            {
                // a final_below without a claim is not used, whatever it is
                FrontierState const other = (state < 0.86)   ? FrontierState::MODE_OFF
                                            : (state < 0.92) ? FrontierState::RESTART_GATE
                                            : (state < 0.97) ? FrontierState::NONE
                                                             : static_cast<FrontierState>(uniform(4, 255));
                keeper.frontier = chl::SealedFrontier{chance(0.5) ? 0 : uniform(1, 150), other};
            }
            // the watermark the keeper knew when it freed chunks; a restarted
            // keeper has lost it and reports 0
            uint64_t const watermark = chance(0.25) ? 0 : uniform(1, 150);
            bool const restarted = chance(0.15);
            bool const holds_nothing = restarted && chance(0.5);
            keeper.known_W = restarted ? 0 : watermark;
            keeper.max_events = chance(0.4) ? uniform(0, 12) : kMaxEvents;
            if(restarted)
            {
                seen["restarted keeper"]++;
            }

            // bursts of events at one time from several clients
            std::size_t const bursts = uniform(0, 8);
            for(std::size_t b = 0; b < bursts; ++b)
            {
                uint64_t const time = uniform(1, 150);
                std::size_t const burst = uniform(1, 4);
                for(std::size_t e = 0; e < burst; ++e)
                {
                    chl::ClientId const client = uniform(1, 4);
                    chl::LogEvent const log_event = event(time, client, next_index[client]++);
                    bool const may_be_unsealed = !claims || time >= keeper.frontier.value;
                    bool const may_be_freed = time < watermark;
                    double const where = std::uniform_real_distribution<double>(0, 1)(random);
                    if(may_be_freed && (where < 0.25 || holds_nothing))
                    {
                        story.archive.push_back(log_event);
                    }
                    else if(may_be_unsealed && (where < 0.4 || holds_nothing))
                    {
                        keeper.unsealed.push_back(log_event);
                    }
                    else if(holds_nothing)
                    {
                        // below its claim and not freed: a keeper holding
                        // nothing cannot have it
                        continue;
                    }
                    else if(where < 0.7)
                    {
                        story.retainVisible(keeper, log_event);
                    }
                    else
                    {
                        // a chunk the grapher has not confirmed; below known_W
                        // it is a late chunk. The archive may have it already.
                        story.retainUnconfirmed(keeper, log_event);
                        if(chance(0.2))
                        {
                            story.archive.push_back(log_event);
                        }
                    }
                }
            }
        }

        ReplayOutcome const outcome = replay(story, start, end);
        auto const missed = missedBelowBound(story, start, end, outcome);
        auto const& coverage = outcome.coverage;
        bool const consistent =
                coverage.complete_through == std::min(coverage.bound.time, end) && !coverage.holding_back.empty() &&
                std::none_of(coverage.holding_back.begin(),
                             coverage.holding_back.end(),
                             [](chl::HoldingBack const& entry) { return entry.reason == HoldingBackReason::NONE; }) &&
                (!outcome.answeredInFull || outcome.complete);
        if(!missed.empty() || !consistent)
        {
            ++failures;
            ADD_FAILURE() << "iteration " << iteration << ": range " << start << "-" << end << ", bound "
                          << coverage.bound << ", complete_through " << coverage.complete_through << ", holding back ["
                          << join(describe(coverage.holding_back)) << "], complete " << outcome.complete << ", missed"
                          << describe(missed);
        }
        for(auto const& entry: coverage.holding_back) { seen[chl::holdingBackReasonName(entry.reason)]++; }
        if(coverage.bound.has_id)
        {
            seen["identity bound"]++;
        }
        if(coverage.complete_through > start)
        {
            seen["claims part of the range"]++;
        }
        if(outcome.plan.archiveNeeded && outcome.plan.archiveEnd > outcome.boundary)
        {
            seen["archive read past B"]++;
        }
        if(outcome.answeredWithoutWatermark && outcome.boundary < end)
        {
            seen["whole range for known_W 0"]++;
        }
        if(outcome.answeredWithoutWatermark && start >= end)
        {
            seen["empty range for known_W 0"]++;
        }
    }
    // every case came up
    for(char const* name: {"no_answer",
                           "mode_off",
                           "restart_gate",
                           "no_roster",
                           "claim",
                           "truncated",
                           "identity bound",
                           "claims part of the range",
                           "restarted keeper",
                           "archive read past B",
                           "whole range for known_W 0",
                           "empty range for known_W 0"})
    {
        EXPECT_GT(seen[name], 50) << name;
    }
    std::cout << "[ replay coverage property ] " << kIterations << " iterations;";
    for(auto const& entry: seen) { std::cout << " " << entry.first << "=" << entry.second; }
    std::cout << std::endl;
}
