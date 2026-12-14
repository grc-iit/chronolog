// Unit tests for TailCut.h: where a tail's archive read goes, and the cut and
// next of one tail reply: the delivery
// bound, the events after the resume position and below it in event order,
// the cut at max_events, next and frontier.
//
// The brute-force property test at the end runs a whole tail the way
// PlaybackService does it, over a random model of keepers and archive files
// that changes from one call to the next, and checks that repeated calls from
// each next deliver every event exactly once, in event order.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <HotRangeSplit.h>
#include <ReplayCoverage.h>
#include <TailCut.h>

namespace chl = chronolog;

using chl::Event;
using chl::EventOrderPoint;
using chl::EventSequence;
using chl::TailPosition;

namespace
{
Event ev(uint64_t time, chl::ClientId client, chl::chrono_index index = 0)
{
    return Event(time, client, index, "e" + std::to_string(time) + ":" + std::to_string(client));
}

TailPosition after(uint64_t time, chl::ClientId client, chl::chrono_index index = 0)
{
    return TailPosition::After(ev(time, client, index));
}

chl::TailArchivePart noArchiveRead() { return chl::TailArchivePart{}; }

chl::TailArchivePart archiveStoppedAt(uint64_t stop_point)
{
    chl::TailArchivePart part;
    part.read = true;
    part.status = chl::CL_SUCCESS;
    part.stop_point = stop_point;
    return part;
}

chl::TailArchivePart archiveFailed()
{
    chl::TailArchivePart part;
    part.read = true;
    part.status = chl::CL_ERR_UNKNOWN;
    part.stop_point = 0;
    return part;
}

std::vector<EventSequence> keys(std::vector<Event> const& events)
{
    std::vector<EventSequence> out;
    for(auto const& event: events) { out.push_back(event.sequence()); }
    return out;
}

std::vector<EventSequence> keys(std::initializer_list<Event> events) { return keys(std::vector<Event>(events)); }
} // namespace

//------------------------------------------------------------------------------
// The cut and next

TEST(TailCut, CutInsideARunOfEqualTimeEventsResumesAtTheNextEventOfThatTime)
{
    std::vector<Event> hot{ev(50, 1), ev(50, 2), ev(50, 3), ev(50, 4), ev(50, 5)};
    auto first =
            chl::cutTail(TailPosition::FromStart(), 3, EventOrderPoint::atTime(100), false, noArchiveRead(), hot, {});
    EXPECT_EQ(first.status, chl::CL_SUCCESS);
    EXPECT_EQ(keys(first.events), keys({ev(50, 1), ev(50, 2), ev(50, 3)}));
    EXPECT_EQ(first.next, after(50, 3));
    EXPECT_TRUE(first.next.has_id);
    EXPECT_EQ(first.frontier, 100u);

    // the keepers fetch strictly after next, so the next call's hot events
    // start at (50, 4)
    auto second = chl::cutTail(first.next,
                               3,
                               EventOrderPoint::atTime(100),
                               false,
                               noArchiveRead(),
                               {ev(50, 4), ev(50, 5)},
                               {});
    EXPECT_EQ(keys(second.events), keys({ev(50, 4), ev(50, 5)}));
    EXPECT_EQ(second.next, TailPosition::FromTime(100));
    EXPECT_FALSE(second.next.has_id);
}

TEST(TailCut, CutLeavesOutEventsAtOrBeforeAfterEvenWhenTheyAreHandedIn)
{
    // a keeper never serves them, but the archive does: a file is read whole
    std::vector<Event> archived{ev(40, 1), ev(50, 1), ev(50, 2), ev(50, 3), ev(60, 1)};
    auto cut = chl::cutTail(after(50, 2), 10, EventOrderPoint::atTime(100), false, archiveStoppedAt(100), {}, archived);
    EXPECT_EQ(keys(cut.events), keys({ev(50, 3), ev(60, 1)}));
    EXPECT_EQ(cut.next, TailPosition::FromTime(100));
}

TEST(TailCut, NoCutNextIsTheBoundWithNoIdentity)
{
    auto cut = chl::cutTail(TailPosition::FromTime(10),
                            100,
                            EventOrderPoint::atTime(80),
                            false,
                            noArchiveRead(),
                            {ev(10, 1), ev(30, 2), ev(79, 1), ev(80, 1), ev(95, 3)},
                            {});
    // 80 and 95 are at or above the bound
    EXPECT_EQ(keys(cut.events), keys({ev(10, 1), ev(30, 2), ev(79, 1)}));
    EXPECT_EQ(cut.next, TailPosition::FromTime(80));
    EXPECT_FALSE(cut.next.has_id);
    EXPECT_EQ(cut.frontier, 80u);
}

TEST(TailCut, NoCutNextIsAnInclusiveBoundsIdentity)
{
    // a truncated keeper's last served event (60, 2, 0) is the story bound
    auto cut = chl::cutTail(TailPosition::FromStart(),
                            100,
                            EventOrderPoint::atEvent(60, 2, 0),
                            false,
                            noArchiveRead(),
                            {ev(20, 1), ev(60, 1), ev(60, 2), ev(60, 3)},
                            {});
    EXPECT_EQ(keys(cut.events), keys({ev(20, 1), ev(60, 1), ev(60, 2)}));
    EXPECT_EQ(cut.next, after(60, 2));
    EXPECT_TRUE(cut.next.has_id);
    // an inclusive bound at time t counts as t
    EXPECT_EQ(cut.frontier, 60u);
}

TEST(TailCut, CutExactlyAtTheLastEventBelowTheBoundStillNamesTheEvent)
{
    // max_events equals what is deliverable: nothing more was cut, so next is
    // the bound
    auto cut = chl::cutTail(TailPosition::FromStart(),
                            2,
                            EventOrderPoint::atTime(70),
                            false,
                            noArchiveRead(),
                            {ev(20, 1), ev(30, 1), ev(70, 1)},
                            {});
    EXPECT_EQ(keys(cut.events), keys({ev(20, 1), ev(30, 1)}));
    EXPECT_EQ(cut.next, TailPosition::FromTime(70));
}

TEST(TailCut, BoundBelowAfterGivesNoEventsAndNextIsAfter)
{
    auto cut = chl::cutTail(after(70, 1),
                            100,
                            EventOrderPoint::atTime(50),
                            false,
                            noArchiveRead(),
                            {ev(71, 1), ev(80, 1)},
                            {});
    EXPECT_EQ(cut.status, chl::CL_SUCCESS);
    EXPECT_TRUE(cut.events.empty());
    EXPECT_EQ(cut.next, after(70, 1));
    EXPECT_EQ(cut.frontier, 50u);
}

TEST(TailCut, BoundAtAfterGivesNoEventsAndNextIsAfter)
{
    // an idless after and the same idless bound
    auto idless = chl::cutTail(TailPosition::FromTime(70),
                               100,
                               EventOrderPoint::atTime(70),
                               false,
                               noArchiveRead(),
                               {ev(70, 1)},
                               {});
    EXPECT_TRUE(idless.events.empty());
    EXPECT_EQ(idless.next, TailPosition::FromTime(70));
    EXPECT_FALSE(idless.next.has_id);

    // after an event at 70, an idless bound at 70 orders before it
    auto identity =
            chl::cutTail(after(70, 2), 100, EventOrderPoint::atTime(70), false, noArchiveRead(), {ev(70, 3)}, {});
    EXPECT_TRUE(identity.events.empty());
    EXPECT_EQ(identity.next, after(70, 2));
    EXPECT_TRUE(identity.next.has_id);

    // the inclusive bound is after itself
    auto inclusive = chl::cutTail(after(70, 2),
                                  100,
                                  EventOrderPoint::atEvent(70, 2, 0),
                                  false,
                                  noArchiveRead(),
                                  {ev(70, 3)},
                                  {});
    EXPECT_TRUE(inclusive.events.empty());
    EXPECT_EQ(inclusive.next, after(70, 2));
}

TEST(TailCut, StoryBoundOfZeroStallsAFromStartTail)
{
    auto cut = chl::cutTail(TailPosition::FromStart(),
                            100,
                            EventOrderPoint::atTime(0),
                            false,
                            noArchiveRead(),
                            {ev(5, 1)},
                            {});
    EXPECT_TRUE(cut.events.empty());
    EXPECT_EQ(cut.next, TailPosition::FromStart());
    EXPECT_EQ(cut.frontier, 0u);
}

TEST(TailCut, ArchiveStopPointBelowTheStoryBoundIsTheDeliveryBound)
{
    // the archive read stopped at 40 with max_events reached; its last file
    // also held 45, past the stop point, which is not delivered
    std::vector<Event> archived{ev(10, 1), ev(20, 1), ev(30, 1), ev(45, 1)};
    std::vector<Event> hot{ev(60, 1)};
    auto cut = chl::cutTail(TailPosition::FromStart(),
                            3,
                            EventOrderPoint::atTime(100),
                            false,
                            archiveStoppedAt(40),
                            hot,
                            archived);
    EXPECT_EQ(keys(cut.events), keys({ev(10, 1), ev(20, 1), ev(30, 1)}));
    EXPECT_EQ(cut.next, TailPosition::FromTime(40));
    // the frontier stays the story bound, so the caller asks again at once
    EXPECT_EQ(cut.frontier, 100u);
    EXPECT_LT(cut.next.time, cut.frontier);
    EXPECT_FALSE(cut.archive_holding_back);
}

TEST(TailCut, ArchiveStopPointAtAnInclusiveStoryBoundsTimeStopsBeforeThatTime)
{
    // U is the lower in event order: a time with no identity orders before
    // every event at that time
    auto at_time = chl::cutTail(TailPosition::FromStart(),
                                100,
                                EventOrderPoint::atEvent(40, 2, 0),
                                false,
                                archiveStoppedAt(40),
                                {ev(40, 1), ev(40, 2)},
                                {ev(30, 1)});
    EXPECT_EQ(keys(at_time.events), keys({ev(30, 1)}));
    EXPECT_EQ(at_time.next, TailPosition::FromTime(40));

    // a stop point past the bound's time leaves the inclusive bound
    auto past = chl::cutTail(TailPosition::FromStart(),
                             100,
                             EventOrderPoint::atEvent(40, 2, 0),
                             false,
                             archiveStoppedAt(41),
                             {ev(40, 1), ev(40, 2)},
                             {ev(30, 1)});
    EXPECT_EQ(keys(past.events), keys({ev(30, 1), ev(40, 1), ev(40, 2)}));
    EXPECT_EQ(past.next, after(40, 2));
}

TEST(TailCut, ArchiveFailureHoldsTheTailAtAfter)
{
    for(auto const& from: {TailPosition::FromTime(30), after(30, 2), TailPosition::FromStart()})
    {
        auto cut = chl::cutTail(from,
                                100,
                                EventOrderPoint::atTime(100),
                                false,
                                archiveFailed(),
                                {ev(30, 3), ev(60, 1), ev(90, 1)},
                                {ev(35, 1)});
        EXPECT_EQ(cut.status, chl::CL_SUCCESS);
        EXPECT_TRUE(cut.events.empty());
        EXPECT_EQ(cut.next, from);
        EXPECT_EQ(cut.next.has_id, from.has_id);
        EXPECT_TRUE(cut.archive_holding_back);
    }
}

TEST(TailCut, ModeOffGivesFrontierUnavailableAndNoEvents)
{
    auto cut = chl::cutTail(after(30, 2),
                            100,
                            EventOrderPoint::atTime(0),
                            true,
                            noArchiveRead(),
                            {ev(40, 1)},
                            {ev(35, 1)});
    EXPECT_EQ(cut.status, chl::CL_ERR_FRONTIER_UNAVAILABLE);
    EXPECT_EQ(cut.status, -31);
    EXPECT_TRUE(cut.events.empty());
    EXPECT_EQ(cut.next, after(30, 2));
    EXPECT_EQ(cut.frontier, 0u);
}

TEST(TailCut, HotAndArchivedCopiesOfAnEventAreDeliveredOnce)
{
    // The keeper still serves events from a keeper partial chunk that reached the archive.
    auto cut = chl::cutTail(TailPosition::FromStart(),
                            100,
                            EventOrderPoint::atTime(100),
                            false,
                            archiveStoppedAt(100),
                            {ev(20, 1), ev(30, 1), ev(30, 1)},
                            {ev(10, 1), ev(20, 1), ev(20, 1)});
    EXPECT_EQ(keys(cut.events), keys({ev(10, 1), ev(20, 1), ev(30, 1)}));
}

TEST(TailCut, MaxEventsIsClampedToOneThrough262144)
{
    EXPECT_EQ(chl::tailMaxEvents(0), 1u);
    EXPECT_EQ(chl::tailMaxEvents(1), 1u);
    EXPECT_EQ(chl::tailMaxEvents(4096), 4096u);
    EXPECT_EQ(chl::tailMaxEvents(262144), 262144u);
    EXPECT_EQ(chl::tailMaxEvents(262145), 262144u);
    EXPECT_EQ(chl::tailMaxEvents(UINT32_MAX), 262144u);
}

//------------------------------------------------------------------------------
// Where the archive read goes

TEST(TailArchiveRead, BoundaryAtOrBelowAfterNeedsNoArchiveRead)
{
    auto plan = chl::planTailArchiveRead(TailPosition::FromTime(50), EventOrderPoint::atTime(100), 50, false);
    EXPECT_FALSE(plan.needed);
    plan = chl::planTailArchiveRead(after(50, 1), EventOrderPoint::atTime(100), 30, false);
    EXPECT_FALSE(plan.needed);
}

TEST(TailArchiveRead, BoundaryAboveAfterReadsFromAftersTimeToTheBoundary)
{
    auto plan = chl::planTailArchiveRead(after(50, 1), EventOrderPoint::atTime(100), 80, false);
    EXPECT_TRUE(plan.needed);
    EXPECT_EQ(plan.start, 50u);
    EXPECT_EQ(plan.end, 80u);
}

TEST(TailArchiveRead, FromStartReadsFromOne)
{
    // the archive reading request refuses a start of 0; no event has time 0
    auto plan = chl::planTailArchiveRead(TailPosition::FromStart(), EventOrderPoint::atTime(100), 80, false);
    EXPECT_TRUE(plan.needed);
    EXPECT_EQ(plan.start, 1u);
    EXPECT_EQ(plan.end, 80u);
}

TEST(TailArchiveRead, ReadStopsAtTheStoryBoundWhenThatIsBelowTheBoundary)
{
    auto plan = chl::planTailArchiveRead(TailPosition::FromTime(10), EventOrderPoint::atTime(60), 80, false);
    EXPECT_TRUE(plan.needed);
    EXPECT_EQ(plan.end, 60u);
    // an inclusive bound reads to the end of its tick
    plan = chl::planTailArchiveRead(TailPosition::FromTime(10), EventOrderPoint::atEvent(60, 3, 1), 80, false);
    EXPECT_EQ(plan.end, 61u);
}

TEST(TailArchiveRead, KeeperWithoutAWatermarkReadsToTheStoryBound)
{
    // every keeper answered and one reports known_W 0, so the read goes to
    // the story bound's end, not B
    auto plan = chl::planTailArchiveRead(TailPosition::FromTime(10), EventOrderPoint::atTime(90), 20, true);
    EXPECT_TRUE(plan.needed);
    EXPECT_EQ(plan.start, 10u);
    EXPECT_EQ(plan.end, 90u);
    plan = chl::planTailArchiveRead(TailPosition::FromTime(10), EventOrderPoint::atEvent(90, 1, 0), 0, true);
    EXPECT_TRUE(plan.needed);
    EXPECT_EQ(plan.end, 91u);
}

TEST(TailArchiveRead, StoryBoundAtOrBeforeAfterNeedsNoArchiveRead)
{
    // nothing can be delivered, so the archive is not read
    EXPECT_FALSE(chl::planTailArchiveRead(TailPosition::FromTime(50), EventOrderPoint::atTime(50), 90, false).needed);
    EXPECT_FALSE(chl::planTailArchiveRead(after(50, 2), EventOrderPoint::atEvent(50, 2, 0), 90, true).needed);
    EXPECT_FALSE(chl::planTailArchiveRead(TailPosition::FromStart(), EventOrderPoint::atTime(0), 90, true).needed);
}

//------------------------------------------------------------------------------
// Brute-force property: a whole tail over a changing model

namespace
{
constexpr chl::StoryId kStory = 5;

// One event of the story: which keeper admits it and when.
struct ModelEvent
{
    Event event;
    std::size_t keeper = 0;
    int arrival = 0; // the step the keeper admits it
};

// One keeper partial chunk: a keeper's events of one bucket [start, end).
struct ModelChunk
{
    std::size_t keeper = 0;
    uint64_t start = 0;
    uint64_t end = 0;
    std::vector<std::size_t> events; // indexes into Model::events
    int sealed = 0;                  // the step it is sealed
    int confirmed = 0;               // the step the grapher writes it and confirms it
};

// One archive file the grapher published.
struct ModelFile
{
    uint64_t start = 0;
    uint64_t end = 0;
    std::vector<Event> events;
};

struct Model
{
    std::size_t keeper_count = 0;
    uint64_t chunk = 0;
    uint64_t last_time = 0;
    int steps = 0;
    std::vector<ModelEvent> events;
    std::vector<ModelChunk> chunks;
    // per keeper, per step: final_below (a chunk boundary), the true
    // known_W, whether it reports known_W 0 (restarted), whether it answers,
    // its max_events
    std::vector<std::vector<uint64_t>> final_below;
    std::vector<std::vector<uint64_t>> known_w;
    std::vector<std::vector<bool>> restarted;
    std::vector<std::vector<bool>> answers;
    std::vector<std::vector<uint32_t>> keeper_max;
    std::vector<bool> archive_fails; // per step
    int late_chunks = 0;             // chunks confirmed after the grapher's W passed their end
    int restarts = 0;
};

Model makeModel(std::mt19937_64& random)
{
    auto pick = [&random](uint64_t low, uint64_t high)
    { return std::uniform_int_distribution<uint64_t>(low, high)(random); };
    auto chance = [&random](double p) { return std::bernoulli_distribution(p)(random); };

    Model model;
    model.keeper_count = pick(1, 3);
    model.chunk = pick(2, 6);
    std::size_t const buckets = pick(3, 8);
    model.last_time = model.chunk * buckets; // times 1..last_time
    model.steps = static_cast<int>(pick(6, 14));
    int const last = model.steps - 1;

    // final_below per keeper: nondecreasing chunk boundaries, past every event
    // at the last step
    model.final_below.assign(model.keeper_count, std::vector<uint64_t>(model.steps, 1));
    for(std::size_t k = 0; k < model.keeper_count; ++k)
    {
        uint64_t sealed_buckets = 0;
        for(int s = 0; s < model.steps; ++s)
        {
            if(s == last)
                sealed_buckets = buckets;
            else if(chance(0.5))
                sealed_buckets = std::min<uint64_t>(buckets, sealed_buckets + pick(0, 2));
            model.final_below[k][s] = 1 + sealed_buckets * model.chunk;
        }
    }
    auto first_step_past = [&model](std::size_t k, uint64_t time)
    {
        for(int s = 0; s < model.steps; ++s)
            if(model.final_below[k][s] > time)
                return s;
        return model.steps - 1;
    };

    // events: few clients and few distinct times, so many share a time
    std::size_t const count = pick(5, 60);
    std::map<chl::ClientId, chl::chrono_index> next_index;
    std::set<EventSequence> used;
    for(std::size_t i = 0; i < count; ++i)
    {
        uint64_t const time = pick(1, model.last_time);
        chl::ClientId const client = pick(1, 3);
        chl::chrono_index const index = next_index[client]++;
        ModelEvent model_event;
        model_event.event = Event(time, client, index, "r");
        model_event.keeper = pick(0, model.keeper_count - 1);
        // admitted at the latest when final_below passes it
        model_event.arrival = static_cast<int>(pick(0, first_step_past(model_event.keeper, time)));
        if(used.insert(model_event.event.sequence()).second)
            model.events.push_back(model_event);
    }

    // chunks: sealed when final_below passes their start, confirmed some
    // steps later (the last step confirms everything)
    std::map<std::pair<std::size_t, uint64_t>, std::size_t> chunk_of;
    for(std::size_t i = 0; i < model.events.size(); ++i)
    {
        auto const& model_event = model.events[i];
        uint64_t const start = 1 + ((model_event.event.time() - 1) / model.chunk) * model.chunk;
        auto key = std::make_pair(model_event.keeper, start);
        auto found = chunk_of.find(key);
        if(found == chunk_of.end())
        {
            ModelChunk chunk;
            chunk.keeper = model_event.keeper;
            chunk.start = start;
            chunk.end = start + model.chunk;
            chunk.sealed = first_step_past(model_event.keeper, start);
            chunk.confirmed = std::min(last, chunk.sealed + static_cast<int>(pick(0, 4)));
            found = chunk_of.emplace(key, model.chunks.size()).first;
            model.chunks.push_back(chunk);
        }
        model.chunks[found->second].events.push_back(i);
    }

    // The grapher's W can pass late keeper partial chunks before confirming them.
    // It never decreases, and each keeper's known_W trails it.
    std::vector<uint64_t> grapher_w(model.steps, 0);
    for(int s = 1; s < model.steps; ++s)
    {
        grapher_w[s] = grapher_w[s - 1];
        if(chance(0.5))
            grapher_w[s] = std::min<uint64_t>(1 + buckets * model.chunk, grapher_w[s] + pick(0, 2) * model.chunk);
    }
    for(auto const& chunk: model.chunks)
    {
        for(int s = 0; s < chunk.confirmed; ++s)
        {
            if(s >= chunk.sealed && grapher_w[s] >= chunk.end)
            {
                ++model.late_chunks;
                break;
            }
        }
    }
    model.known_w.assign(model.keeper_count, std::vector<uint64_t>(model.steps, 0));
    model.restarted.assign(model.keeper_count, std::vector<bool>(model.steps, false));
    model.answers.assign(model.keeper_count, std::vector<bool>(model.steps, true));
    model.keeper_max.assign(model.keeper_count, std::vector<uint32_t>(model.steps, chl::kTailMaxEvents));
    for(std::size_t k = 0; k < model.keeper_count; ++k)
    {
        for(int s = 0; s < model.steps; ++s)
        {
            uint64_t const previous = (s == 0) ? 0 : model.known_w[k][s - 1];
            model.known_w[k][s] = chance(0.7) ? grapher_w[s] : previous;
            model.known_w[k][s] = std::max(previous, std::min(model.known_w[k][s], grapher_w[s]));
            if(s < last)
            {
                model.restarted[k][s] = chance(0.1);
                model.restarts += model.restarted[k][s] ? 1 : 0;
                model.answers[k][s] = !chance(0.1);
            }
        }
    }
    model.archive_fails.assign(model.steps, false);
    for(int s = 0; s < last; ++s) model.archive_fails[s] = chance(0.1);
    return model;
}

// A keeper's reply to story_range_fetch at step s, from a position: its
// sealed, unfreed events in [start, UINT64_MAX) strictly after the position,
// leaving out those of confirmed chunks below its known_W, in EventSequence
// order, cut at max_events, with final_below as a claim.
chl::HotRangeResponse keeperReply(Model const& model,
                                  std::size_t k,
                                  int s,
                                  uint64_t start,
                                  TailPosition const& start_after,
                                  uint32_t max_events)
{
    chl::HotRangeResponse response;
    if(!model.answers[k][s])
    {
        response.answered = false;
        return response;
    }
    uint64_t const known_w = model.known_w[k][s];
    response.known_W = model.restarted[k][s] ? 0 : known_w;
    response.final_below = model.final_below[k][s];
    response.frontier_state = chl::FrontierState::CLAIM;
    std::map<EventSequence, std::pair<Event, bool>> served; // event, confirmed
    for(auto const& chunk: model.chunks)
    {
        if(chunk.keeper != k)
            continue;
        bool const confirmed = (chunk.confirmed <= s);
        // freed: confirmed and covered by the keeper's true known_W
        if(confirmed && chunk.end <= known_w)
            continue;
        for(auto i: chunk.events)
        {
            auto const& model_event = model.events[i];
            if(model_event.arrival > s)
                continue;
            response.hot_floor = std::min(response.hot_floor, model_event.event.time());
            if(chunk.sealed > s)
                continue; // fetchRange serves sealed chunks only
            if(model_event.event.time() < start || !chl::isAfter(model_event.event, start_after))
                continue;
            if(confirmed && model_event.event.time() < known_w)
                continue; // archive-visible below known_W
            served.emplace(model_event.event.sequence(), std::make_pair(model_event.event, confirmed));
        }
    }
    uint32_t const cap = std::min(max_events, model.keeper_max[k][s]);
    uint32_t count = 0;
    for(auto const& entry: served)
    {
        if(count >= cap)
        {
            response.truncated = true;
            break;
        }
        Event const& event = entry.second.first;
        chl::LogEvent log_event(kStory, event.time(), event.client_id(), event.index(), event.log_record());
        (entry.second.second ? response.events : response.unconfirmed_events).push_back(log_event);
        ++count;
    }
    return response;
}

// The archive files at step s: one per confirmed chunk, or one for every
// chunk of a bucket confirmed at the same step.
std::vector<ModelFile> archiveFiles(Model const& model, int s)
{
    std::map<std::pair<int, uint64_t>, ModelFile> files;
    for(auto const& chunk: model.chunks)
    {
        if(chunk.confirmed > s)
            continue;
        auto& file = files[std::make_pair(chunk.confirmed, chunk.start)];
        file.start = chunk.start;
        file.end = chunk.end;
        for(auto i: chunk.events) file.events.push_back(model.events[i].event);
    }
    std::vector<ModelFile> out;
    for(auto& entry: files) out.push_back(std::move(entry.second));
    return out;
}

// HDF5ArchiveReadingAgent::readArchivedStoryBounded on the model's files:
// files overlapping [start, end) by start time, all files of one start read
// together and whole up to end, stopping once the events counted reach
// max_events, but not before every file starting at or below start is read.
chl::TailArchivePart readArchiveBounded(std::vector<ModelFile> const& files,
                                        uint64_t start,
                                        uint64_t end,
                                        uint32_t max_events,
                                        TailPosition const& position,
                                        bool fails,
                                        std::vector<Event>& archived)
{
    chl::TailArchivePart part;
    part.read = true;
    if(fails)
    {
        part.status = chl::CL_ERR_UNKNOWN;
        part.stop_point = start;
        return part;
    }
    std::map<uint64_t, std::vector<ModelFile const*>> by_start;
    for(auto const& file: files)
        if(file.end > start && file.start < end)
            by_start[file.start].push_back(&file);
    std::size_t counted = 0;
    part.stop_point = end;
    for(auto const& group: by_start)
    {
        if(group.first > start && counted >= max_events)
        {
            part.stop_point = group.first;
            break;
        }
        for(auto const* file: group.second)
        {
            for(auto const& event: file->events)
            {
                if(event.time() >= end)
                    continue;
                archived.push_back(event);
                if(event.time() >= start && chl::isAfter(event, position))
                    ++counted;
            }
        }
    }
    return part;
}

// One tail call at step s, as PlaybackService and QueryResponseAgent run it.
chl::TailCut tailCall(Model const& model, int s, TailPosition const& position, uint32_t max_events)
{
    uint64_t const start = chl::replayStartTime(position.time);
    std::vector<chl::HotRangeResponse> hot;
    hot.reserve(model.keeper_count);
    for(std::size_t k = 0; k < model.keeper_count; ++k)
        hot.push_back(keeperReply(model, k, s, start, position, max_events));
    std::vector<chl::KeeperReply> roster;
    bool all_answered = true, any_mode_off = false;
    for(std::size_t k = 0; k < model.keeper_count; ++k)
    {
        roster.push_back(chl::KeeperReply{"keeper" + std::to_string(k), &hot[k]});
        all_answered = all_answered && hot[k].answered;
        any_mode_off = any_mode_off || hot[k].frontier_state == chl::FrontierState::MODE_OFF;
    }
    auto coverage = chl::storyCoverage(roster, start, UINT64_MAX);
    auto split = chl::splitHotRange(hot, start, UINT64_MAX);
    auto plan = chl::planTailArchiveRead(position,
                                         coverage.bound,
                                         split.boundary,
                                         all_answered && split.answeredWithoutWatermark);
    std::vector<Event> hot_events;
    for(auto const& log_event: split.hotEvents)
        hot_events.push_back(Event(log_event.time(), log_event.clientId, log_event.index(), log_event.logRecord));
    std::vector<Event> archived;
    chl::TailArchivePart archive;
    if(plan.needed)
        archive = readArchiveBounded(archiveFiles(model, s),
                                     plan.start,
                                     plan.end,
                                     max_events,
                                     position,
                                     model.archive_fails[s],
                                     archived);
    return chl::cutTail(position,
                        max_events,
                        coverage.bound,
                        any_mode_off,
                        archive,
                        std::move(hot_events),
                        std::move(archived));
}

std::string show(EventSequence const& key) { return chl::to_string(EventOrderPoint::atEvent(key)); }

std::string show(TailPosition const& position) { return chl::to_string(chl::eventOrderPoint(position)); }

// Runs a tail over the model from FromStart: one to three calls per step with
// a random max_events, then calls at the last step until next stops moving.
// Checks every reply and returns how many calls it made.
void runTail(Model const& model, std::mt19937_64& random, uint64_t seed)
{
    auto pick = [&random](uint64_t low, uint64_t high)
    { return std::uniform_int_distribution<uint64_t>(low, high)(random); };
    TailPosition position = TailPosition::FromStart();
    std::vector<EventSequence> delivered;
    std::set<EventSequence> universe;
    for(auto const& model_event: model.events) universe.insert(model_event.event.sequence());

    auto call = [&](int s, uint32_t max_events)
    {
        auto cut = tailCall(model, s, position, max_events);
        SCOPED_TRACE("seed " + std::to_string(seed) + " step " + std::to_string(s) + " after " + show(position) +
                     " max " + std::to_string(max_events) + " next " + show(cut.next));
        EXPECT_EQ(cut.status, chl::CL_SUCCESS);
        EXPECT_LE(cut.events.size(), max_events);
        // next never goes back
        EXPECT_GE(chl::eventOrderPoint(cut.next), chl::eventOrderPoint(position));
        for(auto const& event: cut.events)
        {
            EXPECT_TRUE(chl::isAfter(event, position)) << show(event.sequence()) << " not after the position";
            EXPECT_FALSE(chl::isAfter(event, cut.next)) << show(event.sequence()) << " after next";
            EXPECT_TRUE(delivered.empty() || delivered.back() < event.sequence())
                    << show(event.sequence()) << " out of order or repeated";
            delivered.push_back(event.sequence());
        }
        // every event there is between the position and next is in this reply
        std::set<EventSequence> reply;
        for(auto const& event: cut.events) reply.insert(event.sequence());
        for(auto const& model_event: model.events)
        {
            Event const& event = model_event.event;
            if(chl::isAfter(event, position) && !chl::isAfter(event, cut.next))
            {
                EXPECT_EQ(reply.count(event.sequence()), 1u) << "missed " << show(event.sequence());
            }
        }
        position = cut.next;
    };

    int const last = model.steps - 1;
    for(int s = 0; s < last; ++s)
    {
        int const calls = static_cast<int>(pick(1, 3));
        for(int c = 0; c < calls; ++c) call(s, static_cast<uint32_t>(pick(1, 8)));
        if(::testing::Test::HasFailure())
            return;
    }
    // at the last step every keeper's final_below is past every event: the
    // tail delivers the rest, and then next stays at the story bound
    for(std::size_t guard = 0; guard < model.events.size() + 3; ++guard)
    {
        TailPosition const before = position;
        call(last, static_cast<uint32_t>(pick(1, 8)));
        if(::testing::Test::HasFailure())
            return;
        if(position == before && position.has_id == before.has_id)
            break;
    }
    std::vector<EventSequence> all(universe.begin(), universe.end());
    EXPECT_EQ(delivered, all) << "seed " << seed << ": delivered " << delivered.size() << " of " << all.size();
}
} // namespace

TEST(TailCutProperty, RepeatedCallsFromNextDeliverEveryEventOnceInOrder)
{
    int late_chunks = 0, restarts = 0, models = 0;
    for(uint64_t seed = 1; seed <= 400; ++seed)
    {
        std::mt19937_64 random(0x7a11c07 + seed);
        Model model = makeModel(random);
        runTail(model, random, seed);
        late_chunks += model.late_chunks;
        restarts += model.restarts;
        ++models;
        if(::testing::Test::HasFailure())
            break;
    }
    // the generator must produce the cases it exists for
    EXPECT_GT(late_chunks, 0);
    EXPECT_GT(restarts, 0);
    std::cout << models << " models, " << late_chunks << " late chunks, " << restarts << " keeper restarts\n";
}
