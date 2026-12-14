#ifndef CHRONOLOG_REPLAY_COVERAGE_H
#define CHRONOLOG_REPLAY_COVERAGE_H

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <string>
#include <vector>

#include <EventOrder.h>
#include <HoldingBack.h>
#include <HotRangeResponse.h>

namespace chronolog
{

// How far a replay of [start, end) holds every event of the story, from the
// hot fetch replies of the story's roster, and which keepers hold that point
// where it is. It reads the replies' last events, so it runs before
// splitHotRange moves the events out of them.
//
// A keeper's bound is the point in event order up to which its reply holds
// every event of [start, end) the keeper holds or will hold, or leaves it to
// the archive read (HotRangeResponse.h states the keeper's claim):
// - not fetched, not answered (answered false), or answered with
//   frontier_state NONE or a state this player does not know: 0, no answer;
// - MODE_OFF or RESTART_GATE: 0, with that reason;
// - CLAIM: final_below as a time with no identity, reason claim (0 is a
//   claim too). A truncated reply holds a prefix, in event order, of what the
//   keeper could send, so its bound is its last served event, inclusive, or
//   start with no identity when it served none, if that is lower; the reason
//   is then truncated.
// fetchRange leaves out only archive-visible events below the keeper's
// known_W, and the archive read covers [start, B) with B at or above every
// known_W (HotRangeSplit.h), so the archive returns those. A replay sends no
// start identity. A fetch that names one also leaves out events at or before
// it, and the bound stays valid for the events after that identity: a
// truncated reply's last served key is after it, and a truncated reply with
// no events gives start. storyCoverage therefore stays as it is. A keeper
// that reports known_W 0 may have restarted after freeing archived events
// above B; planReplay then reads the whole range from the archive.
//
// The story bound is the lowest keeper bound: every event of [start, end) at
// or below it that a keeper holds or will hold, or that the archive has, is
// in the reply, provided the archive read succeeds and no keeper restarted
// together with its grapher (a documented limit, see planReplay). complete_through is the
// story bound's time clamped to end (an identity at time t counts as t, so no
// part of a tick is claimed), 0 when the bound is 0. Every keeper whose bound
// is 0 or equals the story bound is holding it back, listed with its reason
// in roster order. An empty roster gives bound 0 and one entry with no keeper
// and reason no roster.

// One keeper of the story's roster and the reply its hot fetch gave.
struct KeeperReply
{
    // recording service identity, as in HoldingBack
    std::string keeper;
    // nullptr when the player never fetched the keeper
    HotRangeResponse const* response = nullptr;
};

// One keeper's bound and the reason it has that bound.
struct KeeperBound
{
    EventOrderPoint bound;
    HoldingBackReason reason = HoldingBackReason::NONE;
};

struct StoryCoverage
{
    EventOrderPoint bound;
    uint64_t complete_through = 0;
    std::vector<HoldingBack> holding_back;
};

inline KeeperBound keeperBound(HotRangeResponse const* response, uint64_t start_time)
{
    if(response == nullptr || !response->answered)
    {
        return KeeperBound{EventOrderPoint::atTime(0), HoldingBackReason::NO_ANSWER};
    }
    switch(response->frontier_state)
    {
        case FrontierState::CLAIM:
            break;
        case FrontierState::MODE_OFF:
            return KeeperBound{EventOrderPoint::atTime(0), HoldingBackReason::MODE_OFF};
        case FrontierState::RESTART_GATE:
            return KeeperBound{EventOrderPoint::atTime(0), HoldingBackReason::RESTART_GATE};
        default: // NONE, or a value outside the enum
            return KeeperBound{EventOrderPoint::atTime(0), HoldingBackReason::NO_ANSWER};
    }
    EventOrderPoint const claim = EventOrderPoint::atTime(response->final_below);
    if(!response->truncated)
    {
        return KeeperBound{claim, HoldingBackReason::CLAIM};
    }
    // the last served key: the larger of the last keys of the two lists
    EventOrderPoint truncation = EventOrderPoint::atTime(start_time);
    bool served = false;
    for(auto const* events: {&response->events, &response->unconfirmed_events})
    {
        if(events->empty())
        {
            continue;
        }
        LogEvent const& last = events->back();
        EventOrderPoint const last_key = EventOrderPoint::atEvent(last.time(), last.clientId, last.index());
        if(!served || last_key > truncation)
        {
            truncation = last_key;
        }
        served = true;
    }
    if(truncation < claim)
    {
        return KeeperBound{truncation, HoldingBackReason::TRUNCATED};
    }
    return KeeperBound{claim, HoldingBackReason::CLAIM};
}

inline StoryCoverage storyCoverage(std::vector<KeeperReply> const& roster, uint64_t start_time, uint64_t end_time)
{
    StoryCoverage coverage;
    if(roster.empty())
    {
        coverage.holding_back.push_back(HoldingBack{std::string(), HoldingBackReason::NO_ROSTER});
        return coverage;
    }
    std::vector<KeeperBound> bounds;
    bounds.reserve(roster.size());
    for(auto const& keeper: roster) { bounds.push_back(keeperBound(keeper.response, start_time)); }
    coverage.bound = bounds.front().bound;
    for(auto const& keeper_bound: bounds)
    {
        if(keeper_bound.bound < coverage.bound)
        {
            coverage.bound = keeper_bound.bound;
        }
    }
    for(std::size_t k = 0; k < roster.size(); ++k)
    {
        if(bounds[k].bound.time == 0 || bounds[k].bound == coverage.bound)
        {
            coverage.holding_back.push_back(HoldingBack{roster[k].keeper, bounds[k].reason});
        }
    }
    coverage.complete_through = std::min(coverage.bound.time, end_time);
    return coverage;
}

} // namespace chronolog

#endif // CHRONOLOG_REPLAY_COVERAGE_H
