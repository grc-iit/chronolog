#ifndef CHRONOLOG_HOT_RANGE_SPLIT_H
#define CHRONOLOG_HOT_RANGE_SPLIT_H

#include <cstdint>
#include <map>
#include <vector>

#include <chronolog_types.h>
#include <HotRangeResponse.h>

namespace chronolog
{

// Where a replay of [start, end) splits between the archive and the story's
// keepers, given every reachable keeper's hot-fetch response. The archive
// serves [start, B) and the keepers [B, end).
//
// B is the highest watermark any keeper reports, clamped to end. Each
// keeper's known_W is a watermark the grapher sent, so everything below B is
// on disk. A keeper frees a chunk only when its own known_W covers the chunk,
// and no known_W is above B, so every event at or above B is still held by
// its keeper. That holds while the keeper and its grapher keep running;
// planReplay covers a keeper restart and states the limit. A lower B would
// not do: frees are per keeper, so a keeper can still hold an old chunk while
// another has freed newer ones, and a split at the old chunk leaves the newer
// freed events to nobody.
//
// When no keeper reports a watermark, B is the lowest hot floor instead. A
// keeper that has heard no watermark for the story reports known_W = 0, and
// one that retains no chunk of it reports hot_floor = UINT64_MAX; a keeper
// that has freed its last chunk retains none but still reports its known_W. A
// fetch that failed reports known_W = 0 and hot_floor = UINT64_MAX and moves
// neither the highest watermark nor the lowest floor. A keeper also reports
// known_W = 0 after a restart, and it may have freed archived chunks above B
// before that. planReplay covers both: for a failed fetch it reads the whole
// range from the archive and marks the replay incomplete, since that keeper
// may have held events nobody else can supply; for an answered keeper with
// known_W 0 it reads the whole range from the archive as well, unless the
// range is empty.
//
// Keeper events below B are in the archive, which returns them too, so they
// are dropped, except those in chunks the grapher has not confirmed written:
// the archive may not have those, whatever W is.
struct HotRangeSplit
{
    uint64_t boundary = 0;
    // keeper events at or above the boundary plus unconfirmed ones,
    // deduplicated across keepers, in EventSequence order
    std::vector<LogEvent> hotEvents;
    // the hot side reaches back to start (B <= start); planReplay still reads
    // the archive when a keeper did not answer, or, for a nonempty range, when
    // one reports known_W 0
    bool complete = false;
    // a keeper that answered reports known_W 0: it may have restarted, and
    // freed archived events above the boundary before that; for a nonempty
    // range planReplay then reads the whole range from the archive
    bool answeredWithoutWatermark = false;
};

// The start of a replay as the player plans it. ReplayStory takes a half-open
// [start, end) with no lower bound, but the archive reading request and
// StoryChunk treat a start of 0 as no range, so a replay that started at 0 got
// no archive read and no reply (#741). No event has timestamp 0, so the player
// starts such a replay at 1.
inline uint64_t replayStartTime(uint64_t start_time) { return (start_time == 0) ? 1 : start_time; }

// What the player does with the rest of the replay: how far the archive read
// goes, and whether the reply it sends can claim to hold every event in range.
struct ReplayPlan
{
    bool archiveNeeded = false;
    uint64_t archiveEnd = 0;
    bool complete = true;
};

// A keeper that did not answer leaves its watermark unknown, and it may be
// above the B the others report, so the events it has already freed can lie
// anywhere in the range, above B as well as below it. The archive read then
// covers the whole range instead of stopping at B, and the reply is short of
// whatever that keeper still held unwritten. A truncated answer costs the
// newest events the keeper holds. The archive cannot serve those it has not
// written, so truncation marks the reply incomplete. A whole-range read (here
// and below) also returns the archived events a keeper's cap left out, but
// the reply stays marked incomplete all the same.
//
// A keeper keeps its known watermark in memory only. After a restart it
// reports known_W 0 until the grapher's next report, and before the restart it
// may have freed archived events above the B the other keepers give. So when
// an answered keeper reports known_W 0, the archive read of a nonempty range
// covers the whole range as well; the keeper answered, so this does not make
// the reply incomplete. An empty range is not read: there is nothing in it,
// and the archive reading request refuses start >= end, which would cost the
// reply its completeness.
//
// When every answered keeper reports a watermark, the read stops at B. That
// holds while the grapher keeps running: a keeper frees a chunk only once its
// known_W covers it, known_W only rises, and the first report after a keeper
// restart carries the grapher's current watermark, so everything any keeper
// freed lies below B. The grapher keeps W in memory only too. When a keeper
// and its grapher restart together, the new grapher can send a W below what
// the keeper freed before the restart; the keeper takes it, B sits below those
// freed events, and the replay misses them while complete_through claims
// them. That is a documented limit.
inline ReplayPlan planReplay(HotRangeSplit const& split,
                             uint64_t start_time,
                             uint64_t end_time,
                             bool all_keepers_answered,
                             bool any_truncated)
{
    ReplayPlan plan;
    plan.complete = all_keepers_answered && !any_truncated;
    if(!all_keepers_answered)
    {
        plan.archiveNeeded = true;
        plan.archiveEnd = end_time;
        return plan;
    }
    if(split.answeredWithoutWatermark)
    {
        // an empty range has nothing to read, and the archive reading request
        // refuses start >= end
        plan.archiveNeeded = (start_time < end_time);
        plan.archiveEnd = end_time;
        return plan;
    }
    plan.archiveNeeded = !split.complete;
    plan.archiveEnd = split.boundary;
    return plan;
}

inline HotRangeSplit splitHotRange(std::vector<HotRangeResponse>& responses, uint64_t start_time, uint64_t end_time)
{
    HotRangeSplit split;
    uint64_t highest_watermark = 0;
    uint64_t lowest_floor = UINT64_MAX;
    for(auto const& response: responses)
    {
        if(response.known_W > highest_watermark)
        {
            highest_watermark = response.known_W;
        }
        if(response.hot_floor < lowest_floor)
        {
            lowest_floor = response.hot_floor;
        }
        if(response.answered && response.known_W == 0)
        {
            split.answeredWithoutWatermark = true;
        }
    }
    split.boundary = (highest_watermark > 0) ? highest_watermark : lowest_floor;
    if(split.boundary > end_time)
    {
        split.boundary = end_time;
    }

    std::map<EventSequence, LogEvent> merged; // cross-keeper dedup
    for(auto& response: responses)
    {
        for(auto& log_event: response.unconfirmed_events)
        {
            merged.emplace(EventSequence{log_event.time(), log_event.clientId, log_event.index()},
                           std::move(log_event));
        }
        for(auto& log_event: response.events)
        {
            if(log_event.time() >= split.boundary)
            {
                merged.emplace(EventSequence{log_event.time(), log_event.clientId, log_event.index()},
                               std::move(log_event));
            }
        }
    }
    for(auto& sequenced_event: merged) { split.hotEvents.push_back(std::move(sequenced_event.second)); }
    split.complete = (split.boundary <= start_time);
    return split;
}

} // namespace chronolog

#endif // CHRONOLOG_HOT_RANGE_SPLIT_H
