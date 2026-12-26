#ifndef CHRONOLOG_TAIL_CUT_H
#define CHRONOLOG_TAIL_CUT_H

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <utility>
#include <vector>

#include <chronolog_errcode.h>
#include <ChronologEvent.h>
#include <EventOrder.h>
#include <PlaybackQueryResponse.h>
#include <TailPosition.h>

namespace chronolog
{

// One tail call (story_tail_request) returns the events of a story after a
// resume position `after` and below the story frontier, each once, in event
// order, and the position to resume from. PlaybackService fetches the
// keepers from `after` and computes the story bound (ReplayCoverage.h) and B
// (HotRangeSplit.h); planTailArchiveRead says what the archive must supply;
// cutTail, run once the archive part is in, makes the reply. Neither does any
// I/O, so both are tested on their own.

// The most events one tail reply holds, and so the most each keeper serves
// it: the replay's per-keeper cap.
constexpr uint32_t kTailMaxEvents = 262144;

// The max_events a tail call uses: at least 1, at most kTailMaxEvents.
inline uint32_t tailMaxEvents(uint32_t requested) { return std::min(std::max<uint32_t>(requested, 1), kTailMaxEvents); }

// The end, as a time, of everything at or below a bound: a time t with no
// identity covers [.., t); an identity at time t reaches into t, so the end
// of its tick, t + 1.
inline uint64_t boundEndTime(EventOrderPoint const& bound)
{
    return (bound.has_id && bound.time < UINT64_MAX) ? bound.time + 1 : bound.time;
}

// The archive read covers [start, end). It can stop between file groups
// when it reaches max_events matches or a filtered read reaches the scan limit.
struct TailArchiveRead
{
    bool needed = false;
    uint64_t start = 0;
    uint64_t end = 0;
};

// Where a tail call's archive read goes. The keepers hold every event at or
// above B, and every unconfirmed one (HotRangeSplit.h), so the archive reads
// from after's time (1 at least: no event has time 0, and the reading request
// refuses 0) up to B. When every keeper answered and one reports known_W 0,
// that keeper may have freed archived events above B before a restart, so the
// read goes to the story bound instead; answered_without_watermark says so,
// and the caller sets it only when every keeper answered. Nothing at or above
// the story bound can be delivered, so the read also stops at the story
// bound's end, and there is none when the story bound is at or before after.
inline TailArchiveRead planTailArchiveRead(TailPosition const& after,
                                           EventOrderPoint const& story_bound,
                                           uint64_t boundary,
                                           bool answered_without_watermark)
{
    TailArchiveRead read;
    if(story_bound <= eventOrderPoint(after))
    {
        return read;
    }
    uint64_t const bound_end = boundEndTime(story_bound);
    read.start = std::max<uint64_t>(after.time, 1);
    read.end = answered_without_watermark ? bound_end : std::min(boundary, bound_end);
    read.needed = (read.start < read.end);
    return read;
}

// What the archive read of planTailArchiveRead gave: read false when there
// was none; otherwise its status and stop point X, the start of the first
// recorded range it did not read (its end when it read them all).
struct TailArchivePart
{
    bool read = false;
    int status = CL_SUCCESS;
    uint64_t stop_point = 0;
};

// One tail reply.
struct TailCut
{
    // CL_SUCCESS, or CL_ERR_FRONTIER_UNAVAILABLE when a keeper runs
    // ingest_window_mode off
    int status = CL_SUCCESS;
    // the events after `after` and at or below the delivery bound, in event
    // order, at most max_events
    std::vector<Event> events;
    // where the next call resumes; never before `after`
    TailPosition next;
    // the story bound's time, 0 with CL_ERR_FRONTIER_UNAVAILABLE
    uint64_t frontier = 0;
    // the archive read failed: the archive holds the tail at `after`
    bool archive_holding_back = false;
};

// The cut and next of one tail call, made once the keepers' and the
// archive's events are in.
//
// The delivery bound U is the lower, in event order, of the story bound and
// the archive bound. The archive bound is X as a time with no identity when
// the archive was read and the read succeeded, after's time when it failed
// (the archive then holds the tail where it is), and no bound when it was not
// read. U is a time with no identity, which delivers every event below that
// time, or an identity (a truncated keeper's last served event), which
// delivers every event up to and including it.
//
// hot holds the keepers' events (at or above B, and every unconfirmed one) and
// archived what the archive read returned; a file is read whole, so archived
// can hold events at or before after and past X. The events of both after
// `after` and at or below U are sorted in event order, each once, and cut at
// max_events.
//
// next is the last delivered event's identity when the cut left out an event;
// otherwise U, with its identity when it has one. When U is at or before
// `after`, nothing is delivered and next is `after`. frontier is the story
// bound's time (an identity at time t counts as t).
//
// frontier_unavailable (a keeper reports mode off) gives
// CL_ERR_FRONTIER_UNAVAILABLE, no events, next = after and frontier 0.
inline TailCut cutTail(TailPosition const& after,
                       uint32_t max_events,
                       EventOrderPoint const& story_bound,
                       bool frontier_unavailable,
                       TailArchivePart const& archive,
                       std::vector<Event> hot,
                       std::vector<Event> archived)
{
    TailCut cut;
    cut.next = after;
    if(frontier_unavailable)
    {
        cut.status = CL_ERR_FRONTIER_UNAVAILABLE;
        return cut;
    }
    cut.frontier = story_bound.time;

    EventOrderPoint const from = eventOrderPoint(after);
    EventOrderPoint delivery_bound = story_bound;
    if(archive.read)
    {
        cut.archive_holding_back = (archive.status != CL_SUCCESS);
        EventOrderPoint const archive_bound =
                EventOrderPoint::atTime(cut.archive_holding_back ? after.time : archive.stop_point);
        if(archive_bound < delivery_bound)
        {
            delivery_bound = archive_bound;
        }
    }
    if(delivery_bound <= from)
    {
        return cut;
    }

    std::vector<Event> merged;
    merged.reserve(hot.size() + archived.size());
    for(auto* events: {&hot, &archived})
    {
        for(auto& event: *events)
        {
            EventSequence const key = event.sequence();
            if(key > from && key <= delivery_bound)
            {
                merged.push_back(std::move(event));
            }
        }
    }
    // Event orders and compares by (time, client id, index)
    std::sort(merged.begin(), merged.end());
    merged.erase(std::unique(merged.begin(), merged.end()), merged.end());

    if(merged.size() > max_events)
    {
        merged.resize(max_events);
        cut.next = merged.empty() ? after : TailPosition::After(merged.back());
    }
    else
    {
        cut.next = TailPosition{delivery_bound.time,
                                delivery_bound.has_id,
                                delivery_bound.client_id,
                                delivery_bound.index};
    }
    cut.events = std::move(merged);
    return cut;
}

inline void applyTailCut(PlaybackQueryResponse& response, TailCut&& cut)
{
    response.status = cut.status;
    response.events = std::move(cut.events);
    response.next = cut.next;
    response.frontier = cut.frontier;
    if(cut.archive_holding_back)
        response.holding_back.push_back(HoldingBack{std::string(), HoldingBackReason::ARCHIVE_UNREADABLE});
}

} // namespace chronolog

#endif // CHRONOLOG_TAIL_CUT_H
