#ifndef CHRONOLOG_HOT_RANGE_RESPONSE_H
#define CHRONOLOG_HOT_RANGE_RESPONSE_H

#include <cstdint>
#include <vector>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include <chronolog_types.h>

namespace chronolog
{

// Why a story_range_fetch reply's final_below holds its value. One byte on the
// wire. Only CLAIM makes a claim, and a final_below above 0 always comes with
// it; every other state comes with final_below = 0. CLAIM can come with 0 too.
enum class FrontierState : uint8_t
{
    // No claim. The zero value, so a default-constructed reply never claims: a
    // keeper without a frontier source sends it, and the player fills it in
    // for a keeper that did not answer (answered is false). An invalid
    // predicate or an expired filtered scan also produces NONE. The last
    // match cannot bound an unfinished scan of open and retained events.
    NONE = 0,
    // The keeper answered and final_below is its sealed frontier; see
    // HotRangeResponse. The frontier can be 0, a claim that covers nothing:
    // a keeper whose clock reads at most ingest_late_bound_secs past the
    // epoch, as a test clock can, has an admission floor of 0.
    CLAIM = 1,
    // The keeper's ingest_window_mode is off.
    MODE_OFF = 2,
    // The keeper has not passed its restart gate: it started less than
    // ingest_late_bound_secs ago without a valid floor reservation, or, with
    // the WAL on, it has not saved its first reservation yet.
    RESTART_GATE = 3
};

// The state's name in logs and probe output: none, claim, mode_off,
// restart_gate ("unknown" for a value outside the enum).
inline char const* frontierStateName(FrontierState state)
{
    switch(state)
    {
        case FrontierState::NONE:
            return "none";
        case FrontierState::CLAIM:
            return "claim";
        case FrontierState::MODE_OFF:
            return "mode_off";
        case FrontierState::RESTART_GATE:
            return "restart_gate";
    }
    return "unknown";
}

// A keeper's sealed frontier for one story and the case that gave it, as
// story_range_fetch sends them in final_below and frontier_state.
struct SealedFrontier
{
    uint64_t value = 0;
    FrontierState state = FrontierState::NONE;
};

// Response of the keeper's story_range_fetch RPC (the player's on-demand hot
// source for replay). Shared header: the keeper serializes it, the player
// deserializes it.
//
// events and unconfirmed_events are the events the keeper retains in the
// range, split by whether the grapher has confirmed the chunk holding them
// written (acknowledged, and its receipt settled; see ChunkReceipt.h). When
// the fetch names a start identity, only events strictly after it are included.
// known_W and hot_floor decide where the player splits the replay between
// the archive and the keepers; see HotRangeSplit.h.
//
// final_below is the keeper's sealed frontier for the story, sampled before
// the keeper took the snapshot the reply holds. With frontier_state CLAIM
// and no start identity: for every matching event in [start, end) with a
// timestamp strictly below final_below that this keeper holds or will hold,
// the reply has it, or it is already visible in the archive (fetchRange
// leaves out archive-visible events below known_W, and the keeper frees a
// keeper partial chunk only after that). The claim does not hold for a story
// the grapher destroyed. dropStory frees its keeper partial chunks even when
// they were never written. The claim covers events in [start, end).
// A final_below of 0 with CLAIM claims nothing. A start identity
// (TailPosition has_id) narrows the same promise to events strictly after
// that identity: events at or before it were not requested, so their absence
// does not weaken the claim.
//
// A capped reply carries the sampled value and state and narrows the claim by its last served
// key. fetchRange walks the retained events of [start, end) in EventSequence
// order, leaves out the archive-visible ones below known_W and, when a start
// identity is set, the events at or before it. It skips events that do not
// match the predicate and sends up to max_events matches. The reply holds a prefix
// of the events it could send, not of every event held. Its claim: for every
// matching event of the story in [start, end), strictly after the start identity when
// one was set, with a timestamp strictly below final_below and an
// EventSequence key at most the last served key (the larger of the last keys
// of events and unconfirmed_events) that this keeper holds or will hold, the
// reply has it, or it is already visible in the archive, with the same
// exception for a destroyed story. With none served it claims nothing at or
// above start.
//
// With MODE_OFF, RESTART_GATE or NONE, final_below is 0 and the reply makes
// no claim; FrontierState says why.
// An invalid predicate or an expired filtered scan produces an empty,
// truncated reply with frontier state NONE. Open and retained events are
// scanned separately, so partial matches could skip earlier matches.
struct HotRangeResponse
{
    std::vector<LogEvent> events;                       // ascending EventSequence order
    std::vector<LogEvent> unconfirmed_events;           // ascending EventSequence order
    uint64_t hot_floor = UINT64_MAX;                    // oldest retained tick; UINT64_MAX if none retained
    uint64_t known_W = 0;                               // keeper's last-seen persisted watermark (0 if none)
    bool truncated = false;                             // match cap, invalid predicate, or expired filtered scan
    uint64_t final_below = 0;                           // keeper's sealed frontier for the story; 0 claims nothing
    FrontierState frontier_state = FrontierState::NONE; // whether final_below is a claim, and if not, why
    // Set by the player, not the keeper, and so not serialized: false means the
    // keeper never answered (timeout, RPC error, or no client for it). Its
    // known_W and everything it has already freed are then unknown, which the
    // player cannot tell from a keeper that simply retains nothing.
    bool answered = true;

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & events;
        serT & unconfirmed_events;
        serT & hot_floor;
        serT & known_W;
        serT & truncated;
        serT & final_below;
        serT & frontier_state;
    }
};

} // namespace chronolog

#endif // CHRONOLOG_HOT_RANGE_RESPONSE_H
