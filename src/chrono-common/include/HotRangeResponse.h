#ifndef CHRONOLOG_HOT_RANGE_RESPONSE_H
#define CHRONOLOG_HOT_RANGE_RESPONSE_H

#include <cstdint>
#include <vector>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include <chronolog_types.h>

namespace chronolog
{

// Response of the keeper's story_range_fetch RPC (the player's on-demand hot
// source for replay). Shared header: the keeper serializes it, the player
// deserializes it.
//
// events and unconfirmed_events are the events the keeper retains in the
// range, split by whether the grapher has confirmed the chunk holding them
// written (acknowledged, and its receipt settled; see ChunkReceipt.h).
// known_W and hot_floor decide where the player splits the replay between
// the archive and the keepers; see HotRangeSplit.h.
//
// For every event of the story in [start, end) below final_below that this
// keeper holds or will hold, the reply has it, or it is already visible in
// the archive (fetchRange leaves out archive-visible events below known_W,
// and the keeper frees a chunk only after that). The exception is a story
// the grapher destroyed, where dropStory frees chunks that were never
// written. It says nothing about events outside [start, end). 0 means no
// claim: mode off, the restart gate, or a truncated reply.
struct HotRangeResponse
{
    std::vector<LogEvent> events;             // ascending EventSequence order
    std::vector<LogEvent> unconfirmed_events; // ascending EventSequence order
    uint64_t hot_floor = UINT64_MAX;          // oldest retained tick; UINT64_MAX if none retained
    uint64_t known_W = 0;                     // keeper's last-seen persisted watermark (0 if none)
    bool truncated = false;                   // max_events cap hit; caller may re-request with a higher start
    uint64_t final_below = 0;                 // keeper's sealed frontier for the story; 0 means no claim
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
    }
};

} // namespace chronolog

#endif // CHRONOLOG_HOT_RANGE_RESPONSE_H
