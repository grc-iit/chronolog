#ifndef CHRONOLOG_HOLDING_BACK_H
#define CHRONOLOG_HOLDING_BACK_H

#include <cstdint>
#include <string>

namespace chronolog
{

// Why a keeper, or the archive, holds a range read's complete_through where
// it is. One byte on the wire. 0 is not a reason, so a default-constructed
// entry names none.
enum class HoldingBackReason : uint8_t
{
    NONE = 0,
    // The keeper did not answer its hot fetch, the player never fetched it,
    // or it answered without a frontier state.
    NO_ANSWER = 1,
    // The keeper's ingest_window_mode is off: it makes no claim.
    MODE_OFF = 2,
    // The keeper has not passed its restart gate: it makes no claim yet.
    RESTART_GATE = 3,
    // The player knows no keeper for the story; keeper is empty.
    NO_ROSTER = 4,
    // The archive read for the range failed; keeper is empty.
    ARCHIVE_UNREADABLE = 5,
    // The keeper's sealed frontier (final_below) is the lowest bound; a claim
    // of 0 included.
    CLAIM = 6,
    // The keeper's reply was cut at max_events, so its bound is its last
    // served event, or the fetch's start when it served none.
    TRUNCATED = 7
};

// The reason's name in logs and probe output ("unknown" for a value outside
// the enum).
inline char const* holdingBackReasonName(HoldingBackReason reason)
{
    switch(reason)
    {
        case HoldingBackReason::NONE:
            return "none";
        case HoldingBackReason::NO_ANSWER:
            return "no_answer";
        case HoldingBackReason::MODE_OFF:
            return "mode_off";
        case HoldingBackReason::RESTART_GATE:
            return "restart_gate";
        case HoldingBackReason::NO_ROSTER:
            return "no_roster";
        case HoldingBackReason::ARCHIVE_UNREADABLE:
            return "archive_unreadable";
        case HoldingBackReason::CLAIM:
            return "claim";
        case HoldingBackReason::TRUNCATED:
            return "truncated";
    }
    return "unknown";
}

// One keeper, or the archive, holding complete_through back.
struct HoldingBack
{
    // The keeper's recording service identity,
    // "ServiceId{protocol:ip:port:provider}" (chronolog::to_string(ServiceId));
    // empty for the archive and for no roster.
    std::string keeper;
    HoldingBackReason reason = HoldingBackReason::NONE;

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & keeper;
        serT & reason;
    }
};

} // namespace chronolog

#endif // CHRONOLOG_HOLDING_BACK_H
