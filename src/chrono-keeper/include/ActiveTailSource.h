#ifndef ACTIVE_TAIL_SOURCE_H
#define ACTIVE_TAIL_SOURCE_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

#include <chronolog_types.h>
#include <EventPredicate.h>

namespace chronolog
{

inline constexpr std::size_t kFilteredRangeSliceEvents = 16384;
inline constexpr std::chrono::milliseconds kFilteredRangeSliceTime{5};

struct FilteredRangeBudget
{
    std::chrono::steady_clock::time_point started{};
    uint64_t scan_ms = UINT64_MAX;

    bool expired() const
    {
        if(scan_ms == UINT64_MAX)
        {
            return false;
        }
        auto const elapsed = std::chrono::steady_clock::now() - started;
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()) >= scan_ms;
    }
};

struct FilteredRangeSliceClock
{
    std::chrono::steady_clock::time_point deadline;

    bool expired(std::size_t visited)
    {
        if(visited < next_check)
        {
            return false;
        }
        next_check = visited + kCheckEvery;
        return std::chrono::steady_clock::now() >= deadline;
    }

private:
    static constexpr std::size_t kCheckEvery = 64;
    std::size_t next_check = kCheckEvery;
};

struct ActiveRangeScan
{
    std::optional<EventSequence> after;
    std::vector<LogEvent> events;
    FilteredRangeBudget budget;
    bool expired_before_slice = false;
};

// Interface a live story pipeline exposes so the KeeperChunkRetentionStore can serve the
// most-recent events straight from the active (unsealed) timeline, in addition
// to the sealed-chunk tail. Implemented by KeeperStoryPipeline; registered with
// the KeeperChunkRetentionStore while the pipeline is alive. Kept as a narrow interface so
// KeeperChunkRetentionStore does not have to depend on the full pipeline definition (which
// itself depends on KeeperChunkRetentionStore).
//
// Reads synchronize against the pipeline's own timeline
// mutex so they are safe to call concurrently with background ingestion/decay.
class ActiveTailSource
{
public:
    virtual ~ActiveTailSource() = default;

    // Up to `n` most-recent EventSequences currently held in the active timeline
    // (open/unsealed chunks), returned in ascending order.
    virtual std::vector<EventSequence> activeTailSequences(std::size_t n) = 0;

    // If `seq` is present in the active timeline, copy its event into `out` and
    // return true; otherwise return false. The payload is copied under lock so
    // the returned event stays valid regardless of subsequent seal/decay.
    virtual bool findActiveEvent(EventSequence const& seq, LogEvent& out) = 0;

    // Copy up to max matching open events from [start, end) in EventSequence
    // order. The caller has validated the predicate.
    virtual std::vector<LogEvent>
    activeRange(uint64_t start, uint64_t end, std::size_t max, EventPredicate const& predicate) = 0;

    // Append to scan.events and return true when the range or match cap is
    // reached. Otherwise save the last identity visited in scan.after, even
    // when the slice found no match. If the budget expires while waiting for
    // the timeline lock, set expired_before_slice and return true.
    virtual bool activeRangeSlice(uint64_t start,
                                  uint64_t end,
                                  std::size_t max,
                                  ActiveRangeScan& scan,
                                  EventPredicate const& predicate) = 0;
};

} // namespace chronolog

#endif
