#ifndef STORY_INGESTION_HANDLE_H
#define STORY_INGESTION_HANDLE_H

#include <mutex>
#include <deque>
#include <algorithm>
#include <atomic>
#include <limits>
#include <utility>

#include <chronolog_types.h>

//
// IngestionQueue is a funnel into the KeeperDataStore
// std::deque guarantees O(1) time for addidng elements and resizing
// (vector of vectors implementation)

namespace chronolog
{

typedef std::deque<LogEvent> EventDeque;

class StoryIngestionHandle
{
    static constexpr auto noPending = std::numeric_limits<uint64_t>::max();

public:
    StoryIngestionHandle(std::mutex& a_mutex, EventDeque* active, EventDeque* passive)
        : ingestionMutex(a_mutex)
        , activeDeque(active)
        , passiveDeque(passive)
        , activeMin(minimumTime(*active))
        , passiveMin(minimumTime(*passive))
        , pendingMin(std::min(activeMin, passiveMin))
    {}

    ~StoryIngestionHandle() = default;

    EventDeque& getActiveDeque() const { return *activeDeque; }

    EventDeque& getPassiveDeque() const { return *passiveDeque; }

    void ingestEvent(LogEvent const& logEvent)
    { // assume multiple service threads pushing events on ingestionQueue
        std::lock_guard<std::mutex> lock(ingestionMutex);
        activeDeque->push_back(logEvent);
        if(logEvent.time() < activeMin)
        {
            activeMin = logEvent.time();
            pendingMin.store(std::min(activeMin, passiveMin), std::memory_order_seq_cst);
        }
    }

    uint64_t oldestPendingTime() const { return pendingMin.load(std::memory_order_seq_cst); }

    // The data store serializes swaps and passive merges for a pipeline.
    void swapActiveDeque()
    {
        std::lock_guard<std::mutex> lock(ingestionMutex);
        if(!passiveDeque->empty() || activeDeque->empty())
        {
            return;
        }

        std::swap(activeDeque, passiveDeque);
        passiveMin = std::exchange(activeMin, noPending);
        // The published minimum is unchanged across this swap.
    }

    void finishPassiveMerge()
    {
        std::lock_guard<std::mutex> lock(ingestionMutex);
        passiveMin = noPending;
        pendingMin.store(activeMin, std::memory_order_seq_cst);
    }


private:
    static uint64_t minimumTime(EventDeque const& events)
    {
        auto oldest = noPending;
        for(auto const& event: events) oldest = std::min(oldest, event.time());
        return oldest;
    }

    std::mutex& ingestionMutex;
    EventDeque* activeDeque;
    EventDeque* passiveDeque;
    uint64_t activeMin;
    uint64_t passiveMin;
    std::atomic<uint64_t> pendingMin;
};

} // namespace chronolog

#endif
