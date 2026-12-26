#include "StoryTail.h"

#include "EventOrder.h"

#include <thread>

namespace chronolog
{

StoryTail::StoryTail(Client& client,
                     std::string chronicle,
                     std::string story,
                     TailPosition position,
                     std::size_t max_events,
                     std::chrono::milliseconds poll_interval,
                     EventPredicate predicate)
    : theClient(&client)
    , theChronicle(std::move(chronicle))
    , theStory(std::move(story))
    , thePosition(position)
    , theMaxEvents(max_events)
    , thePollInterval(poll_interval.count() < 1 ? std::chrono::milliseconds(1) : poll_interval)
    , thePredicate(std::move(predicate))
{}

StoryTail::StoryTail(TailCall call,
                     TailPosition position,
                     std::size_t max_events,
                     std::chrono::milliseconds poll_interval)
    : theCall(std::move(call))
    , thePosition(position)
    , theMaxEvents(max_events)
    , thePollInterval(poll_interval.count() < 1 ? std::chrono::milliseconds(1) : poll_interval)
{}

// Saturate a max_wait that would pass the steady clock's maximum.
std::chrono::steady_clock::time_point deadlineAfter(std::chrono::milliseconds max_wait)
{
    auto const now = std::chrono::steady_clock::now();
    if(max_wait.count() <= 0)
        return now;
    auto const room =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::time_point::max() - now);
    if(max_wait >= room)
        return std::chrono::steady_clock::time_point::max();
    return now + max_wait;
}

bool StoryTail::waitForPoll(std::chrono::steady_clock::time_point deadline) const
{
    auto now = std::chrono::steady_clock::now();
    if(now >= deadline)
        return false;
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    if(remaining.count() <= 0)
        return false;
    // Sleeping the time left uses up max_wait, so this is the last wait.
    bool const uses_up_wait = remaining <= thePollInterval;
    auto nap = uses_up_wait ? remaining : thePollInterval;
    if(nap.count() > 0)
        std::this_thread::sleep_for(nap);
    if(uses_up_wait)
        return false;
    return std::chrono::steady_clock::now() < deadline;
}

int StoryTail::next(std::vector<Event>& events, std::chrono::milliseconds max_wait)
{
    events.clear();
    auto const deadline = deadlineAfter(max_wait);
    for(;;)
    {
        TailPosition const called_with = thePosition;
        std::vector<Event> batch;
        TailInfo info;
        int const status = theCall ? theCall(called_with, theMaxEvents, batch, info)
                                   : theClient->TailStory(theChronicle,
                                                          theStory,
                                                          called_with,
                                                          theMaxEvents,
                                                          thePredicate,
                                                          batch,
                                                          info);
        if(status == CL_ERR_RPC_CAPACITY)
        {
            if(!waitForPoll(deadline))
                return CL_ERR_RPC_CAPACITY;
            continue;
        }
        if(status != CL_SUCCESS)
            return status;

        thePosition = info.next;
        if(!batch.empty())
        {
            events = std::move(batch);
            return CL_SUCCESS;
        }

        bool const moved_past = compareEventOrder(eventOrderPoint(info.next), eventOrderPoint(called_with)) > 0;
        if(moved_past && info.next.time < info.frontier)
        {
            if(std::chrono::steady_clock::now() >= deadline)
                return CL_SUCCESS;
            continue;
        }
        if(!waitForPoll(deadline))
            return CL_SUCCESS;
    }
}

} // namespace chronolog
