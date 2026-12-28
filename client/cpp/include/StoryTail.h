#ifndef CHRONOLOG_CLIENT_STORY_TAIL_H
#define CHRONOLOG_CLIENT_STORY_TAIL_H

#include <chrono>
#include <cstddef>
#include <functional>
#include <string>
#include <vector>

#include "chronolog_client.h"

namespace chronolog
{

struct StoryTailTestAccess;

// Polls Client::TailStory for one story and keeps the resume position.
//
// StoryTail is neither copyable nor movable. It keeps a pointer to the
// Client, which must outlive it. next() and position() share that position
// with no lock, so one StoryTail must not be used from two threads.
//
// next() replaces events. On success the vector holds exactly this call's
// events (earlier contents replaced). On any other return it is empty.
// It does not append. It returns as soon as a call yields events, and
// advances position() to that reply's next. With no events, it calls
// again at once only when the reply moved next past
// the position that call was made with and next.time is still below
// frontier. A reply whose next equals the position it was called with is a
// stall, including when frontier stays above that position (an unreadable
// archive leaves next where it was). A stall, and a reply that has caught
// up to the frontier, waits one poll interval and tries again.
//
// CL_ERR_RPC_CAPACITY waits one poll interval and tries again. Any other
// error returns to the caller and does not move position(). position()
// keeps any advance an earlier successful reply in the same next() already
// made. CL_ERR_RPC_CAPACITY returned because max_wait ended while the
// player was busy is transient: call next() again.
//
// max_wait bounds the waits between calls. The first TailStory always runs.
// When max_wait elapses during a wait that followed a successful reply with
// no events, next() returns CL_SUCCESS and an empty series, and position()
// is the last such reply's next. When it elapses during a wait for
// CL_ERR_RPC_CAPACITY, next() returns CL_ERR_RPC_CAPACITY. An in-flight
// TailStory is not cancelled; it keeps the replay budget.
//
// A max_wait that would put the deadline past the steady clock's maximum
// is saturated there. next() waits until that maximum instead of
// overflowing the addition. A negative or zero max_wait does not wait.
//
// Each call uses the predicate supplied at construction.
// max_events defaults to 4096. The player still clamps a call to
// [1, 262144]; 0 is refused by TailStory. The poll interval defaults to 1s.
// An interval below 1ms is raised to 1ms, so a stall cannot busy-loop.
class StoryTail
{
public:
    StoryTail(Client& client,
              std::string chronicle,
              std::string story,
              TailPosition position = TailPosition::FromStart(),
              std::size_t max_events = 4096,
              std::chrono::milliseconds poll_interval = std::chrono::seconds(1),
              EventPredicate predicate = {});

    StoryTail(StoryTail const&) = delete;
    StoryTail& operator=(StoryTail const&) = delete;
    StoryTail(StoryTail&&) = delete;
    StoryTail& operator=(StoryTail&&) = delete;

    int next(std::vector<Event>& events, std::chrono::milliseconds max_wait);

    TailPosition position() const { return thePosition; }

private:
    friend struct StoryTailTestAccess;
    using TailCall = std::function<int(TailPosition const&, std::size_t, std::vector<Event>&, TailInfo&)>;
    StoryTail(TailCall call, TailPosition position, std::size_t max_events, std::chrono::milliseconds poll_interval);

    bool waitForPoll(std::chrono::steady_clock::time_point deadline) const;

    Client* theClient = nullptr;
    std::string theChronicle;
    std::string theStory;
    TailCall theCall;
    TailPosition thePosition{};
    std::size_t theMaxEvents = 4096;
    std::chrono::milliseconds thePollInterval{1000};
    EventPredicate const thePredicate;
};

} // namespace chronolog

#endif
