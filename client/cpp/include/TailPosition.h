#ifndef CHRONOLOG_CLIENT_TAIL_POSITION_H
#define CHRONOLOG_CLIENT_TAIL_POSITION_H

#include "ChronologEvent.h"
#include "EventOrder.h"

namespace chronolog
{

struct TailPosition;

// The point in event order that a position names. A time with no identity
// ignores client_id and index, matching EventOrderPoint.
inline EventOrderPoint eventOrderPoint(TailPosition const& position);

// Where a tail continues in event order. FromStart and FromTime are a time
// with no identity, which orders before every event at that time, so the tail
// includes every event at that time. After(event) is that event's identity,
// so the tail starts at the next event. Order is EventOrderPoint's: one
// comparison, (time, client id, index).
//
// == and != are friends defined in the struct, so only a TailPosition
// argument finds them. Declared in the namespace, they would hide operators
// declared outside it, such as ServiceId's ==, from code inside the namespace.
struct TailPosition
{
    chrono_time time = 0;
    bool has_id = false;
    // only meaningful when has_id is set
    ClientId client_id = 0;
    chrono_index index = 0;

    static TailPosition FromStart() { return TailPosition{}; }

    static TailPosition FromTime(chrono_time event_time) { return TailPosition{event_time, false, 0, 0}; }

    static TailPosition After(Event const& event)
    {
        return TailPosition{event.time(), true, event.client_id(), event.index()};
    }

    friend bool operator==(TailPosition const& a, TailPosition const& b)
    {
        return compareEventOrder(eventOrderPoint(a), eventOrderPoint(b)) == 0;
    }
    friend bool operator!=(TailPosition const& a, TailPosition const& b)
    {
        return compareEventOrder(eventOrderPoint(a), eventOrderPoint(b)) != 0;
    }

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & time;
        serT & has_id;
        serT & client_id;
        serT & index;
    }
};

inline EventOrderPoint eventOrderPoint(TailPosition const& position)
{
    if(!position.has_id)
    {
        return EventOrderPoint::atTime(position.time);
    }
    return EventOrderPoint::atEvent(position.time, position.client_id, position.index);
}

// True when event is strictly after position in event order. A position with
// no identity is before every event at its time, so those events are after it.
inline bool isAfter(Event const& event, TailPosition const& position)
{
    EventOrderPoint const event_point = EventOrderPoint::atEvent(event.time(), event.client_id(), event.index());
    return compareEventOrder(event_point, eventOrderPoint(position)) > 0;
}

} // namespace chronolog

#endif // CHRONOLOG_CLIENT_TAIL_POSITION_H
