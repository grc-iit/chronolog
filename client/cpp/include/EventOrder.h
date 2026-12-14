#ifndef CHRONOLOG_EVENT_ORDER_H
#define CHRONOLOG_EVENT_ORDER_H

#include <cstdint>
#include <ostream>
#include <string>
#include <tuple>

#include "chronolog_types.h"

namespace chronolog
{

struct EventOrderPoint;
inline int compareEventOrder(EventOrderPoint const& a, EventOrderPoint const& b);
inline int compareEventOrder(EventSequence const& key, EventOrderPoint const& p);
inline int compareEventOrder(EventOrderPoint const& p, EventSequence const& key);
inline std::string to_string(EventOrderPoint const& point);

// A point in event order, the (time, client id, index) order of EventSequence
// that every replay sorts its events by. A point is either a time with no
// identity, which orders before every event at that time, or an event's
// identity, which orders where that event does. As an upper bound, a time
// includes every event below it and none at it; an identity includes every
// event up to and including its own.
//
// It compares with points and with EventSequence keys in either order: key <=
// bound is true when an upper bound includes the event, key > position when
// the event comes after a position. The operators are friends defined in the
// struct, so only an EventOrderPoint argument finds them; declared in the
// namespace, they would hide operators declared outside it, such as
// ServiceId's ==, from code inside the namespace.
struct EventOrderPoint
{
    chrono_time time = 0;
    bool has_id = false;
    // only meaningful when has_id is set
    ClientId client_id = 0;
    chrono_index index = 0;

    static EventOrderPoint atTime(chrono_time event_time) { return EventOrderPoint{event_time, false, 0, 0}; }

    static EventOrderPoint atEvent(chrono_time event_time, ClientId client, chrono_index event_index)
    {
        return EventOrderPoint{event_time, true, client, event_index};
    }

    static EventOrderPoint atEvent(EventSequence const& key)
    {
        return atEvent(std::get<0>(key), std::get<1>(key), std::get<2>(key));
    }

    friend bool operator==(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) == 0; }
    friend bool operator!=(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) != 0; }
    friend bool operator<(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) < 0; }
    friend bool operator<=(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) <= 0; }
    friend bool operator>(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) > 0; }
    friend bool operator>=(EventOrderPoint const& a, EventOrderPoint const& b) { return compareEventOrder(a, b) >= 0; }

    friend bool operator==(EventSequence const& key, EventOrderPoint const& p)
    {
        return compareEventOrder(key, p) == 0;
    }
    friend bool operator!=(EventSequence const& key, EventOrderPoint const& p)
    {
        return compareEventOrder(key, p) != 0;
    }
    friend bool operator<(EventSequence const& key, EventOrderPoint const& p) { return compareEventOrder(key, p) < 0; }
    friend bool operator<=(EventSequence const& key, EventOrderPoint const& p)
    {
        return compareEventOrder(key, p) <= 0;
    }
    friend bool operator>(EventSequence const& key, EventOrderPoint const& p) { return compareEventOrder(key, p) > 0; }
    friend bool operator>=(EventSequence const& key, EventOrderPoint const& p)
    {
        return compareEventOrder(key, p) >= 0;
    }
    friend bool operator==(EventOrderPoint const& p, EventSequence const& key)
    {
        return compareEventOrder(p, key) == 0;
    }
    friend bool operator!=(EventOrderPoint const& p, EventSequence const& key)
    {
        return compareEventOrder(p, key) != 0;
    }
    friend bool operator<(EventOrderPoint const& p, EventSequence const& key) { return compareEventOrder(p, key) < 0; }
    friend bool operator<=(EventOrderPoint const& p, EventSequence const& key)
    {
        return compareEventOrder(p, key) <= 0;
    }
    friend bool operator>(EventOrderPoint const& p, EventSequence const& key) { return compareEventOrder(p, key) > 0; }
    friend bool operator>=(EventOrderPoint const& p, EventSequence const& key)
    {
        return compareEventOrder(p, key) >= 0;
    }

    friend std::ostream& operator<<(std::ostream& out, EventOrderPoint const& point) { return out << to_string(point); }
};

// Less than 0, 0 or more than 0 as a orders before, with or after b.
inline int compareEventOrder(EventOrderPoint const& a, EventOrderPoint const& b)
{
    if(a.time != b.time)
    {
        return (a.time < b.time) ? -1 : 1;
    }
    if(a.has_id != b.has_id)
    {
        return a.has_id ? 1 : -1;
    }
    if(!a.has_id)
    {
        return 0;
    }
    if(a.client_id != b.client_id)
    {
        return (a.client_id < b.client_id) ? -1 : 1;
    }
    if(a.index != b.index)
    {
        return (a.index < b.index) ? -1 : 1;
    }
    return 0;
}

inline int compareEventOrder(EventSequence const& key, EventOrderPoint const& p)
{
    return compareEventOrder(EventOrderPoint::atEvent(key), p);
}

inline int compareEventOrder(EventOrderPoint const& p, EventSequence const& key)
{
    return compareEventOrder(p, EventOrderPoint::atEvent(key));
}

// "time" for a point with no identity, "time:client_id:index" for an identity.
inline std::string to_string(EventOrderPoint const& point)
{
    if(!point.has_id)
    {
        return std::to_string(point.time);
    }
    return std::to_string(point.time) + ":" + std::to_string(point.client_id) + ":" + std::to_string(point.index);
}

} // namespace chronolog

#endif // CHRONOLOG_EVENT_ORDER_H
