#ifndef CHRONOLOG_CLIENT_EVENT_H
#define CHRONOLOG_CLIENT_EVENT_H

#include <cstdint>
#include <string>

#include "chronolog_types.h"

namespace chronolog
{

class Event
{
public:
    Event(chrono_time event_time = 0,
          ClientId client_id = 0,
          chrono_index index = 0,
          std::string const& record = std::string())
        : eventTime(event_time)
        , clientId(client_id)
        , eventIndex(index)
        , logRecord(record)
    {}

    uint64_t time() const { return eventTime; }

    ClientId const& client_id() const { return clientId; }

    uint32_t index() const { return eventIndex; }

    std::string const& log_record() const { return logRecord; }

    EventSequence sequence() const { return EventSequence{eventTime, clientId, eventIndex}; }

    Event(Event const& other)
        : eventTime(other.time())
        , clientId(other.client_id())
        , eventIndex(other.index())
        , logRecord(other.log_record())
    {}

    Event& operator=(const Event& other)
    {
        if(this != &other)
        {
            eventTime = other.time();
            clientId = other.client_id();
            eventIndex = other.index();
            logRecord = other.log_record();
        }
        return *this;
    }

    bool operator==(const Event& other) const
    {
        return (eventTime == other.eventTime && clientId == other.clientId && eventIndex == other.eventIndex);
    }

    bool operator!=(const Event& other) const { return !(*this == other); }

    bool operator<(const Event& other) const
    {
        if((eventTime < other.time()) || (eventTime == other.time() && clientId < other.client_id()) ||
           (eventTime == other.time() && clientId == other.client_id() && eventIndex < other.index()))
        {
            return true;
        }
        else
        {
            return false;
        }
    }

    inline std::string to_string() const
    {
        return "{Event: " + std::to_string(eventTime) + ":" + std::to_string(clientId) + ":" +
               std::to_string(eventIndex) + ":" + logRecord + "}";
    }

    // serialization function used by thallium RPC providers
    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT(eventTime, clientId, eventIndex, logRecord);
    }

private:
    uint64_t eventTime;
    ClientId clientId;
    uint32_t eventIndex;
    std::string logRecord;
};

} // namespace chronolog

#endif // CHRONOLOG_CLIENT_EVENT_H
