// File: include/chronolog/LogEventHVL.h
#ifndef CHRONOLOG_LOGEVENT_HVL_H
#define CHRONOLOG_LOGEVENT_HVL_H

#include <string>
#include <cstring>
#include <cstdint>
#include <memory>
#include <utility>
#include <H5Cpp.h>


namespace chronolog
{

class LogEventHVL
{
public:
    uint64_t storyId{};
    uint64_t eventTime{};
    uint64_t clientId{};
    uint32_t eventIndex{};
    hvl_t logRecord{};
    hvl_t eventFields{};

    LogEventHVL() = default;

    LogEventHVL(uint64_t story_id,
                uint64_t event_time,
                uint64_t client_id,
                uint32_t event_index,
                hvl_t log_record,
                hvl_t event_fields = {})
        : storyId(story_id)
        , eventTime(event_time)
        , clientId(client_id)
        , eventIndex(event_index)
    {
        auto record = copyBytes(log_record);
        auto fields = copyBytes(event_fields);
        logRecord = {log_record.len, record.release()};
        eventFields = {event_fields.len, fields.release()};
    }

    ~LogEventHVL()
    {
        delete[] static_cast<uint8_t*>(logRecord.p);
        delete[] static_cast<uint8_t*>(eventFields.p);
    }

    LogEventHVL(const LogEventHVL& other)
        : LogEventHVL(other.storyId,
                      other.eventTime,
                      other.clientId,
                      other.eventIndex,
                      other.logRecord,
                      other.eventFields)
    {}

    [[nodiscard]] uint64_t const& time() const { return eventTime; }

    [[nodiscard]] uint32_t const& index() const { return eventIndex; }

    [[nodiscard]] std::string toString() const
    {
        std::string str = "storyId: " + std::to_string(storyId) + "\n" + "eventTime: " + std::to_string(eventTime) +
                          "\n" + "clientId: " + std::to_string(clientId) + "\n" +
                          "eventIndex: " + std::to_string(eventIndex) + "\n";
        str += "logRecord: ";
        char* ptr = static_cast<char*>(logRecord.p);
        for(hsize_t i = 0; i < logRecord.len; i++)
        {
            str += *(ptr + i);
            str += " ";
        }
        str += "\n";
        //        LOG_DEBUG("logRecord len: {}", logRecord.len);
        return str;
    }

    bool operator==(const LogEventHVL& other) const
    {
        return storyId == other.storyId && eventTime == other.eventTime && clientId == other.clientId &&
               eventIndex == other.eventIndex;
    }

    bool operator!=(const LogEventHVL& other) const { return !(*this == other); }

    bool operator<(const LogEventHVL& other) const
    {
        if(eventTime < other.eventTime)
        {
            return true;
        }
        else if(eventTime == other.eventTime)
        {
            if(clientId < other.clientId)
            {
                return true;
            }
            else if(clientId == other.clientId)
            {
                return eventIndex < other.eventIndex;
            }
        }
        return false;
    }

    LogEventHVL& operator=(const LogEventHVL& other)
    {
        if(this != &other)
        {
            LogEventHVL copy(other);
            storyId = other.storyId;
            eventTime = other.eventTime;
            clientId = other.clientId;
            eventIndex = other.eventIndex;

            std::swap(logRecord, copy.logRecord);
            std::swap(eventFields, copy.eventFields);
        }
        return *this;
    }

private:
    static std::unique_ptr<uint8_t[]> copyBytes(hvl_t bytes)
    {
        if(bytes.len == 0)
        {
            return {};
        }
        std::unique_ptr<uint8_t[]> copy(new uint8_t[bytes.len]);
        std::memcpy(copy.get(), bytes.p, bytes.len);
        return copy;
    }
};

} // namespace chronolog

#endif // CHRONOLOG_LOGEVENT_HVL_H
