#ifndef ARCHIVE_READING_REQUEST_QUEUE_H
#define ARCHIVE_READING_REQUEST_QUEUE_H

#include <string>
#include <cstdint>
#include <memory>
#include <mutex>
#include <deque>
#include <functional>
#include <optional>

#include <chronolog_types.h>
#include <EventOrder.h>
#include <PlaybackQueryId.h>
#include <TailPosition.h>

namespace chronolog
{

class QueryResponseAgent;
struct PlaybackQueryResponse;

// A tail's archive read is bounded: the reading agent reads the story's files
// in start-time order and stops once the events accept takes reach
// max_events (HDF5ArchiveReadingAgent::readArchivedStoryBounded), and hands
// the point where it stopped back with the archived events. A replay's read
// has no bound.
struct ArchiveReadBound
{
    std::size_t max_events = 0;
    std::function<bool(LogEvent const&)> accept;

    // Counts the events after a tail's position.
    static ArchiveReadBound after(TailPosition const& position, std::size_t max_events)
    {
        EventOrderPoint const from = eventOrderPoint(position);
        return ArchiveReadBound{max_events, [from](LogEvent const& event) {
                                    return EventOrderPoint::atEvent(event.time(), event.clientId, event.index()) > from;
                                }};
    }
};

class ArchiveReadingRequest
{
public:
    QueryResponseAgent* queryResponseAgent;
    PlaybackQueryId queryId;
    ChronicleName chronicleName;
    StoryName storyName;
    chrono_time startTime;
    chrono_time endTime;
    // set for a tail, empty for a replay
    std::optional<ArchiveReadBound> bound;
    // The response this read was queued for. Its query ID may be stashed
    // again once the wait for this read has expired and the record is gone.
    std::weak_ptr<PlaybackQueryResponse> responseIdentity;

    ArchiveReadingRequest(QueryResponseAgent* query_response_agent,
                          PlaybackQueryId query_id,
                          ChronicleName const& chronicle,
                          StoryName const& story,
                          chrono_time const& start,
                          chrono_time const& end,
                          std::shared_ptr<PlaybackQueryResponse> const& response)
        : queryResponseAgent(query_response_agent)
        , queryId(query_id)
        , chronicleName(chronicle)
        , storyName(story)
        , startTime(start)
        , endTime(end)
        , responseIdentity(response)
    {}

    ArchiveReadingRequest(QueryResponseAgent* query_response_agent,
                          PlaybackQueryId query_id,
                          ChronicleName const& chronicle,
                          StoryName const& story,
                          chrono_time const& start,
                          chrono_time const& end,
                          std::shared_ptr<PlaybackQueryResponse> const& response,
                          ArchiveReadBound read_bound)
        : ArchiveReadingRequest(query_response_agent, query_id, chronicle, story, start, end, response)
    {
        bound.emplace(std::move(read_bound));
    }

    bool is_valid() const
    {
        return (queryResponseAgent != nullptr) && (queryId.id > 0) && !chronicleName.empty() && !storyName.empty() &&
               (startTime > 0) && (startTime < endTime);
    }
};

class ArchiveReadingRequestQueue
{
public:
    ArchiveReadingRequestQueue() {}

    ~ArchiveReadingRequestQueue() {}

    bool empty() const { return readingRequestQueue.empty(); }

    void pushReadingRequest(ArchiveReadingRequest* a_request)
    {
        std::lock_guard<std::mutex> lock(readingRequestQueueMutex);
        readingRequestQueue.push_back(a_request);
    }

    ArchiveReadingRequest* popReadingRequest()
    {
        ArchiveReadingRequest* a_request = nullptr;

        std::lock_guard<std::mutex> lock(readingRequestQueueMutex);
        if(!readingRequestQueue.empty())
        {

            a_request = readingRequestQueue.front();
            readingRequestQueue.pop_front();
        }

        return a_request;
    }

    void clear()
    {
        std::lock_guard<std::mutex> lock(readingRequestQueueMutex);
        if(!readingRequestQueue.empty())
        {
            for(auto& element: readingRequestQueue) { delete element; }
            readingRequestQueue.clear();
        }
    }


private:
    ArchiveReadingRequestQueue(ArchiveReadingRequestQueue const&) = delete;

    ArchiveReadingRequestQueue& operator=(ArchiveReadingRequestQueue const&) = delete;

    std::mutex readingRequestQueueMutex;
    std::deque<ArchiveReadingRequest*> readingRequestQueue;
};

} // namespace chronolog

#endif
