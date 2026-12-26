#ifndef ARCHIVE_READING_REQUEST_QUEUE_H
#define ARCHIVE_READING_REQUEST_QUEUE_H

#include <string>
#include <cstdint>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <functional>
#include <optional>

#include <chronolog_types.h>
#include <EventOrder.h>
#include <EventPredicate.h>
#include <PlaybackQueryId.h>
#include <TailPosition.h>

namespace chronolog
{

class QueryResponseAgent;
struct PlaybackQueryResponse;

// A tail's archive read counts matching events after its position toward
// max_events. The reader can also stop at its scan limit when a filter is set.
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
    // The archive worker owns this copy, even if the query times out.
    const EventPredicate predicate;
    // The response this read was queued for. Its query ID may be stashed
    // again once the wait for this read has expired and the record is gone.
    std::weak_ptr<PlaybackQueryResponse> responseIdentity;

    ArchiveReadingRequest(QueryResponseAgent* query_response_agent,
                          PlaybackQueryId query_id,
                          ChronicleName const& chronicle,
                          StoryName const& story,
                          chrono_time const& start,
                          chrono_time const& end,
                          std::shared_ptr<PlaybackQueryResponse> const& response,
                          std::optional<ArchiveReadBound> read_bound = {},
                          EventPredicate const& filter = {})
        : queryResponseAgent(query_response_agent)
        , queryId(query_id)
        , chronicleName(chronicle)
        , storyName(story)
        , startTime(start)
        , endTime(end)
        , bound(std::move(read_bound))
        , predicate(filter)
        , responseIdentity(response)
    {}

    bool is_valid() const
    {
        return (queryResponseAgent != nullptr) && (queryId.id > 0) && !chronicleName.empty() && !storyName.empty() &&
               (startTime > 0) && (startTime < endTime);
    }
};

// The owner stops the callers that push before it stops the readers. A request
// pushed after that is deleted with the queue and gets no reply.
class ArchiveReadingRequestQueue
{
public:
    ArchiveReadingRequestQueue() {}

    ~ArchiveReadingRequestQueue() { clear(); }

    void pushReadingRequest(ArchiveReadingRequest* a_request)
    {
        {
            std::lock_guard<std::mutex> lock(readingRequestQueueMutex);
            readingRequestQueue.push_back(a_request);
        }
        requestOrStop.notify_one();
    }

    // Blocks the calling thread until there is a request to take or stop()
    // is true, and returns null for the latter. It blocks the OS thread, not
    // only the Argobots thread, so only a reader on its own execution streams
    // may call it. Whoever makes stop() true calls wakeReaders() afterwards.
    template <typename Stop>
    ArchiveReadingRequest* waitReadingRequest(Stop const& stop)
    {
        std::unique_lock<std::mutex> lock(readingRequestQueueMutex);
        requestOrStop.wait(lock, [&] { return stop() || !readingRequestQueue.empty(); });
        if(stop())
        {
            return nullptr;
        }
        ArchiveReadingRequest* a_request = readingRequestQueue.front();
        readingRequestQueue.pop_front();
        return a_request;
    }

    void wakeReaders()
    {
        // With the mutex taken once, a reader has either yet to test stop()
        // or is already waiting, so it cannot sleep through this.
        {
            std::lock_guard<std::mutex> lock(readingRequestQueueMutex);
        }
        requestOrStop.notify_all();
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
    std::condition_variable requestOrStop;
    std::deque<ArchiveReadingRequest*> readingRequestQueue;
};

} // namespace chronolog

#endif
