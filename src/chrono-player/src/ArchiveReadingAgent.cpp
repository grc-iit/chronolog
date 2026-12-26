#include <private/NativeThreadLabel.h>
#include <list>
#include <mutex>
#include <chrono>
#include <thallium.hpp>

#include <chronolog_errcode.h>
#include <chrono_monitor.h>
#include <StoryChunk.h>
#include <ArchiveReadingRequestQueue.h>
#include <ArchiveReadingAgent.h>
#include <QueryResponseTransferAgent.h>

namespace chl = chronolog;
namespace tl = thallium;


////////////////////////

void chronolog::ArchiveReadingAgent::archiveReadingTask()
{
    LOG_DEBUG("[ReadingAgent] executing archiveReadingTask ReadingAgent state={}, ThreadID={}",
              agentState.load(),
              chronolog::rpc::nativeThreadLabel());

    // 1. take a reading request off the reading queue
    // 2. read in the requested data from the archive store
    // 3. pass the story chunks read from archive to the QueryResponseTransferAgent

    // Waiting blocks the execution stream, so the second reader on it runs
    // only at shutdown. An archive read never yields, so a stream reads one
    // request at a time in any case. A wait that yielded would leave the
    // stream's default scheduler spinning on an empty pool.
    while(chl::ArchiveReadingRequest* readingRequest =
                  theReadingRequestQueue.waitReadingRequest([this] { return is_shutting_down(); }))
    {
        if(!readingRequest->is_valid())
        {
            // The query's response waits for this archive read, so a request that cannot be read
            // still completes it, short: dropping it would leave the client waiting for its timeout.
            LOG_WARNING("[ReadingAgent] archive read for query {} Chronicle={}, Story={}, TimeRange=[{}, {}) is not "
                        "a valid request; the replay is answered without its archived events",
                        readingRequest->queryId.id,
                        readingRequest->chronicleName,
                        readingRequest->storyName,
                        readingRequest->startTime,
                        readingRequest->endTime);
            if(readingRequest->queryResponseAgent != nullptr)
            {
                readingRequest->queryResponseAgent->addArchivedEventsToQueryResponse(readingRequest->queryId,
                                                                                     readingRequest->responseIdentity,
                                                                                     std::list<chl::StoryChunk*>(),
                                                                                     chl::CL_ERR_INVALID_ARG);
            }
            delete readingRequest;
            continue;
        }

        std::list<chl::StoryChunk*> listOfChunks;

        // The tail's stop point is the first start time left unread when
        // either limit is reached. A replay reads the whole range.
        int read_status = chl::CL_SUCCESS;
        uint64_t stop_point = 0;
        if(readingRequest->bound)
        {
            auto const bounded = theReadingAgent.readArchivedStoryBounded(readingRequest->chronicleName,
                                                                          readingRequest->storyName,
                                                                          readingRequest->startTime,
                                                                          readingRequest->endTime,
                                                                          listOfChunks,
                                                                          readingRequest->bound->max_events,
                                                                          readingRequest->bound->accept,
                                                                          readingRequest->predicate);
            read_status = bounded.status;
            stop_point = bounded.stop_point;
        }
        else
        {
            read_status = theReadingAgent.readArchivedStory(readingRequest->chronicleName,
                                                            readingRequest->storyName,
                                                            readingRequest->startTime,
                                                            readingRequest->endTime,
                                                            listOfChunks,
                                                            readingRequest->predicate);
        }
        if(read_status != chl::CL_SUCCESS)
        {
            // the response still goes out; it is short by whatever those files held
            LOG_WARNING("[ReadingAgent] archive read for query {} Chronicle={}, Story={} failed on at least one file "
                        "({}); a replay is missing its events, a tail holds at its position",
                        readingRequest->queryId.id,
                        readingRequest->chronicleName,
                        readingRequest->storyName,
                        read_status);
        }

        LOG_DEBUG("[ReadingAgent] Read {} StoryChunks for query {} Chronicle={}, Story={}, TimeRange=[{}, {}) "
                  "bounded {} stop_point {}",
                  listOfChunks.size(),
                  readingRequest->queryId.id,
                  readingRequest->chronicleName,
                  readingRequest->storyName,
                  readingRequest->startTime,
                  readingRequest->endTime,
                  readingRequest->bound.has_value(),
                  stop_point);

        // notify the queryResponseAgent that archive read is completed
        // even if no events within the query time range were found
        readingRequest->queryResponseAgent->addArchivedEventsToQueryResponse(readingRequest->queryId,
                                                                             readingRequest->responseIdentity,
                                                                             listOfChunks,
                                                                             read_status,
                                                                             stop_point);

        // in case queryResponseAgent didn't recognise the query and failed to drain listOfChunks
        // drain it here
        if(!listOfChunks.empty())
        {
            for(auto& chunk: listOfChunks) { delete chunk; }
            listOfChunks.clear();
        }

        delete readingRequest;
    }
}

////////////////////////

void chronolog::ArchiveReadingAgent::startArchiveReading(int stream_count)
{
    std::lock_guard lock(agentStateMutex);
    if(is_running() || is_shutting_down())
    {
        LOG_INFO("[ReadingAgent] Data collection is already running or shutting down. Ignoring request.");
        return;
    }

    theReadingAgent.initialize();

    LOG_INFO("[ReadingAgent] Starting reading streams. StreamCount={}, ThreadID={}",
             stream_count,
             chronolog::rpc::nativeThreadLabel());

    agentState = RUNNING;

    for(int i = 0; i < stream_count; ++i)
    {
        tl::managed<tl::xstream> es = tl::xstream::create();
        archiveReadingStreams.push_back(std::move(es));
        nativeHandles_.fetch_add(1, std::memory_order_release);
    }

    for(int i = 0; i < 2 * stream_count; ++i)
    {
        tl::managed<tl::thread> th = archiveReadingStreams[i % (archiveReadingStreams.size())]->make_thread(
                [p = this]() { p->archiveReadingTask(); });
        archiveReadingThreads.push_back(std::move(th));
        nativeHandles_.fetch_add(1, std::memory_order_release);
    }

    LOG_INFO("[ReadingAgent] reading streams started successfully. Stream count={}, ThreadID={}",
             stream_count,
             chronolog::rpc::nativeThreadLabel());
}
//////////////////////////////

void chronolog::ArchiveReadingAgent::shutdownArchiveReading()
{
    readingJoin.finish(
            [this]
            {
                LOG_INFO("[ReadingAgent] Initiating shutdown of archive reading. agentState={}", agentState.load());

                // switch the state to shuttingDown

                {
                    std::lock_guard stateLock(agentStateMutex);
                    agentState = SHUTTING_DOWN;
                }

                theReadingRequestQueue.clear();
                theReadingRequestQueue.wakeReaders();

                // Join threads & execution streams after publishing state under a short lock
                // and just wait until all the events are collected and
                // all the storyPipelines decay and retire
                for(auto& th: archiveReadingThreads) { th->join(); }
                auto archiveReadingThreadsCount = archiveReadingThreads.size();
                archiveReadingThreads.clear();
                nativeHandles_.fetch_sub(archiveReadingThreadsCount, std::memory_order_release);
                LOG_INFO("[ReadingAgent] All archive reading threads have been joined.");

                for(auto& es: archiveReadingStreams) { es->join(); }
                auto archiveReadingStreamsCount = archiveReadingStreams.size();
                archiveReadingStreams.clear();
                nativeHandles_.fetch_sub(archiveReadingStreamsCount, std::memory_order_release);

                theReadingAgent.shutdown();

                LOG_INFO("[ReadingAgent] Archive reading is shutdown.");
            });
}

///////////////////////

//
chronolog::ArchiveReadingAgent::~ArchiveReadingAgent() { shutdownArchiveReading(); }
