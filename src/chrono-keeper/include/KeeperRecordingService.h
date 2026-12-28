#ifndef KEEPER_RECORDING_SERVICE_H
#define KEEPER_RECORDING_SERVICE_H

#include <functional>
#include <iostream>
#include <string>
#include <cstdint>
#include <margo.h>
#include <thallium.hpp>
#include <private/RpcReply.h>
#include <private/RpcBulkOwner.h>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>
#include <thallium/serialization/stl/tuple.hpp>

#include <chronolog_errcode.h>
#include <KeeperIdCard.h>
#include <chronolog_types.h>
#include <HotRangeResponse.h>
#include <TailPosition.h>

#include "AdmissionWindow.h"
#include "IngestionQueue.h"
#include "KeeperChunkRetentionStore.h"

namespace tl = thallium;

namespace chronolog
{
// Answers a durable write: KeeperDurableWriter::write in the keeper. Passed as
// a function so this header, and a test that runs the service, need neither
// the writer nor the WAL and the data store it calls. Empty: every durable
// write is answered CL_ERR_DURABILITY_UNAVAILABLE.
using DurableWriteFunction = std::function<int(ChronicleName const&, StoryName const&, LogEvent const&)>;

// Test-only: called by record_event with an admitted event's ticket held,
// right before ingestLogEvent queues it. It can observe the event and hold
// the handler; it cannot replace the enqueue. Empty in the keeper.
// It must not throw: the handler would then send no answer.
using BeforeEnqueueObserver = std::function<void(LogEvent const&)>;

// Samples the keeper's sealed frontier for a story and says which case gave
// it: KeeperDataStore::sealedFrontier in the keeper. Passed as a function so
// this header, and a test that runs the service, need not pull in the data
// store. A completed scan sends the value as final_below and the case as
// frontier_state, including when the match cap truncates the reply. An empty
// function yields final_below = 0 with FrontierState::NONE.
using SealedFrontierFunction = std::function<SealedFrontier(StoryId)>;

class KeeperRecordingService: public tl::provider<KeeperRecordingService>
{
public:
    // KeeperRecordingService should be created on the heap not the stack thus the constructor is private...
    static KeeperRecordingService* CreateKeeperRecordingService(tl::engine& tl_engine,
                                                                uint16_t service_provider_id,
                                                                IngestionQueue& ingestion_queue,
                                                                KeeperChunkRetentionStore& tail_store,
                                                                AdmissionWindow& admission_window,
                                                                DurableWriteFunction durable_write = {},
                                                                BeforeEnqueueObserver before_enqueue = {},
                                                                SealedFrontierFunction sealed_frontier = {})
    {
        auto* service = new KeeperRecordingService(tl_engine,
                                                   service_provider_id,
                                                   ingestion_queue,
                                                   tail_store,
                                                   admission_window,
                                                   std::move(durable_write),
                                                   std::move(before_enqueue),
                                                   std::move(sealed_frontier));
        service->legacy_ = true;
        service->registerProcedures();
        tl_engine.push_finalize_callback(service, [service] { delete service; });
        return service;
    }

    static KeeperRecordingService* CreateKeeperRecordingService(std::shared_ptr<rpc::RpcBulkOwner> const& owner,
                                                                uint16_t provider,
                                                                IngestionQueue& queue,
                                                                KeeperChunkRetentionStore& store,
                                                                AdmissionWindow& window,
                                                                DurableWriteFunction durable_write = {},
                                                                BeforeEnqueueObserver before_enqueue = {},
                                                                SealedFrontierFunction sealed_frontier = {})
    {
        if(!owner || !owner->engine || owner->provider)
            return nullptr;
        auto service = std::shared_ptr<KeeperRecordingService>(new KeeperRecordingService(*owner->engine,
                                                                                          provider,
                                                                                          queue,
                                                                                          store,
                                                                                          window,
                                                                                          std::move(durable_write),
                                                                                          std::move(before_enqueue),
                                                                                          std::move(sealed_frontier)));
        service->owner_ = owner;
        service->owned_ = true;
        owner->provider = service;
        service->registerProcedures();
        return service.get();
    }
    ~KeeperRecordingService()
    {
        LOG_DEBUG("[KeeperRecordingService] Destructor called. Cleaning up...");
        if(legacy_)
            get_engine().pop_finalize_callback(this);
    }

    void record_event(tl::request const& request, LogEvent const& log_event)
    {
        auto owner = owner_.lock();
        auto entry = owner ? owner->enterPublic() : std::optional<rpc::RpcBulkOwner::Entry>{};
        if(owned_ && !entry)
        {
            // Stopping: nothing is stored, and the client is told so, as
            // v3.4.0 did, instead of waiting out its deadline. Margo counts
            // this running handler as pending, so finalization waits for it.
            rpc::respond(request, chronolog::CL_ERR_UNKNOWN);
            return;
        }

        //  ClientId teller_id,  StoryId story_id,
        //  ChronoTick const& chrono_tick, std::string const& record)
        LOG_TRACE("[KeeperRecordingService] Recording event: storyId={}, time={}, clientId={}, index={}, record={}",
                  log_event.getStoryId(),
                  log_event.time(),
                  log_event.getClientId(),
                  log_event.index(),
                  log_event.getRecord());
        // The window decides before anything is queued, so a refused event is
        // never stored; the handler records each decision in KeeperIngestCounters,
        // and nothing is logged per event. An admitted event's ticket keeps its registration, which a
        // seal pass reads, until ingestLogEvent has queued the event on its
        // story's handle or as an orphan; it is released before the answer.
        // Under Off the check admits every event and the ticket is already
        // released. check() waits only with Argobots yields.
        int answer = chronolog::CL_SUCCESS;
        if(!log_event.fieldsBlock.empty())
        {
            // A story chunk drops an event with an empty record, and its
            // fields with it, so it is refused, as a durable write is.
            answer = log_event.getRecord().empty() ? chronolog::CL_ERR_INVALID_ARG
                                                   : checkFieldsBlock(log_event.fieldsBlock);
        }
        if(answer == chronolog::CL_SUCCESS)
        {
            Admission classification;
            auto [admission, ticket] = theAdmissionWindow.check(log_event.time(), &classification);
            theIngestionQueue.ingestCounters().recordAdmission(log_event.getStoryId(), admission, classification);
            if(admission == Admission::Admitted)
            {
                if(owner)
                    owner->writeAdmitted.store(true, std::memory_order_release);
                if(theBeforeEnqueue)
                    theBeforeEnqueue(log_event);
                theIngestionQueue.ingestLogEvent(log_event);
            }
            else
                answer = admissionStatus(admission);
        }
        rpc::respond(request, answer);
    }

    // A durable write: answered CL_SUCCESS only once the event is in the
    // keeper's WAL and its group's fdatasync returned, and ingested only then
    // (see KeeperDurableWriter). The handler's ULT yields while it waits, so
    // the RPC streams keep serving other requests, and its public entry keeps
    // a stop waiting until the answer is sent. Defined whether the WAL is on
    // or off; with it off the answer is CL_ERR_DURABILITY_UNAVAILABLE, and so
    // it is after quiescence, when nothing is stored.
    void record_event_durable(tl::request const& request,
                              ChronicleName const& chronicle,
                              StoryName const& story,
                              LogEvent const& log_event)
    {
        auto owner = owner_.lock();
        auto entry = owner ? owner->enterPublic() : std::optional<rpc::RpcBulkOwner::Entry>{};
        if(owned_ && !entry)
        {
            // Stopping: nothing is stored, so the write is refused with the
            // code that says so (v3.4.0's answer), not left unanswered, which
            // the client has to treat as CL_ERR_DURABILITY_UNKNOWN.
            rpc::respond(request, chronolog::CL_ERR_DURABILITY_UNAVAILABLE);
            return;
        }

        LOG_TRACE("[KeeperRecordingService] Recording durable event: Chronicle={}, Story={}, storyId={}, time={}, "
                  "clientId={}, index={}",
                  chronicle,
                  story,
                  log_event.getStoryId(),
                  log_event.time(),
                  log_event.getClientId(),
                  log_event.index());
        int const fields_status =
                log_event.fieldsBlock.empty() ? chronolog::CL_SUCCESS : checkFieldsBlock(log_event.fieldsBlock);
        if(fields_status != chronolog::CL_SUCCESS || !theDurableWrite)
        {
            int const answer =
                    fields_status != chronolog::CL_SUCCESS ? fields_status : chronolog::CL_ERR_DURABILITY_UNAVAILABLE;
            rpc::respond(request, answer);
            return;
        }
        if(owner)
            owner->writeAdmitted.store(true, std::memory_order_release);
        // A client that gave up on its attempt cannot be answered; the event
        // is durable either way, and a retry finds it.
        rpc::respond(request, theDurableWrite(chronicle, story, log_event));
    }

    // Tail-read phase 1: return this keeper's most recent (up to n) event
    // sequences for the story (cheap keys only, no payload).
    void tail_get_sequences(tl::request const& request, StoryId const& story_id, uint64_t n)
    {
        auto owner = owner_.lock();
        auto entry = owner ? owner->enterPublic() : std::optional<rpc::RpcBulkOwner::Entry>{};
        if(owned_ && !entry)
            return; // No mutation or fabricated empty reply after quiescence.

        rpc::respond(request, theTailStore.getTailSequences(story_id, (std::size_t)n));
    }

    // Tail-read phase 2: return the payloads this keeper holds for the requested
    // event sequences (the globally-selected last-N, after client-side merge).
    void tail_get_events(tl::request const& request, StoryId const& story_id, std::vector<EventSequence> const& seqs)
    {
        auto owner = owner_.lock();
        auto entry = owner ? owner->enterPublic() : std::optional<rpc::RpcBulkOwner::Entry>{};
        if(owned_ && !entry)
            return; // No mutation or fabricated empty reply after quiescence.

        rpc::respond(request, theTailStore.getTailEvents(story_id, seqs));
    }

    // Replay hot fetch: every retained event in [start, end) plus this
    // keeper's hot floor, last-seen persisted watermark, and sealed frontier
    // with its state. start_after, when it names an event, keeps only events
    // strictly after that event in EventSequence order. A position with no
    // identity leaves the range as it is. Replays send no identity and set
    // include_open to request open events when live_tail_read is enabled.
    // The player fans this out over the story's keeper roster and splits the
    // replay with splitHotRange.
    void story_range_fetch(tl::request const& request,
                           StoryId const& story_id,
                           uint64_t start_time,
                           uint64_t end_time,
                           uint64_t max_events,
                           TailPosition const& start_after,
                           bool include_open,
                           EventPredicate const& predicate,
                           uint64_t scan_ms)
    {
        auto const started = std::chrono::steady_clock::now();
        auto owner = owner_.lock();
        auto entry = owner ? owner->enterPublic() : std::optional<rpc::RpcBulkOwner::Entry>{};
        if(owned_ && !entry)
            return; // No mutation or fabricated empty reply after quiescence.

        // An invalid predicate or an expired scan makes no claim. The last
        // match cannot bound an unfinished scan of open and retained events
        // because the two sets are scanned separately.
        HotRangeResponse response;
        response.truncated = true;
        if(predicate.validate() == CL_SUCCESS)
        {
            // Sample the sealed frontier before the scan. A later sample
            // could claim a chunk sealed after the scan passed its range.
            SealedFrontier const frontier = theSealedFrontier ? theSealedFrontier(story_id) : SealedFrontier{};
            auto fetched = theTailStore.fetchRange(story_id,
                                                   start_time,
                                                   end_time,
                                                   (std::size_t)max_events,
                                                   start_after,
                                                   include_open,
                                                   predicate,
                                                   FilteredRangeBudget{started, scan_ms});
            if(fetched)
            {
                response = std::move(*fetched);
                response.final_below = frontier.value;
                response.frontier_state = frontier.state;
            }
        }
        std::string const start_identity =
                start_after.has_id ? to_string(eventOrderPoint(start_after)) : std::string("none");
        LOG_DEBUG("[KeeperRecordingService] story_range_fetch StoryId={} {}-{} start_after={} include_open={} "
                  "-> {} confirmed, {} unconfirmed, "
                  "hot_floor={}, known_W={}, truncated={}, final_below={}, frontier_state={}",
                  story_id,
                  start_time,
                  end_time,
                  start_identity,
                  include_open,
                  response.events.size(),
                  response.unconfirmed_events.size(),
                  response.hot_floor,
                  response.known_W,
                  response.truncated,
                  response.final_below,
                  frontierStateName(response.frontier_state));
        rpc::respond(request, response);
    }

private:
    KeeperRecordingService(tl::engine& tl_engine,
                           uint16_t service_provider_id,
                           IngestionQueue& ingestion_queue,
                           KeeperChunkRetentionStore& tail_store,
                           AdmissionWindow& admission_window,
                           DurableWriteFunction durable_write,
                           BeforeEnqueueObserver before_enqueue,
                           SealedFrontierFunction sealed_frontier)
        : tl::provider<KeeperRecordingService>(tl_engine, service_provider_id)
        , theIngestionQueue(ingestion_queue)
        , theTailStore(tail_store)
        , theAdmissionWindow(admission_window)
        , theDurableWrite(std::move(durable_write))
        , theBeforeEnqueue(std::move(before_enqueue))
        , theSealedFrontier(std::move(sealed_frontier))
    {}
    void registerProcedures()
    {
        define("record_event", &KeeperRecordingService::record_event, tl::ignore_return_value());
        define("record_event_durable", &KeeperRecordingService::record_event_durable, tl::ignore_return_value());
        define("tail_get_sequences", &KeeperRecordingService::tail_get_sequences);
        define("tail_get_events", &KeeperRecordingService::tail_get_events);
        define("story_range_fetch", &KeeperRecordingService::story_range_fetch);
    }

    KeeperRecordingService(KeeperRecordingService const&) = delete;

    KeeperRecordingService& operator=(KeeperRecordingService const&) = delete;

    bool legacy_ = false, owned_ = false;
    std::weak_ptr<rpc::RpcBulkOwner> owner_;
    IngestionQueue& theIngestionQueue;
    KeeperChunkRetentionStore& theTailStore;
    // The keeper's one admission window, owned by the caller (KeeperData in
    // the keeper), which keeps it until every handler and ticket is gone.
    AdmissionWindow& theAdmissionWindow;
    DurableWriteFunction theDurableWrite;
    // Set only at construction, before the procedures are registered.
    BeforeEnqueueObserver const theBeforeEnqueue;
    SealedFrontierFunction const theSealedFrontier;
};

} // namespace chronolog

#endif
