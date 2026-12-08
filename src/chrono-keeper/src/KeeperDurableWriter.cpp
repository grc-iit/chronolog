#include <optional>

#include <AdmissionWindow.h>
#include <chronolog_errcode.h>
#include <chrono_monitor.h>
#include <IngestionQueue.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperDataStore.h>
#include <KeeperDurableWriter.h>
#include <KeeperWal.h>
#include <StoryIdOf.h>

namespace chl = chronolog;

chronolog::KeeperDurableWriter::KeeperDurableWriter(DurableLog* log,
                                                    IngestionQueue& ingestion_queue,
                                                    KeeperChunkRetentionStore& tail_store,
                                                    KeeperDataStore& data_store,
                                                    AdmissionWindow& admission_window,
                                                    uint64_t durable_cap_bytes)
    : theLog(log)
    , theIngestionQueue(ingestion_queue)
    , theTailStore(tail_store)
    , theDataStore(data_store)
    , theAdmissionWindow(admission_window)
    , durableCapBytes(durable_cap_bytes)
    , durableResumeBytes(durable_cap_bytes / 4 * 3)
{}

int chronolog::KeeperDurableWriter::write(ChronicleName const& chronicle, StoryName const& story, LogEvent const& event)
{
    if(theLog == nullptr)
    {
        return chl::CL_ERR_DURABILITY_UNAVAILABLE;
    }

    StoryId const story_id = event.getStoryId();

    // The WAL keeps the names and recovery recomputes the id from them, so an
    // event under another id would be acknowledged under one id and recovered
    // under another.
    StoryId const named_id = storyIdOf(chronicle, story);
    if(story_id != named_id)
    {
        LOG_ERROR("[KeeperDurableWriter] StoryId={} refused: Chronicle={}, Story={} have StoryId={}",
                  story_id,
                  chronicle,
                  story,
                  named_id);
        return chl::CL_ERR_INVALID_ARG;
    }

    EventSequence const identity{event.time(), event.getClientId(), event.index()};

    // A retry is answered by its first attempt before anything may refuse it:
    // that attempt was ingested by its own request once its group synced.
    // Otherwise this request holds the identity from here, and every refusal
    // below releases it with its code.
    DurableClaim claim;
    std::optional<int> const earlier = theLog->claimDurable(story_id, identity, claim);
    if(earlier.has_value())
    {
        LOG_DEBUG("[KeeperDurableWriter] StoryId={} event {}:{}:{} answered from the WAL: {}",
                  story_id,
                  event.time(),
                  event.getClientId(),
                  event.index(),
                  *earlier);
        return *earlier;
    }
    auto refuse = [&claim](int status)
    {
        claim.release(status);
        return status;
    };

    if(event.getRecord().empty())
    {
        return refuse(chl::CL_ERR_INVALID_ARG);
    }

    // A failed or stopped WAL answers before the window: when a group's sync
    // and erase both failed, the WAL forgot the group's identities while an
    // earlier attempt's record may still be on disk, so a retry must get
    // CL_ERR_DURABILITY_UNAVAILABLE, as without the window, and never
    // CL_ERR_EVENT_TOO_LATE. A WAL below its free-space reserve is refused
    // after the window, so a late event is still answered as late.
    WalAdmit const wal_admit = theLog->admit();
    if(wal_admit == WalAdmit::Unavailable)
    {
        return refuse(chl::CL_ERR_DURABILITY_UNAVAILABLE);
    }

    // Checked after the claim, so a retry that comes while this request goes
    // on to store the event joins it instead of being refused here. The
    // registration is held until the event is queued below.
    Admission classification;
    auto [admission, registration] = theAdmissionWindow.check(event.time(), &classification);
    // Count admission to the window even if a later capacity check returns DURABILITY_FULL.
    theIngestionQueue.ingestCounters().recordAdmission(story_id, admission, classification);
    switch(admission)
    {
        case Admission::Admitted:
            break;
        case Admission::TooLate:
            return refuse(chl::CL_ERR_EVENT_TOO_LATE);
        case Admission::TooEarly:
            return refuse(chl::CL_ERR_EVENT_TOO_EARLY);
    }

    if(wal_admit == WalAdmit::Full)
    {
        return refuse(chl::CL_ERR_DURABILITY_FULL);
    }

    // Only chunks the grapher has not confirmed count: a confirmed chunk the
    // tail index still holds is freed without the grapher.
    std::size_t const unconfirmed = theTailStore.unconfirmedByteCount();
    if(unconfirmed > durableCapBytes)
    {
        if(!overCap.exchange(true))
        {
            LOG_WARNING("[KeeperDurableWriter] Refusing durable writes: the retention store holds {} bytes the grapher "
                        "has not confirmed, above durable_cap_mb ({} bytes). They are admitted again at {} bytes",
                        unconfirmed,
                        durableCapBytes,
                        durableResumeBytes);
        }
        return refuse(chl::CL_ERR_DURABILITY_FULL);
    }
    if(overCap.load())
    {
        if(unconfirmed > durableResumeBytes)
        {
            LOG_DEBUG("[KeeperDurableWriter] StoryId={} refused: {} unconfirmed bytes, above the resume level of {}",
                      story_id,
                      unconfirmed,
                      durableResumeBytes);
            return refuse(chl::CL_ERR_DURABILITY_FULL);
        }
        if(overCap.exchange(false))
        {
            LOG_INFO("[KeeperDurableWriter] Admitting durable writes again: {} unconfirmed bytes, at most {}",
                     unconfirmed,
                     durableResumeBytes);
        }
    }

    // Only a story without an ingestion handle goes to the data store, whose
    // mutex the collector holds for a whole tick; a recorded story's write
    // never waits on it.
    if(!theIngestionQueue.hasStoryIngestionHandle(story_id))
    {
        int const pipeline_status = theDataStore.ensureStoryPipeline(chronicle, story, story_id);
        if(pipeline_status != chl::CL_SUCCESS)
        {
            // nothing was stored, so the request may be sent again
            LOG_ERROR("[KeeperDurableWriter] StoryId={} refused: no pipeline could be started for Chronicle={}, "
                      "Story={} (error {})",
                      story_id,
                      chronicle,
                      story,
                      pipeline_status);
            return refuse(chl::CL_ERR_DURABILITY_UNAVAILABLE);
        }
    }

    // Every other attempt with this identity joined the claim, so this request
    // is the only one to queue the record and to ingest the event: copies in
    // two chunks would be shipped twice.
    int const status = theLog->appendClaimed(chronicle, story, event, claim);
    if(status != chl::CL_SUCCESS)
    {
        return status;
    }
    theIngestionQueue.ingestLogEvent(event);
    // the window's registration is released here, after the enqueue
    return chl::CL_SUCCESS;
}
