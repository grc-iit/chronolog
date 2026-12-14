#ifndef KEEPER_DURABLE_WRITER_H
#define KEEPER_DURABLE_WRITER_H

#include <atomic>
#include <cstdint>

#include <chronolog_types.h>

namespace chronolog
{

class AdmissionWindow;
class DurableLog;
class IngestionQueue;
class KeeperChunkRetentionStore;
class KeeperDataStore;

// The keeper side of a durable write (record_event_durable). The event is
// ingested only after the WAL synced it, and a refusal ingests nothing, so a
// durable request is never downgraded to an accepted one.
//
// The checks run in this order:
//   1. no WAL (log is nullptr): CL_ERR_DURABILITY_UNAVAILABLE;
//   2. the event's story id is not storyIdOf(chronicle, story):
//      CL_ERR_INVALID_ARG. The WAL keeps the names and recovery recomputes
//      the id from them, so the event would be recovered under another id;
//   3. the event's identity is claimed in the WAL (claimDurable): a durable
//      and pending event gets CL_SUCCESS without a write or an ingest, and an
//      attempt that holds a claim, is queued or is being synced gives its own
//      result, so a retry is never refused by a later check while its first
//      attempt is on disk or on its way there. Otherwise this request now
//      holds the identity: every later check that refuses it releases the
//      claim with its code, which answers the attempts that joined it too;
//   4. an empty record: CL_ERR_INVALID_ARG (the pipeline would drop it after a
//      durable answer);
//   5. the WAL failed or stopped: CL_ERR_DURABILITY_UNAVAILABLE. Before the
//      window, because a failed WAL may still hold on disk an earlier attempt
//      it no longer knows, so a retry to it is never answered
//      CL_ERR_EVENT_TOO_LATE;
//   6. the admission window: CL_ERR_EVENT_TOO_LATE below the floor,
//      CL_ERR_EVENT_TOO_EARLY beyond the early bound. An admitted event keeps
//      the window's registration until it is queued (step 9), after the WAL
//      sync, whether or not the client still waits; the attempts that joined
//      the claim take none;
//   7. the WAL's file system below the reserve (read with step 5):
//      CL_ERR_DURABILITY_FULL; the retention store holds more than
//      durable_cap_bytes of chunks the grapher has not confirmed:
//      CL_ERR_DURABILITY_FULL, until it holds no more than three quarters of
//      the cap, so the answer does not flip on every chunk at the limit;
//   8. a story with no ingestion handle gets a pipeline (ensureStoryPipeline,
//      which keeps the store's drop mark); when none can be started:
//      CL_ERR_DURABILITY_UNAVAILABLE;
//   9. the WAL appends the event under the claim and waits for its group's
//      sync; only on CL_SUCCESS is the event ingested, and then the window's
//      registration is released.
//
// Because the claim is taken before the window check and held until the
// record is queued, two attempts with one identity never both reach the
// window while either can still store the event: a retry either joins the
// attempt ahead of it and gets its answer, or is checked after that attempt
// ended, against a floor at least as high. So CL_ERR_EVENT_TOO_LATE means no
// attempt with that identity stored the event or will store it, as long as
// the WAL still holds every attempt that stored it: once the event's chunk
// is confirmed the WAL forgets it, and a retry after that can be refused.
//
// Waiting for the WAL (the claim's wait for an attempt with the identity, and
// the group commit) is on a tl::eventual, so the RPC handler's ULT yields its
// stream. The window check takes no lock; when its registration slots are all
// taken it yields. The other steps take std::mutex locks and block the
// stream's OS thread while they wait: the WAL's and the retention store's
// locks are held only for short updates, and the ingestion queue's handle map
// is shared. Only a story with no ingestion handle takes the data store's
// mutex, which the collector holds for a whole tick; that happens once per
// story after a keeper restart, until a visor start or the first durable write
// creates the pipeline.
class KeeperDurableWriter
{
public:
    KeeperDurableWriter(DurableLog* log /* nullptr: WAL off */,
                        IngestionQueue& ingestion_queue,
                        KeeperChunkRetentionStore& tail_store,
                        KeeperDataStore& data_store,
                        AdmissionWindow& admission_window, // outlives the writer
                        uint64_t durable_cap_bytes);

    int write(ChronicleName const&, StoryName const&, LogEvent const&);

private:
    KeeperDurableWriter(KeeperDurableWriter const&) = delete;
    KeeperDurableWriter& operator=(KeeperDurableWriter const&) = delete;

    DurableLog* theLog;
    IngestionQueue& theIngestionQueue;
    KeeperChunkRetentionStore& theTailStore;
    KeeperDataStore& theDataStore;
    AdmissionWindow& theAdmissionWindow;
    uint64_t durableCapBytes;
    uint64_t durableResumeBytes; // three quarters of durableCapBytes
    std::atomic<bool> overCap{false};
};

} // namespace chronolog

#endif
