#ifndef CHRONOLOG_VISOR_CATALOG_STORE_H
#define CHRONOLOG_VISOR_CATALOG_STORE_H

#include <StoryIncarnation.h>

#include <chrono>
#include <string>
#include <unordered_set>
#include <vector>

#include <city.h>

#include "KeeperIdCard.h"
#include "ServiceId.h"
#include "StoryIdOf.h"
#include "TaskClaim.h"
#include "chronolog_types.h"

namespace chronolog
{

// The destroy_pending flag of a story or chronicle, stored as its integer
// value.
enum class DestroyPending : int
{
    None = 0,
    // The destroy was sent and a registered grapher has not confirmed it.
    // #750's marker: load seeds the in-memory marker from this state only.
    Unconfirmed = 1,
    // Every registered grapher confirmed; only pending_destroys rows for
    // groups that were not registered remain. Not sent again at load.
    Confirmed = 2,
};

struct CatalogStory
{
    StoryId id;
    std::string chronicle;
    std::string story;
    DestroyPending destroyPending = DestroyPending::None;
    StoryIncarnation incarnation = {};
};

struct CatalogChronicle
{
    ChronicleId id;
    std::string name;
    DestroyPending destroyPending = DestroyPending::None;
};

struct CatalogDestroyConfirmation
{
    int status;
    // Meaningful on success. If no rows remain, the caller deletes the name.
    bool hasPendingRows = false;
};

// What deletePendingDestroy deleted besides the row.
enum class PendingDestroyDeleted
{
    Row,
    Story,
    StoryAndChronicle,
};

// One client's hold on one story, on the recording group the story was
// started on. Only the lease length is stored, not its deadline.
struct CatalogAcquisition
{
    StoryId story;
    ClientId client;
    RecordingGroupId group;
    uint32_t lease_secs;
};

// The story's keepers and player as fixed by the first acquire or kept by a
// settle.
struct CatalogRecording
{
    StoryId story;
    RecordingGroupId group;
    std::vector<KeeperIdCard> keepers;
    ServiceId player;
};

struct CatalogClient
{
    ClientId client;
    // The lease the client's Connect was answered with; 0 when not stored.
    uint32_t lease_secs = 0;
};

// A destroy that the grapher of `group` has not reported finished. Written
// only for groups that had no registered grapher when the destroy started.
struct CatalogPendingDestroy
{
    StoryId story;
    std::string chronicle;
    std::string story_name;
    RecordingGroupId group;
};

// One stop owed to one process, named by group, role and service endpoint,
// not by admin client.
struct CatalogPendingStop
{
    StoryId story;
    RecordingGroupId group;
    int role;
    std::string endpoint;
};

// The rows of `stops` whose story is one of `stories`, in the order of
// `stops`. One pass over each list: a client that held many stories gives
// many of both, and checking every stop for every story grew with their
// product.
inline std::vector<CatalogPendingStop> stopsOfStories(std::vector<StoryId> const& stories,
                                                      std::vector<CatalogPendingStop> const& stops)
{
    std::unordered_set<StoryId> const wanted(stories.begin(), stories.end());
    std::vector<CatalogPendingStop> rows;
    for(auto const& stop: stops)
        if(wanted.count(stop.story) != 0)
            rows.push_back(stop);
    return rows;
}

// Each vector is in unsigned key order: by id, by (story, client) for
// acquisitions, by (story, group) for pending destroys and by (story, group,
// role, endpoint) for pending stops.
struct CatalogSnapshot
{
    std::vector<CatalogChronicle> chronicles;
    std::vector<CatalogStory> stories;
    std::vector<CatalogAcquisition> acquisitions;
    std::vector<CatalogRecording> recordings;
    std::vector<CatalogClient> clients;
    std::vector<RecordingGroupId> recording_groups;
    std::vector<CatalogPendingDestroy> pending_destroys;
    std::vector<CatalogPendingStop> pending_stops;
};

// The visor's persistent list of chronicles and stories. Every mutating call
// commits before it returns. A non-OK status means nothing changed.
//
// Status codes, the same for every implementation:
//   insertChronicle: CL_ERR_INVALID_ARG when the id is not catalogChronicleIdOf
//                    the name, CL_ERR_CHRONICLE_EXISTS for an id or name already
//                    stored;
//   insertStory:     CL_ERR_INVALID_ARG when the id is not storyIdOf the names
//                    or the chronicle id is not catalogChronicleIdOf the
//                    chronicle's name, CL_ERR_STORY_EXISTS for an id or
//                    (chronicle, name) already stored, CL_ERR_NOT_EXIST when the
//                    chronicle is not stored;
//   deleteStory, deleteChronicle: CL_ERR_ACQUIRED while a story to delete
//                    has an acquisition, CL_ERR_DESTROY_PENDING while it has a
//                    pending destroy; deletePendingDestroy also answers
//                    CL_ERR_ACQUIRED, and changes nothing, when it would
//                    delete a story that has an acquisition;
//   insertAcquisition: CL_ERR_NOT_EXIST when the story or the client is not
//                    stored, CL_ERR_ACQUIRED for a (story, client) already
//                    stored;
//   insertClient:    CL_ERR_INVALID_ARG for a client already stored, as
//                    ClientRegistryManager answers a duplicate;
//   destroy*Pending: CL_ERR_INVALID_ARG when the story id is not storyIdOf
//                    the names or a group is not stored;
//   forgetRecordingGroup: CL_ERR_NOT_EXIST when the group is not stored and
//                    no row names it;
//   upsertRecording: CL_ERR_NOT_ACQUIRED when the story has no acquisition;
//   delete*, set*, upsertRecording: CL_ERR_NOT_EXIST when the row, or the
//                    story it belongs to, is not stored;
//   task claims:     CL_ERR_INVALID_ARG for invalid input, CL_ERR_NOT_EXIST for
//                    a missing chronicle or an unknown number on extend,
//                    finish or release (or no current claim on takeover);
//   claimTask, takeOverTask: CL_ERR_DESTROY_PENDING for a pending chronicle;
//                    CL_ERR_TASK_CLAIM_LOST for a delayed request that would
//                    create another number, or a takeover whose number differs;
//   claimTask:       CL_ERR_TASK_CLAIM_HELD for a live task claim with a
//                    different request id;
//   claimTask, extendTaskClaim, releaseTaskClaim: CL_ERR_TASK_DONE or
//                    CL_ERR_TASK_FAILED_BEFORE for a finished task, unless
//                    claimTask names that claim number in after;
//   extendTaskClaim, finishTaskClaim, releaseTaskClaim: CL_ERR_TASK_CLAIM_LOST
//                    for an older number, and on extend or finish after release;
//   open, load:      CL_ERR_INVALID_CONF with the reason logged;
//   any other failure, such as a failed commit: CL_ERR_UNKNOWN.
//
// When a call gives a new number or repeats a live request, its reply includes
// previous if there is a preceding claim for the task. The reply sets own
// only with CL_ERR_TASK_CLAIM_HELD and a matching holder.
class VisorCatalogStore
{
public:
    virtual ~VisorCatalogStore() = default;
    virtual int open() = 0;
    // Refuses the whole catalog when a stored id does not match its names, a
    // story's chronicle is not stored, an acquisition, recording or pending
    // destroy names a story or client that is not stored, or a recording's
    // story has no acquisition. On any failure out is left empty.
    virtual int load(CatalogSnapshot& out) = 0;
    virtual int insertChronicle(ChronicleId, std::string const& name) = 0;
    virtual int storyIncarnation(StoryId, StoryIncarnation&) = 0;
    virtual int insertStory(StoryId, ChronicleId, std::string const& chronicle, std::string const& story) = 0;
    // Deletes the story and its recording.
    virtual int deleteStory(StoryId) = 0;
    // Deletes the chronicle and its stories and their recordings in one
    // transaction.
    virtual int deleteChronicle(ChronicleId) = 0;
    // true sets DestroyPending::Unconfirmed: the destroy was sent to the
    // graphers and not every one confirmed it. false sets None. Cleared by
    // the delete.
    virtual int setStoryDestroyPending(StoryId, bool) = 0;
    virtual int setChronicleDestroyPending(ChronicleId, bool) = 0;
    // Every registered grapher confirmed the destroy: moves the flag to
    // DestroyPending::Confirmed, in the same statement that checks pending
    // rows remain, the story's own rows, or for a chronicle
    // the rows of any of its stories. When none remains, for example because
    // a grapher's report deleted the last one while the flag was still
    // Unconfirmed, the flag is left as it was and the call succeeds with
    // hasPendingRows false. The caller then deletes the name directly.
    // Confirmed therefore always has rows left for the last of them to finish
    // the destroy. setChronicleDestroyConfirmed also sets the chronicle's
    // stories that are Unconfirmed to None in the same transaction: the
    // confirmed chronicle destroy covers them, as #750 erases the placeholders
    // of the stories a confirmed chronicle destroy covered. CL_ERR_NOT_EXIST
    // when the row is not stored or its flag is None.
    virtual CatalogDestroyConfirmation setDestroyConfirmed(StoryId) = 0;
    virtual CatalogDestroyConfirmation setChronicleDestroyConfirmed(ChronicleId) = 0;

    virtual int insertAcquisition(CatalogAcquisition const&) = 0;
    // The three calls below delete acquisitions. For each story whose last
    // acquisition they delete, they delete its recording and
    // insert the rows of `stops` that name that story, all in one
    // transaction; stops of a story that is still held are not written.
    virtual int deleteAcquisition(StoryId, ClientId, std::vector<CatalogPendingStop> const& stops = {}) = 0;
    // Deletes every acquisition of the client. CL_SUCCESS also when it held
    // none.
    virtual int deleteAcquisitionsOfClient(ClientId, std::vector<CatalogPendingStop> const& stops = {}) = 0;
    // A no-op when the group is already stored.
    virtual int insertRecordingGroup(RecordingGroupId) = 0;
    // Writes the story's roster, replacing a stored one. Only a held story
    // has one: CL_ERR_NOT_ACQUIRED when the story has no acquisition.
    virtual int upsertRecording(CatalogRecording const&) = 0;
    virtual int deleteRecording(StoryId) = 0;
    // At Connect, with the lease the client is answered with.
    virtual int insertClient(ClientId, uint32_t lease_secs = 0) = 0;
    // At Disconnect: the client and its acquisitions, in one transaction.
    virtual int deleteClient(ClientId, std::vector<CatalogPendingStop> const& stops = {}) = 0;
    // In one transaction. A stop already stored is kept as it is.
    virtual int insertPendingStops(std::vector<CatalogPendingStop> const&) = 0;
    virtual int deletePendingStop(StoryId, RecordingGroupId, int role, std::string const& endpoint) = 0;
    // Inserts one pending row for each group given, the known groups that are
    // NOT registered when the destroy starts, in the same transaction that
    // sets the destroy_pending flag to Unconfirmed (#750's marker).
    // A registered grapher's reply counts as confirmation, as in #750; it
    // gets no row. A row already stored is kept.
    virtual int destroyStoryPending(StoryId,
                                    std::string const& chronicle,
                                    std::string const& story,
                                    std::vector<RecordingGroupId> const& unregisteredGroups) = 0;
    // The same for every story of the chronicle, setting the chronicle's
    // flag. A story of the chronicle whose own flag is Unconfirmed is set to
    // None in the same transaction: the chronicle's destroy covers it, as
    // #750's chronicle destroy clears the story markers it covers, so the
    // chronicle's flag decides when it is deleted. A story at Confirmed keeps
    // its flag. A story destroyed after this call gets its own flag, which
    // setChronicleDestroyConfirmed clears in turn; one destroyed after that
    // keeps it.
    virtual int destroyChroniclePending(ChronicleId, std::vector<RecordingGroupId> const& unregisteredGroups) = 0;
    // Deletes the row. When it was the last for the story and the story's
    // destroy is Confirmed (its own flag is Confirmed, or its own flag is None
    // and its chronicle's is Confirmed; a story whose own flag is Unconfirmed
    // is never deleted here), it also deletes the story's catalog row in the
    // same transaction. When the chronicle is Confirmed and none of its other
    // stories has a pending row or an Unconfirmed flag, the chronicle goes
    // too, with its remaining stories, which have no rows left and are
    // covered by the chronicle's destroy. While the destroy is Unconfirmed
    // only the row goes, and #750's resend finishes the destroy.
    // A Confirmed chronicle whose other stories still have rows stays
    // until the last of them goes. Only a story with pending rows or a flag
    // can still hold its name, so a later create of the name (the same hash
    // id) cannot meet a late report. *deleted, when not null, says what went:
    // StoryAndChronicle means the chronicle and every story it had.
    virtual int deletePendingDestroy(StoryId, RecordingGroupId, PendingDestroyDeleted* deleted) = 0;
    // Deletes the group and its pending destroys and pending stops in one
    // transaction. A story whose last pending row this drops is deleted under
    // the rule of deletePendingDestroy, with its chronicle when that rule
    // takes the chronicle. When a story it would delete that way is held, it
    // answers CL_ERR_ACQUIRED and changes nothing, as deletePendingDestroy
    // does. A story whose destroy is still Unconfirmed, held or not, loses
    // only its rows and keeps its catalog row and flag, so #750's path
    // destroys it on its next destroy, create or acquire.
    virtual int forgetRecordingGroup(RecordingGroupId) = 0;

    virtual TaskClaimReply claimTask(TaskClaimRequest const&, uint64_t now) = 0;
    virtual TaskClaimReply extendTaskClaim(std::string const& chronicle,
                                           std::string const& task,
                                           uint64_t number,
                                           uint64_t seconds,
                                           std::optional<std::string> const& note,
                                           uint64_t now) = 0;
    virtual TaskClaimReply finishTaskClaim(std::string const& chronicle,
                                           std::string const& task,
                                           uint64_t number,
                                           TaskClaimState outcome,
                                           std::optional<EventId> const& result,
                                           std::optional<std::string> const& note,
                                           uint64_t now) = 0;
    virtual TaskClaimReply
    releaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number, uint64_t now) = 0;
    virtual TaskClaimReply takeOverTask(TaskClaimRequest const&, uint64_t now) = 0;
    virtual TaskClaimList listTaskClaims(TaskClaimQuery const&, uint64_t now) = 0;
};

// The last claim number a new catalog counts as given: the Unix time in
// microseconds. A claim in a catalog on disk takes longer than that, so its
// numbers stay behind the clock, and a later catalog starts above all of them
// unless the clock was set back. The catalog in memory, which tests use, can
// give numbers faster than the clock for a short time.
inline uint64_t initialClaimNumber()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
}

// Ids are the name hashes, as ChronicleMetaDirectory computes them.
inline ChronicleId catalogChronicleIdOf(std::string const& name) { return CityHash64(name.c_str(), name.length()); }

inline bool catalogIdsMatch(CatalogChronicle const& chronicle)
{
    return chronicle.id == catalogChronicleIdOf(chronicle.name);
}

inline bool catalogIdsMatch(CatalogStory const& story) { return story.id == storyIdOf(story.chronicle, story.story); }

// A story to insert under the chronicle with id chronicle_id.
inline bool catalogIdsMatch(ChronicleId chronicle_id, CatalogStory const& story)
{
    return chronicle_id == catalogChronicleIdOf(story.chronicle) && catalogIdsMatch(story);
}

} // namespace chronolog

#endif // CHRONOLOG_VISOR_CATALOG_STORE_H
