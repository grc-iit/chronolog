#ifndef CHRONOLOG_SQLITE_CATALOG_STORE_H
#define CHRONOLOG_SQLITE_CATALOG_STORE_H

#include <mutex>
#include <string>

#include "VisorCatalogStore.h"

struct sqlite3;

namespace chronolog
{

namespace task_claim_rules
{
struct Update;
}

// The visor's catalog in one SQLite database on a disk local to the visor's
// node. One connection, opened by open() and used under one mutex. The
// connection holds an exclusive lock on the file, so a second store on the
// same file fails to open it.
class SqliteCatalogStore: public VisorCatalogStore
{
public:
    static constexpr int SCHEMA_VERSION = 3;
    static constexpr int DEFAULT_BUSY_TIMEOUT_MS = 5000;

    // busy_timeout_ms: how long a statement waits for a lock held elsewhere.
    explicit SqliteCatalogStore(std::string path, int busy_timeout_ms = DEFAULT_BUSY_TIMEOUT_MS);
    ~SqliteCatalogStore() override;

    SqliteCatalogStore(SqliteCatalogStore const&) = delete;
    SqliteCatalogStore& operator=(SqliteCatalogStore const&) = delete;

    int open() override;
    // Closes the connection, which releases the file's lock. Later calls fail
    // with CL_ERR_UNKNOWN until the next open().
    void close();
    int load(CatalogSnapshot& out) override;
    int insertChronicle(ChronicleId, std::string const& name) override;
    int storyIncarnation(StoryId, StoryIncarnation&) override;
    int insertStory(StoryId, ChronicleId, std::string const& chronicle, std::string const& story) override;
    int deleteStory(StoryId) override;
    int deleteChronicle(ChronicleId) override;
    int setStoryDestroyPending(StoryId, bool) override;
    int setChronicleDestroyPending(ChronicleId, bool) override;
    int insertAcquisition(CatalogAcquisition const&) override;
    int deleteAcquisition(StoryId, ClientId, std::vector<CatalogPendingStop> const& stops = {}) override;
    int deleteAcquisitionsOfClient(ClientId, std::vector<CatalogPendingStop> const& stops = {}) override;
    int insertRecordingGroup(RecordingGroupId) override;
    int upsertRecording(CatalogRecording const&) override;
    int deleteRecording(StoryId) override;
    int insertClient(ClientId, uint32_t lease_secs = 0) override;
    int deleteClient(ClientId, std::vector<CatalogPendingStop> const& stops = {}) override;
    int insertPendingStops(std::vector<CatalogPendingStop> const&) override;
    int deletePendingStop(StoryId, RecordingGroupId, int role, std::string const& endpoint) override;
    int destroyStoryPending(StoryId,
                            std::string const& chronicle,
                            std::string const& story,
                            std::vector<RecordingGroupId> const& unregisteredGroups) override;
    int destroyChroniclePending(ChronicleId, std::vector<RecordingGroupId> const& unregisteredGroups) override;
    CatalogDestroyConfirmation setDestroyConfirmed(StoryId) override;
    CatalogDestroyConfirmation setChronicleDestroyConfirmed(ChronicleId) override;
    int deletePendingDestroy(StoryId, RecordingGroupId, PendingDestroyDeleted* deleted) override;
    int forgetRecordingGroup(RecordingGroupId) override;

    TaskClaimReply claimTask(TaskClaimRequest const&, uint64_t now) override;
    TaskClaimReply extendTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   uint64_t seconds,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override;
    TaskClaimReply finishTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   TaskClaimState outcome,
                                   std::optional<EventId> const& result,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override;
    TaskClaimReply
    releaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number, uint64_t now) override;
    TaskClaimReply takeOverTask(TaskClaimRequest const&, uint64_t now) override;
    TaskClaimList listTaskClaims(TaskClaimQuery const&, uint64_t now) override;

    // Runs "PRAGMA <name>" on the store's connection and returns its first
    // column as text, or an empty string on error. For tests and logging.
    std::string pragmaValue(std::string const& name);

private:
    int openLocked();
    TaskClaimReply startTaskClaim(TaskClaimRequest const&, uint64_t now, bool takeover);
    TaskClaimReply changeTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   task_claim_rules::Update const&,
                                   uint64_t now);
    int setDestroyPending(char const* sql, uint64_t id, int state);
    // Runs update_sql, which sets ?2 on row ?1 only when it is flagged and
    // pending rows remain, and then covered_sql, when not null, on ?1 in the
    // same transaction. When update_sql changed nothing, flagged_sql (one
    // row, whether ?1 is flagged) distinguishes a missing flag from a
    // confirmed destroy with no pending rows.
    CatalogDestroyConfirmation
    moveToConfirmed(char const* update_sql, char const* flagged_sql, char const* covered_sql, uint64_t id);
    // After a pending row of the story went, inside the caller's transaction:
    // when none is left and the story's destroy is Confirmed, deletes the
    // story. When its chronicle is Confirmed and no other story of it has a
    // pending row or an Unconfirmed flag, deletes the chronicle and its
    // remaining stories too. CL_ERR_ACQUIRED, having deleted nothing, when a
    // story it would delete is held.
    int finishDestroyLocked(StoryId, PendingDestroyDeleted& deleted);
    // CL_ERR_ACQUIRED or CL_ERR_DESTROY_PENDING when a story in
    // `story_ids` (SQL for an IN list, with the id bound as ?1) must not be
    // deleted, CL_ERR_UNKNOWN when the check fails, CL_SUCCESS otherwise.
    int deleteBlockedLocked(char const* story_ids, uint64_t id);
    // Deletes the client's acquisitions and the recording of each story it
    // was the last holder of, and inserts those stories' stops, inside the
    // caller's transaction.
    bool deleteAcquisitionsOfClientLocked(ClientId, std::vector<CatalogPendingStop> const& stops);
    // For each story that no longer has an acquisition: deletes its recording
    // and inserts its stops from `stops`. Inside the caller's transaction.
    bool releaseUnheldLocked(std::vector<StoryId> const& stories, std::vector<CatalogPendingStop> const& stops);
    bool insertPendingStopsLocked(std::vector<CatalogPendingStop> const& rows);
    // Inserts the pending destroy rows the select (one bound id) yields for
    // each group, inside the caller's transaction.
    int insertPendingDestroysLocked(char const* select, uint64_t id, std::vector<RecordingGroupId> const& groups);

    std::string path_;
    int busyTimeoutMs_;
    std::mutex mutex_;
    sqlite3* db_ = nullptr;
};

} // namespace chronolog

#endif // CHRONOLOG_SQLITE_CATALOG_STORE_H
