#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <map>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>

#include <sqlite3.h>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <SqliteCatalogStore.h>
#include <TaskClaimLogText.h>
#include <TaskClaimRules.h>

namespace chronolog
{

namespace
{

// SQLite stores 64-bit integers signed; the ids are unsigned name hashes.
sqlite3_int64 toSql(uint64_t id) { return static_cast<sqlite3_int64>(id); }

uint64_t fromSql(sqlite3_int64 value) { return static_cast<uint64_t>(value); }

// The stored destroy_pending column; false for a value no visor writes.
bool destroyPendingOf(sqlite3_int64 value, DestroyPending& out)
{
    if(value < static_cast<int>(DestroyPending::None) || value > static_cast<int>(DestroyPending::Confirmed))
        return false;
    out = static_cast<DestroyPending>(value);
    return true;
}

class Statement
{
public:
    Statement(sqlite3* db, char const* sql) { prepareRc_ = rc_ = sqlite3_prepare_v2(db, sql, -1, &stmt_, nullptr); }
    ~Statement() { sqlite3_finalize(stmt_); }
    Statement(Statement const&) = delete;
    Statement& operator=(Statement const&) = delete;

    bool prepared() const { return prepareRc_ == SQLITE_OK; }

    Statement& text(int index, std::string const& value)
    {
        if(rc_ == SQLITE_OK)
            rc_ = sqlite3_bind_text64(stmt_, index, value.data(), value.size(), SQLITE_TRANSIENT, SQLITE_UTF8);
        return *this;
    }
    Statement& integer(int index, sqlite3_int64 value)
    {
        if(rc_ == SQLITE_OK)
            rc_ = sqlite3_bind_int64(stmt_, index, value);
        return *this;
    }
    Statement& null(int index)
    {
        if(rc_ == SQLITE_OK)
            rc_ = sqlite3_bind_null(stmt_, index);
        return *this;
    }
    // SQLITE_ROW, SQLITE_DONE or an extended error code.
    int step() { return rc_ == SQLITE_OK || rc_ == SQLITE_ROW ? (rc_ = sqlite3_step(stmt_)) : rc_; }
    // Makes the statement ready to bind and step again. A statement that
    // failed to prepare keeps the prepare error as its rc().
    void reset()
    {
        if(stmt_ != nullptr)
        {
            sqlite3_reset(stmt_);
            sqlite3_clear_bindings(stmt_);
        }
        rc_ = prepareRc_;
    }
    int rc() const { return rc_; }

    sqlite3_int64 column(int index) const { return sqlite3_column_int64(stmt_, index); }
    std::string columnText(int index) const
    {
        auto const* raw = reinterpret_cast<char const*>(sqlite3_column_text(stmt_, index));
        return raw ? std::string(raw, static_cast<size_t>(sqlite3_column_bytes(stmt_, index))) : std::string();
    }

    bool columnIsNull(int index) const { return sqlite3_column_type(stmt_, index) == SQLITE_NULL; }

private:
    sqlite3_stmt* stmt_ = nullptr;
    int prepareRc_ = SQLITE_OK;
    int rc_ = SQLITE_OK;
};

// Steps a statement once: SQLITE_ROW, SQLITE_DONE, or the error that
// prepared or stepped it.
int run(Statement& statement) { return statement.prepared() ? statement.step() : statement.rc(); }

bool exec(sqlite3* db, char const* sql)
{
    char* message = nullptr;
    if(sqlite3_exec(db, sql, nullptr, nullptr, &message) != SQLITE_OK)
    {
        LOG_ERROR("[SqliteCatalogStore] '{}' failed: {}", sql, message ? message : sqlite3_errmsg(db));
        sqlite3_free(message);
        return false;
    }
    return true;
}

// Rolls back on destruction unless commit() succeeded.
class Transaction
{
public:
    explicit Transaction(sqlite3* db, bool write = true)
        : db_(db)
    {
        begun_ = exec(db_, write ? "BEGIN IMMEDIATE" : "BEGIN");
    }
    ~Transaction()
    {
        if(begun_ && !committed_)
            sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
    }
    Transaction(Transaction const&) = delete;
    Transaction& operator=(Transaction const&) = delete;

    bool begun() const { return begun_; }
    bool commit()
    {
        committed_ = exec(db_, "COMMIT");
        return committed_;
    }

private:
    sqlite3* db_;
    bool begun_ = false;
    bool committed_ = false;
};

// The status of a failed insert, from its extended result code.
int insertStatus(int rc, int exists_status)
{
    switch(rc)
    {
        case SQLITE_CONSTRAINT_PRIMARYKEY:
        case SQLITE_CONSTRAINT_UNIQUE:
            return exists_status;
        case SQLITE_CONSTRAINT_FOREIGNKEY:
            return CL_ERR_NOT_EXIST;
        default:
            return CL_ERR_UNKNOWN;
    }
}

// Schema version 2 adds these to version 1's chronicles and stories. An
// acquisition keeps its story and its client from being deleted; a recording
// and its keepers go with the story; a pending destroy keeps its story and
// names a stored group. A pending stop is owed to a process whatever happens
// to the story, so it references nothing.
char const* const SCHEMA_V2_TABLES[] = {
        // A name hashes to the same story id after destroy and recreate. Keep a
        // separate creation number, including for stories from older catalogs.
        "CREATE TABLE IF NOT EXISTS story_roster_catalog("
        " singleton INTEGER PRIMARY KEY CHECK(singleton=1),"
        " identity TEXT NOT NULL,"
        " visor_run INTEGER NOT NULL)",
        "INSERT INTO story_roster_catalog(singleton, identity, visor_run) VALUES(1, lower(hex(randomblob(16))), 1)"
        " ON CONFLICT(singleton) DO UPDATE SET visor_run=visor_run+1",
        "CREATE TABLE IF NOT EXISTS story_incarnations("
        " incarnation INTEGER PRIMARY KEY AUTOINCREMENT,"
        " story_id INTEGER NOT NULL UNIQUE REFERENCES stories(id) ON DELETE CASCADE)",
        "CREATE TRIGGER IF NOT EXISTS assign_story_incarnation AFTER INSERT ON stories BEGIN "
        "INSERT INTO story_incarnations(story_id) VALUES(NEW.id); END",
        "INSERT INTO story_incarnations(story_id) SELECT id FROM stories s WHERE NOT EXISTS "
        "(SELECT 1 FROM story_incarnations i WHERE i.story_id=s.id)",
        "CREATE TABLE IF NOT EXISTS recording_groups(group_id INTEGER PRIMARY KEY)",
        "CREATE TABLE IF NOT EXISTS clients(client_id INTEGER PRIMARY KEY, lease_secs INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS acquisitions("
        " story_id INTEGER NOT NULL REFERENCES stories(id),"
        " client_id INTEGER NOT NULL REFERENCES clients(client_id),"
        " recording_group INTEGER NOT NULL,"
        " lease_secs INTEGER NOT NULL,"
        " PRIMARY KEY(story_id, client_id))",
        "CREATE INDEX IF NOT EXISTS acquisitions_by_client ON acquisitions(client_id)",
        "CREATE TABLE IF NOT EXISTS recordings("
        " story_id INTEGER PRIMARY KEY REFERENCES stories(id) ON DELETE CASCADE,"
        " group_id INTEGER NOT NULL,"
        " player_protocol TEXT NOT NULL,"
        " player_ip INTEGER NOT NULL,"
        " player_port INTEGER NOT NULL,"
        " player_provider INTEGER NOT NULL)",
        "CREATE TABLE IF NOT EXISTS recording_keepers("
        " story_id INTEGER NOT NULL REFERENCES recordings(story_id) ON DELETE CASCADE,"
        " position INTEGER NOT NULL,"
        " group_id INTEGER NOT NULL,"
        " protocol TEXT NOT NULL,"
        " ip INTEGER NOT NULL,"
        " port INTEGER NOT NULL,"
        " provider INTEGER NOT NULL,"
        " PRIMARY KEY(story_id, position))",
        "CREATE TABLE IF NOT EXISTS pending_destroys("
        " story_id INTEGER NOT NULL REFERENCES stories(id),"
        " group_id INTEGER NOT NULL REFERENCES recording_groups(group_id),"
        " chronicle TEXT NOT NULL,"
        " story TEXT NOT NULL,"
        " PRIMARY KEY(story_id, group_id))",
        "CREATE INDEX IF NOT EXISTS pending_destroys_by_group ON pending_destroys(group_id)",
        "CREATE TABLE IF NOT EXISTS pending_stops("
        " story_id INTEGER NOT NULL,"
        " group_id INTEGER NOT NULL,"
        " role INTEGER NOT NULL,"
        " endpoint TEXT NOT NULL,"
        " PRIMARY KEY(story_id, group_id, role, endpoint))",
};

constexpr char CREATE_TASK_CLAIMS[] =
        "CREATE TABLE IF NOT EXISTS task_claims("
        " number INTEGER PRIMARY KEY AUTOINCREMENT,"
        " chronicle_id INTEGER NOT NULL REFERENCES chronicles(id) ON DELETE CASCADE,"
        " name TEXT NOT NULL, holder TEXT NOT NULL, note TEXT NOT NULL, request_id TEXT NOT NULL,"
        " claimed_at INTEGER NOT NULL, until INTEGER NOT NULL, state INTEGER NOT NULL,"
        " result_chronicle TEXT, result_story TEXT, result_time INTEGER, result_client INTEGER, result_index INTEGER)";
constexpr char INDEX_TASK_CLAIMS[] =
        "CREATE INDEX IF NOT EXISTS task_claims_by_name ON task_claims(chronicle_id, name, number)";

void logTaskClaimSqlError(sqlite3* db, char const* operation, std::string_view task)
{
    LOG_ERROR("[SqliteCatalogStore] Task claim {} failed for \"{}\": {}",
              operation,
              taskClaimLogText(task),
              taskClaimLogText(sqlite3_errmsg(db)));
}

int findTaskChronicle(sqlite3* db,
                      std::string const& name,
                      std::string_view task,
                      ChronicleId& id,
                      DestroyPending& pending)
{
    Statement select(db, "SELECT id,destroy_pending FROM chronicles WHERE name=?1");
    int const rc = run(select.text(1, name));
    if(rc == SQLITE_DONE)
        return CL_ERR_NOT_EXIST;
    if(rc != SQLITE_ROW)
    {
        logTaskClaimSqlError(db, "chronicle lookup", task);
        return CL_ERR_UNKNOWN;
    }
    if(!destroyPendingOf(select.column(1), pending))
    {
        LOG_ERROR("[SqliteCatalogStore] Invalid chronicle destroy state {} for task \"{}\"",
                  select.column(1),
                  taskClaimLogText(task));
        return CL_ERR_UNKNOWN;
    }
    id = fromSql(select.column(0));
    return CL_SUCCESS;
}

Statement taskClaimSelect(sqlite3* db, std::string const& tail)
{
    auto const sql = "SELECT name,number,holder,note,request_id,claimed_at,until,state,"
                     "result_chronicle,result_story,result_time,result_client,result_index FROM task_claims " +
                     tail;
    return Statement(db, sql.c_str());
}

std::optional<TaskClaim> readTaskClaim(Statement const& row, std::string const& chronicle)
{
    auto const number = row.column(1);
    auto const state = row.column(7);
    if(state < static_cast<int>(TaskClaimState::Held) || state > static_cast<int>(TaskClaimState::Expired) ||
       number <= 0 || row.column(5) < 0 || row.column(6) < 0)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot read task claim {} for task \"{}\": invalid number, state or time",
                  number,
                  taskClaimLogText(row.columnText(0)));
        return {};
    }

    TaskClaim claim{chronicle,
                    row.columnText(0),
                    row.columnText(2),
                    row.columnText(3),
                    row.columnText(4),
                    fromSql(number),
                    fromSql(row.column(5)),
                    fromSql(row.column(6)),
                    static_cast<TaskClaimState>(state),
                    {}};
    if(!row.columnIsNull(8))
        claim.result = EventId{row.columnText(8),
                               row.columnText(9),
                               fromSql(row.column(10)),
                               fromSql(row.column(11)),
                               static_cast<uint32_t>(row.column(12))};
    return claim;
}

bool findTaskClaim(sqlite3* db,
                   ChronicleId id,
                   std::string const& chronicle,
                   std::string const& task,
                   std::optional<TaskClaim>& claim,
                   int historyOffset = 0)
{
    auto select = taskClaimSelect(db, "WHERE chronicle_id=?1 AND name=?2 ORDER BY number DESC LIMIT 1 OFFSET ?3");
    auto const rc = run(select.integer(1, toSql(id)).text(2, task).integer(3, historyOffset));
    if(rc == SQLITE_DONE)
    {
        claim.reset();
        return true;
    }
    if(rc != SQLITE_ROW)
    {
        logTaskClaimSqlError(db, "read", task);
        return false;
    }
    claim = readTaskClaim(select, chronicle);
    return claim.has_value();
}

bool storeTaskClaimUpdate(sqlite3* db, TaskClaim const& row)
{
    Statement statement(db,
                        "UPDATE task_claims SET note=?2,until=?3,state=?4,"
                        " result_chronicle=?5,result_story=?6,result_time=?7,result_client=?8,result_index=?9"
                        " WHERE number=?1");
    statement.integer(1, toSql(row.number))
            .text(2, row.note)
            .integer(3, toSql(row.until))
            .integer(4, static_cast<int>(row.state));
    if(row.result)
    {
        auto const& result = *row.result;
        statement.text(5, result.chronicle)
                .text(6, result.story)
                .integer(7, toSql(result.time))
                .integer(8, toSql(result.client_id))
                .integer(9, result.index);
    }
    else
        for(int field = 5; field <= 9; ++field) statement.null(field);
    if(run(statement) == SQLITE_DONE && sqlite3_changes(db) == 1)
        return true;
    logTaskClaimSqlError(db, "update", row.task);
    return false;
}

bool insertTaskClaim(sqlite3* db, ChronicleId id, TaskClaim& row)
{
    Statement insert(db,
                     "INSERT INTO task_claims(chronicle_id,name,holder,note,request_id,claimed_at,until,state)"
                     " VALUES(?1,?2,?3,?4,?5,?6,?7,?8)");
    insert.integer(1, toSql(id))
            .text(2, row.task)
            .text(3, row.holder)
            .text(4, row.note)
            .text(5, row.request_id)
            .integer(6, toSql(row.claimed_at))
            .integer(7, toSql(row.until))
            .integer(8, static_cast<int>(row.state));
    if(run(insert) != SQLITE_DONE || sqlite3_changes(db) != 1)
    {
        logTaskClaimSqlError(db, "insert", row.task);
        return false;
    }
    row.number = fromSql(sqlite3_last_insert_rowid(db));
    return true;
}

// The inner seek finds the next name in the index. The outer lookup reads
// its newest row even when the task has a long history.
Statement seekTaskClaim(sqlite3* db, bool inclusive)
{
    std::string const comparison = inclusive ? ">=" : ">";
    return taskClaimSelect(
            db,
            "WHERE chronicle_id=?1 AND name=(SELECT name FROM task_claims WHERE chronicle_id=?1 AND name " +
                    comparison + " ?2 ORDER BY name LIMIT 1) ORDER BY number DESC LIMIT 1");
}

// Steps a select over its rows and calls row(select) for each. row returns
// false, having logged why, to refuse the catalog.
template <typename RowFn>
int readRows(sqlite3* db, std::string const& path, char const* sql, char const* what, RowFn&& row)
{
    Statement select(db, sql);
    int rc = run(select);
    for(; rc == SQLITE_ROW; rc = select.step())
        if(!row(select))
            return CL_ERR_INVALID_CONF;
    if(rc != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot read the {} of {}: {}", what, path, sqlite3_errmsg(db));
        return CL_ERR_INVALID_CONF;
    }
    return CL_SUCCESS;
}

} // namespace

SqliteCatalogStore::SqliteCatalogStore(std::string path, int busy_timeout_ms)
    : path_(std::move(path))
    , busyTimeoutMs_(busy_timeout_ms)
{}

SqliteCatalogStore::~SqliteCatalogStore()
{
    if(db_ != nullptr)
        sqlite3_close(db_);
}

int SqliteCatalogStore::open()
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ != nullptr)
        return CL_SUCCESS;
    int const status = openLocked();
    if(status != CL_SUCCESS && db_ != nullptr)
    {
        sqlite3_close(db_);
        db_ = nullptr;
    }
    return status;
}

void SqliteCatalogStore::close()
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ != nullptr)
        sqlite3_close(db_);
    db_ = nullptr;
}

int SqliteCatalogStore::openLocked()
{
    std::filesystem::path const parent = std::filesystem::path(path_).parent_path();
    if(!parent.empty())
    {
        std::error_code ec;
        std::filesystem::create_directories(parent, ec);
        if(ec)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot create the catalog directory {}: {}", parent.string(), ec.message());
            return CL_ERR_INVALID_CONF;
        }
    }

    if(sqlite3_open_v2(path_.c_str(), &db_, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) != SQLITE_OK)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot open the catalog database {}: {}",
                  path_,
                  db_ != nullptr ? sqlite3_errmsg(db_) : "out of memory");
        return CL_ERR_INVALID_CONF;
    }
    sqlite3_extended_result_codes(db_, 1);
    sqlite3_busy_timeout(db_, busyTimeoutMs_);

    // EXCLUSIVE before WAL: the WAL index then lives in heap memory, and the
    // lock taken on the first access is held until the connection closes.
    if(!exec(db_, "PRAGMA locking_mode=EXCLUSIVE") || !exec(db_, "PRAGMA foreign_keys=ON") ||
       !exec(db_, "PRAGMA synchronous=FULL"))
        return CL_ERR_INVALID_CONF;
    {
        Statement mode(db_, "PRAGMA journal_mode=WAL");
        int const rc = mode.prepared() ? mode.step() : mode.rc();
        if(rc != SQLITE_ROW)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot set WAL journal mode on {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
        if(mode.columnText(0) != "wal")
        {
            LOG_ERROR("[SqliteCatalogStore] The catalog database {} cannot use WAL journal mode, got '{}'",
                      path_,
                      mode.columnText(0));
            return CL_ERR_INVALID_CONF;
        }
    }

    // One transaction creates a new file's tables, or migrates an older
    // version's file to this one, ending with the version it now has.
    Transaction txn(db_);
    if(!txn.begun() || !exec(db_, "CREATE TABLE IF NOT EXISTS schema_version(version INTEGER NOT NULL)"))
        return CL_ERR_INVALID_CONF;
    sqlite3_int64 stored = SCHEMA_VERSION;
    {
        Statement version(db_, "SELECT version FROM schema_version LIMIT 1");
        int const rc = version.prepared() ? version.step() : version.rc();
        if(rc == SQLITE_ROW)
        {
            stored = version.column(0);
            if(stored > SCHEMA_VERSION)
            {
                LOG_ERROR("[SqliteCatalogStore] The catalog database {} has schema version {}, newer than this "
                          "visor's {}. Refusing to open it.",
                          path_,
                          stored,
                          SCHEMA_VERSION);
                return CL_ERR_INVALID_CONF;
            }
            if(stored < 1)
            {
                LOG_ERROR("[SqliteCatalogStore] The catalog database {} has an invalid schema version {}",
                          path_,
                          stored);
                return CL_ERR_INVALID_CONF;
            }
        }
        else if(rc == SQLITE_DONE)
        {
            Statement insert(db_, "INSERT INTO schema_version(version) VALUES (?1)");
            if(!insert.prepared() || insert.integer(1, SCHEMA_VERSION).step() != SQLITE_DONE)
            {
                LOG_ERROR("[SqliteCatalogStore] Cannot write the schema version to {}: {}", path_, sqlite3_errmsg(db_));
                return CL_ERR_INVALID_CONF;
            }
        }
        else
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the schema version of {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
    }
    if(!exec(db_,
             "CREATE TABLE IF NOT EXISTS chronicles("
             " id INTEGER PRIMARY KEY,"
             " name TEXT UNIQUE NOT NULL,"
             " destroy_pending INTEGER NOT NULL DEFAULT 0)") ||
       !exec(db_,
             "CREATE TABLE IF NOT EXISTS stories("
             " id INTEGER PRIMARY KEY,"
             " chronicle_id INTEGER NOT NULL REFERENCES chronicles(id),"
             " name TEXT NOT NULL,"
             " destroy_pending INTEGER NOT NULL DEFAULT 0,"
             " UNIQUE(chronicle_id, name))"))
        return CL_ERR_INVALID_CONF;
    for(char const* sql: SCHEMA_V2_TABLES)
        if(!exec(db_, sql))
            return CL_ERR_INVALID_CONF;
    // Version 2 files written before clients had lease_secs lack the column.
    {
        bool hasLease = false;
        Statement columns(db_, "PRAGMA table_info(clients)");
        int rc = columns.prepared() ? columns.step() : columns.rc();
        for(; rc == SQLITE_ROW; rc = columns.step())
            if(columns.columnText(1) == "lease_secs")
                hasLease = true;
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the columns of clients in {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
        if(!hasLease && !exec(db_, "ALTER TABLE clients ADD COLUMN lease_secs INTEGER NOT NULL DEFAULT 0"))
            return CL_ERR_INVALID_CONF;
    }
    if(!exec(db_, CREATE_TASK_CLAIMS) || !exec(db_, INDEX_TASK_CLAIMS))
        return CL_ERR_INVALID_CONF;
    // SQLite maintains this counter unless the file is changed outside the store.
    {
        Statement largest(db_, "SELECT COALESCE(MAX(number),0) FROM task_claims");
        if(run(largest) != SQLITE_ROW)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read task claim numbers in {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
        auto const highest = largest.column(0);
        auto const initial = std::max<sqlite3_int64>(highest, initialClaimNumber());
        Statement seed(db_,
                       "INSERT INTO sqlite_sequence(name,seq) SELECT 'task_claims',?1 "
                       "WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name='task_claims')");
        Statement repair(db_,
                         "UPDATE sqlite_sequence SET seq=MAX(COALESCE(CAST(seq AS INTEGER),?2),?1) "
                         "WHERE name='task_claims' AND (typeof(seq)!='integer' OR seq<?1)");
        if(run(seed.integer(1, initial)) != SQLITE_DONE ||
           run(repair.integer(1, highest).integer(2, initial)) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot initialize task claim numbers in {}: {}",
                      path_,
                      sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
    }
    if(stored < SCHEMA_VERSION)
    {
        Statement update(db_, "UPDATE schema_version SET version = ?1");
        if(run(update.integer(1, SCHEMA_VERSION)) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot write the schema version to {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
    }
    if(!txn.commit())
        return CL_ERR_INVALID_CONF;

    if(stored < SCHEMA_VERSION)
        LOG_INFO("[SqliteCatalogStore] Migrated the catalog database {} from schema version {} to {}",
                 path_,
                 stored,
                 SCHEMA_VERSION);
    LOG_INFO("[SqliteCatalogStore] Opened the catalog database {} (schema version {})", path_, SCHEMA_VERSION);
    return CL_SUCCESS;
}

int SqliteCatalogStore::load(CatalogSnapshot& out)
{
    std::lock_guard<std::mutex> lock(mutex_);
    out = CatalogSnapshot();
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;

    CatalogSnapshot snapshot;
    {
        Statement select(db_, "SELECT id, name, destroy_pending FROM chronicles");
        int rc = select.prepared() ? select.step() : select.rc();
        for(; rc == SQLITE_ROW; rc = select.step())
        {
            CatalogChronicle chronicle{fromSql(select.column(0)), select.columnText(1)};
            if(!destroyPendingOf(select.column(2), chronicle.destroyPending))
            {
                LOG_ERROR("[SqliteCatalogStore] Chronicle '{}' has an unknown destroy_pending {}. Refusing to load "
                          "the catalog {}.",
                          chronicle.name,
                          select.column(2),
                          path_);
                return CL_ERR_INVALID_CONF;
            }
            if(!catalogIdsMatch(chronicle))
            {
                LOG_ERROR("[SqliteCatalogStore] Chronicle '{}' is stored with id {}, but its name hashes to {}. "
                          "Refusing to load the catalog {}.",
                          chronicle.name,
                          chronicle.id,
                          catalogChronicleIdOf(chronicle.name),
                          path_);
                return CL_ERR_INVALID_CONF;
            }
            snapshot.chronicles.push_back(std::move(chronicle));
        }
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the chronicles of {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
    }
    {
        Statement select(
                db_,
                "SELECT s.id, c.name, s.name, s.destroy_pending, s.chronicle_id, i.incarnation, r.identity, r.visor_run"
                " FROM stories s LEFT JOIN chronicles c ON c.id = s.chronicle_id"
                " LEFT JOIN story_incarnations i ON i.story_id=s.id CROSS JOIN story_roster_catalog r");
        int rc = select.prepared() ? select.step() : select.rc();
        for(; rc == SQLITE_ROW; rc = select.step())
        {
            if(select.columnIsNull(1))
            {
                LOG_ERROR("[SqliteCatalogStore] Story '{}' (id {}) names chronicle id {}, which is not stored. "
                          "Refusing to load the catalog {}.",
                          select.columnText(2),
                          fromSql(select.column(0)),
                          fromSql(select.column(4)),
                          path_);
                return CL_ERR_INVALID_CONF;
            }
            CatalogStory story{fromSql(select.column(0)), select.columnText(1), select.columnText(2)};
            if(select.column(5) <= 0 || select.columnText(6).empty() || select.column(7) <= 0)
                return CL_ERR_INVALID_CONF;
            story.incarnation = {select.columnText(6),
                                 static_cast<uint64_t>(select.column(5)),
                                 static_cast<uint64_t>(select.column(7))};
            if(!destroyPendingOf(select.column(3), story.destroyPending))
            {
                LOG_ERROR("[SqliteCatalogStore] Story '{}' of chronicle '{}' has an unknown destroy_pending {}. "
                          "Refusing to load the catalog {}.",
                          story.story,
                          story.chronicle,
                          select.column(3),
                          path_);
                return CL_ERR_INVALID_CONF;
            }
            if(!catalogIdsMatch(story))
            {
                LOG_ERROR("[SqliteCatalogStore] Story '{}' of chronicle '{}' is stored with id {}, but its names "
                          "hash to {}. Refusing to load the catalog {}.",
                          story.story,
                          story.chronicle,
                          story.id,
                          storyIdOf(story.chronicle, story.story),
                          path_);
                return CL_ERR_INVALID_CONF;
            }
            snapshot.stories.push_back(std::move(story));
        }
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the stories of {}: {}", path_, sqlite3_errmsg(db_));
            return CL_ERR_INVALID_CONF;
        }
    }

    int status = readRows(db_,
                          path_,
                          "SELECT group_id FROM recording_groups",
                          "recording groups",
                          [&](Statement& row)
                          {
                              snapshot.recording_groups.push_back(static_cast<RecordingGroupId>(row.column(0)));
                              return true;
                          });
    if(status == CL_SUCCESS)
        status = readRows(db_,
                          path_,
                          "SELECT client_id, lease_secs FROM clients",
                          "clients",
                          [&](Statement& row)
                          {
                              snapshot.clients.push_back(
                                      CatalogClient{fromSql(row.column(0)), static_cast<uint32_t>(row.column(1))});
                              return true;
                          });
    if(status == CL_SUCCESS)
        status = readRows(
                db_,
                path_,
                "SELECT a.story_id, a.client_id, a.recording_group, a.lease_secs, s.id IS NULL, c.client_id IS NULL"
                " FROM acquisitions a LEFT JOIN stories s ON s.id = a.story_id"
                " LEFT JOIN clients c ON c.client_id = a.client_id",
                "acquisitions",
                [&](Statement& row)
                {
                    CatalogAcquisition acquisition{fromSql(row.column(0)),
                                                   fromSql(row.column(1)),
                                                   static_cast<RecordingGroupId>(row.column(2)),
                                                   static_cast<uint32_t>(row.column(3))};
                    if(row.column(4) != 0 || row.column(5) != 0)
                    {
                        LOG_ERROR("[SqliteCatalogStore] An acquisition of story {} by client {} names a {} that is "
                                  "not stored. Refusing to load the catalog {}.",
                                  acquisition.story,
                                  acquisition.client,
                                  row.column(4) != 0 ? "story" : "client",
                                  path_);
                        return false;
                    }
                    snapshot.acquisitions.push_back(acquisition);
                    return true;
                });

    std::map<StoryId, CatalogRecording> recordings;
    if(status == CL_SUCCESS)
        status = readRows(db_,
                          path_,
                          "SELECT r.story_id, r.group_id, r.player_protocol, r.player_ip, r.player_port,"
                          " r.player_provider, s.id IS NULL,"
                          " NOT EXISTS (SELECT 1 FROM acquisitions a WHERE a.story_id = r.story_id)"
                          " FROM recordings r LEFT JOIN stories s ON s.id = r.story_id",
                          "recordings",
                          [&](Statement& row)
                          {
                              StoryId const story = fromSql(row.column(0));
                              if(row.column(6) != 0 || row.column(7) != 0)
                              {
                                  LOG_ERROR("[SqliteCatalogStore] The recording of story {} names a story that is "
                                            "{}. Refusing to load the catalog {}.",
                                            story,
                                            row.column(6) != 0 ? "not stored" : "not held",
                                            path_);
                                  return false;
                              }
                              recordings[story] = CatalogRecording{story,
                                                                   static_cast<RecordingGroupId>(row.column(1)),
                                                                   {},
                                                                   ServiceId(row.columnText(2),
                                                                             static_cast<uint32_t>(row.column(3)),
                                                                             static_cast<uint16_t>(row.column(4)),
                                                                             static_cast<uint16_t>(row.column(5)))};
                              return true;
                          });
    if(status == CL_SUCCESS)
        status = readRows(db_,
                          path_,
                          "SELECT story_id, group_id, protocol, ip, port, provider FROM recording_keepers"
                          " ORDER BY story_id, position",
                          "recording keepers",
                          [&](Statement& row)
                          {
                              auto recording = recordings.find(fromSql(row.column(0)));
                              if(recording == recordings.end())
                              {
                                  LOG_ERROR("[SqliteCatalogStore] A keeper of story {}'s recording has no recording. "
                                            "Refusing to load the catalog {}.",
                                            fromSql(row.column(0)),
                                            path_);
                                  return false;
                              }
                              recording->second.keepers.emplace_back(static_cast<RecordingGroupId>(row.column(1)),
                                                                     ServiceId(row.columnText(2),
                                                                               static_cast<uint32_t>(row.column(3)),
                                                                               static_cast<uint16_t>(row.column(4)),
                                                                               static_cast<uint16_t>(row.column(5))));
                              return true;
                          });
    if(status == CL_SUCCESS)
        status = readRows(db_,
                          path_,
                          "SELECT p.story_id, p.chronicle, p.story, p.group_id, s.id IS NULL"
                          " FROM pending_destroys p LEFT JOIN stories s ON s.id = p.story_id",
                          "pending destroys",
                          [&](Statement& row)
                          {
                              CatalogPendingDestroy destroy{fromSql(row.column(0)),
                                                            row.columnText(1),
                                                            row.columnText(2),
                                                            static_cast<RecordingGroupId>(row.column(3))};
                              if(row.column(4) != 0 ||
                                 !catalogIdsMatch(CatalogStory{destroy.story, destroy.chronicle, destroy.story_name}))
                              {
                                  LOG_ERROR("[SqliteCatalogStore] The pending destroy of story '{}' of chronicle '{}' "
                                            "(id {}) for group {} names a story that is not stored or does not match "
                                            "its id. Refusing to load the catalog {}.",
                                            destroy.story_name,
                                            destroy.chronicle,
                                            destroy.story,
                                            destroy.group,
                                            path_);
                                  return false;
                              }
                              snapshot.pending_destroys.push_back(std::move(destroy));
                              return true;
                          });
    if(status == CL_SUCCESS)
        status = readRows(db_,
                          path_,
                          "SELECT story_id, group_id, role, endpoint FROM pending_stops",
                          "pending stops",
                          [&](Statement& row)
                          {
                              snapshot.pending_stops.push_back(
                                      CatalogPendingStop{fromSql(row.column(0)),
                                                         static_cast<RecordingGroupId>(row.column(1)),
                                                         static_cast<int>(row.column(2)),
                                                         row.columnText(3)});
                              return true;
                          });
    if(status != CL_SUCCESS)
        return status;
    for(auto& entry: recordings) snapshot.recordings.push_back(std::move(entry.second));

    // In unsigned key order, as the in-memory store returns them.
    std::sort(snapshot.chronicles.begin(),
              snapshot.chronicles.end(),
              [](CatalogChronicle const& a, CatalogChronicle const& b) { return a.id < b.id; });
    std::sort(snapshot.stories.begin(),
              snapshot.stories.end(),
              [](CatalogStory const& a, CatalogStory const& b) { return a.id < b.id; });
    std::sort(snapshot.acquisitions.begin(),
              snapshot.acquisitions.end(),
              [](CatalogAcquisition const& a, CatalogAcquisition const& b)
              { return std::tie(a.story, a.client) < std::tie(b.story, b.client); });
    std::sort(snapshot.clients.begin(),
              snapshot.clients.end(),
              [](CatalogClient const& a, CatalogClient const& b) { return a.client < b.client; });
    std::sort(snapshot.recording_groups.begin(), snapshot.recording_groups.end());
    std::sort(snapshot.pending_destroys.begin(),
              snapshot.pending_destroys.end(),
              [](CatalogPendingDestroy const& a, CatalogPendingDestroy const& b)
              { return std::tie(a.story, a.group) < std::tie(b.story, b.group); });
    std::sort(snapshot.pending_stops.begin(),
              snapshot.pending_stops.end(),
              [](CatalogPendingStop const& a, CatalogPendingStop const& b) {
                  return std::tie(a.story, a.group, a.role, a.endpoint) <
                         std::tie(b.story, b.group, b.role, b.endpoint);
              });
    out = std::move(snapshot);
    return CL_SUCCESS;
}

int SqliteCatalogStore::insertChronicle(ChronicleId id, std::string const& name)
{
    if(!catalogIdsMatch(CatalogChronicle{id, name}))
    {
        LOG_ERROR("[SqliteCatalogStore] Refusing to insert chronicle '{}' with id {}: its name hashes to {}",
                  name,
                  id,
                  catalogChronicleIdOf(name));
        return CL_ERR_INVALID_ARG;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement insert(db_, "INSERT INTO chronicles(id, name) VALUES (?1, ?2)");
    int const rc = insert.prepared() ? insert.integer(1, toSql(id)).text(2, name).step() : insert.rc();
    if(rc == SQLITE_DONE)
        return CL_SUCCESS;
    int const status = insertStatus(rc, CL_ERR_CHRONICLE_EXISTS);
    LOG_ERROR("[SqliteCatalogStore] Cannot insert chronicle '{}' (id {}): {}", name, id, sqlite3_errmsg(db_));
    return status;
}

int SqliteCatalogStore::storyIncarnation(StoryId id, StoryIncarnation& incarnation)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(!db_)
        return CL_ERR_UNKNOWN;
    Statement select(db_,
                     "SELECT identity, incarnation, visor_run FROM story_incarnations"
                     " CROSS JOIN story_roster_catalog WHERE story_id=?1");
    if(!select.prepared() || select.integer(1, toSql(id)).step() != SQLITE_ROW || select.columnText(0).empty() ||
       select.column(1) <= 0 || select.column(2) <= 0)
        return CL_ERR_UNKNOWN;
    incarnation = {select.columnText(0),
                   static_cast<uint64_t>(select.column(1)),
                   static_cast<uint64_t>(select.column(2))};
    return CL_SUCCESS;
}

int SqliteCatalogStore::insertStory(StoryId id,
                                    ChronicleId chronicle_id,
                                    std::string const& chronicle,
                                    std::string const& story)
{
    if(!catalogIdsMatch(chronicle_id, CatalogStory{id, chronicle, story}))
    {
        LOG_ERROR("[SqliteCatalogStore] Refusing to insert story '{}' of chronicle '{}' with id {} under chronicle "
                  "id {}: the names hash to {} and {}",
                  story,
                  chronicle,
                  id,
                  chronicle_id,
                  storyIdOf(chronicle, story),
                  catalogChronicleIdOf(chronicle));
        return CL_ERR_INVALID_ARG;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement insert(db_, "INSERT INTO stories(id, chronicle_id, name) VALUES (?1, ?2, ?3)");
    int const rc = insert.prepared()
                           ? insert.integer(1, toSql(id)).integer(2, toSql(chronicle_id)).text(3, story).step()
                           : insert.rc();
    if(rc == SQLITE_DONE)
        return CL_SUCCESS;
    int const status = insertStatus(rc, CL_ERR_STORY_EXISTS);
    LOG_ERROR("[SqliteCatalogStore] Cannot insert story '{}' of chronicle '{}' (id {}): {}",
              story,
              chronicle,
              id,
              sqlite3_errmsg(db_));
    return status;
}

int SqliteCatalogStore::deleteStory(StoryId id)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    int const blocked = deleteBlockedLocked("?1", id);
    if(blocked != CL_SUCCESS)
        return blocked;
    // Its recording goes with it (ON DELETE CASCADE).
    Statement remove(db_, "DELETE FROM stories WHERE id = ?1");
    int const rc = remove.prepared() ? remove.integer(1, toSql(id)).step() : remove.rc();
    if(rc != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete story {}: {}", id, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    return sqlite3_changes(db_) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
}

int SqliteCatalogStore::deleteChronicle(ChronicleId id)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    int const blocked = deleteBlockedLocked("SELECT id FROM stories WHERE chronicle_id = ?1", id);
    if(blocked != CL_SUCCESS)
        return blocked;
    {
        Statement stories(db_, "DELETE FROM stories WHERE chronicle_id = ?1");
        if((stories.prepared() ? stories.integer(1, toSql(id)).step() : stories.rc()) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot delete the stories of chronicle {}: {}", id, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
    }
    Statement chronicle(db_, "DELETE FROM chronicles WHERE id = ?1");
    if((chronicle.prepared() ? chronicle.integer(1, toSql(id)).step() : chronicle.rc()) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete chronicle {}: {}", id, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    // A chronicle that is not stored has no stories either, so the rollback
    // leaves the file as it was.
    if(sqlite3_changes(db_) == 0)
        return CL_ERR_NOT_EXIST;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::setStoryDestroyPending(StoryId id, bool pending)
{
    return setDestroyPending("UPDATE stories SET destroy_pending = ?2 WHERE id = ?1",
                             id,
                             static_cast<int>(pending ? DestroyPending::Unconfirmed : DestroyPending::None));
}

int SqliteCatalogStore::setChronicleDestroyPending(ChronicleId id, bool pending)
{
    return setDestroyPending("UPDATE chronicles SET destroy_pending = ?2 WHERE id = ?1",
                             id,
                             static_cast<int>(pending ? DestroyPending::Unconfirmed : DestroyPending::None));
}

CatalogDestroyConfirmation SqliteCatalogStore::setDestroyConfirmed(StoryId id)
{
    return moveToConfirmed("UPDATE stories SET destroy_pending = ?2 WHERE id = ?1 AND destroy_pending <> 0"
                           " AND EXISTS (SELECT 1 FROM pending_destroys WHERE story_id = ?1)",
                           "SELECT destroy_pending <> 0 FROM stories WHERE id = ?1",
                           nullptr,
                           id);
}

CatalogDestroyConfirmation SqliteCatalogStore::setChronicleDestroyConfirmed(ChronicleId id)
{
    return moveToConfirmed("UPDATE chronicles SET destroy_pending = ?2 WHERE id = ?1 AND destroy_pending <> 0"
                           " AND EXISTS (SELECT 1 FROM pending_destroys p JOIN stories s ON s.id = p.story_id"
                           " WHERE s.chronicle_id = ?1)",
                           "SELECT destroy_pending <> 0 FROM chronicles WHERE id = ?1",
                           // The confirmed chronicle destroy covers its stories' own
                           // unconfirmed ones, as #750 erases the placeholders it covers.
                           "UPDATE stories SET destroy_pending = 0 WHERE chronicle_id = ?1 AND destroy_pending = 1",
                           id);
}

CatalogDestroyConfirmation SqliteCatalogStore::moveToConfirmed(char const* update_sql,
                                                               char const* flagged_sql,
                                                               char const* covered_sql,
                                                               uint64_t id)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return {CL_ERR_UNKNOWN};
    // The move and the stories it covers commit together.
    Transaction txn(db_);
    if(!txn.begun())
        return {CL_ERR_UNKNOWN};
    bool moved = false;
    {
        // One statement checks that rows remain and moves the flag, so a
        // pending row deleted just before cannot leave Confirmed without rows.
        Statement update(db_, update_sql);
        if(run(update.integer(1, toSql(id)).integer(2, static_cast<int>(DestroyPending::Confirmed))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot confirm the destroy of {}: {}", id, sqlite3_errmsg(db_));
            return {CL_ERR_UNKNOWN};
        }
        moved = sqlite3_changes(db_) != 0;
    }
    if(moved)
    {
        if(covered_sql != nullptr)
        {
            Statement covered(db_, covered_sql);
            if(run(covered.integer(1, toSql(id))) != SQLITE_DONE)
            {
                LOG_ERROR("[SqliteCatalogStore] Cannot clear the destroy_pending of the stories of {}: {}",
                          id,
                          sqlite3_errmsg(db_));
                return {CL_ERR_UNKNOWN};
            }
        }
        if(!txn.commit())
            return {CL_ERR_UNKNOWN};
        return {CL_SUCCESS, true};
    }
    // Nothing changed: either the row is not stored or not flagged, or no
    // pending row is left. The connection is this store's alone and the
    // mutex is held, so nothing changed in between.
    Statement flagged(db_, flagged_sql);
    int const rc = run(flagged.integer(1, toSql(id)));
    if(rc == SQLITE_DONE || (rc == SQLITE_ROW && flagged.column(0) == 0))
        return {CL_ERR_NOT_EXIST};
    if(rc != SQLITE_ROW)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot read the destroy flag of {}: {}", id, sqlite3_errmsg(db_));
        return {CL_ERR_UNKNOWN};
    }
    return {CL_SUCCESS, false};
}

int SqliteCatalogStore::setDestroyPending(char const* sql, uint64_t id, int state)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement update(db_, sql);
    if(run(update.integer(1, toSql(id)).integer(2, state)) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot set destroy_pending={} on {}: {}", state, id, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    return sqlite3_changes(db_) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
}

int SqliteCatalogStore::deleteBlockedLocked(char const* story_ids, uint64_t id)
{
    std::string const in = std::string(" WHERE story_id IN (") + story_ids + "))";
    std::string const sql =
            "SELECT EXISTS(SELECT 1 FROM acquisitions" + in + ", EXISTS(SELECT 1 FROM pending_destroys" + in;
    Statement check(db_, sql.c_str());
    if(run(check.integer(1, toSql(id))) != SQLITE_ROW)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot check what still holds {}: {}", id, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    if(check.column(0) != 0)
        return CL_ERR_ACQUIRED;
    if(check.column(1) != 0)
        return CL_ERR_DESTROY_PENDING;
    return CL_SUCCESS;
}

int SqliteCatalogStore::insertAcquisition(CatalogAcquisition const& row)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement insert(db_,
                     "INSERT INTO acquisitions(story_id, client_id, recording_group, lease_secs)"
                     " VALUES (?1, ?2, ?3, ?4)");
    int const rc = run(insert.integer(1, toSql(row.story))
                               .integer(2, toSql(row.client))
                               .integer(3, row.group)
                               .integer(4, row.lease_secs));
    if(rc == SQLITE_DONE)
        return CL_SUCCESS;
    LOG_ERROR("[SqliteCatalogStore] Cannot insert the acquisition of story {} by client {}: {}",
              row.story,
              row.client,
              sqlite3_errmsg(db_));
    return insertStatus(rc, CL_ERR_ACQUIRED);
}

int SqliteCatalogStore::deleteAcquisition(StoryId id, ClientId client, std::vector<CatalogPendingStop> const& stops)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    {
        Statement remove(db_, "DELETE FROM acquisitions WHERE story_id = ?1 AND client_id = ?2");
        if(run(remove.integer(1, toSql(id)).integer(2, toSql(client))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot delete the acquisition of story {} by client {}: {}",
                      id,
                      client,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        if(sqlite3_changes(db_) == 0)
            return CL_ERR_NOT_EXIST;
    }
    if(!releaseUnheldLocked({id}, stops))
        return CL_ERR_UNKNOWN;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

bool SqliteCatalogStore::releaseUnheldLocked(std::vector<StoryId> const& stories,
                                             std::vector<CatalogPendingStop> const& stops)
{
    Statement held(db_, "SELECT EXISTS(SELECT 1 FROM acquisitions WHERE story_id = ?1)");
    Statement recording(db_, "DELETE FROM recordings WHERE story_id = ?1");
    std::vector<StoryId> unheld;
    for(StoryId story: stories)
    {
        held.reset();
        if(run(held.integer(1, toSql(story))) != SQLITE_ROW)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the acquisitions of story {}: {}", story, sqlite3_errmsg(db_));
            return false;
        }
        if(held.column(0) != 0)
            continue;
        recording.reset();
        if(run(recording.integer(1, toSql(story))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot delete the recording of story {}: {}", story, sqlite3_errmsg(db_));
            return false;
        }
        unheld.push_back(story);
    }
    return insertPendingStopsLocked(stopsOfStories(unheld, stops));
}

bool SqliteCatalogStore::deleteAcquisitionsOfClientLocked(ClientId client, std::vector<CatalogPendingStop> const& stops)
{
    std::vector<StoryId> stories;
    {
        Statement select(db_, "SELECT story_id FROM acquisitions WHERE client_id = ?1");
        int rc = run(select.integer(1, toSql(client)));
        for(; rc == SQLITE_ROW; rc = select.step()) stories.push_back(fromSql(select.column(0)));
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the acquisitions of client {}: {}",
                      client,
                      sqlite3_errmsg(db_));
            return false;
        }
    }
    Statement acquisitions(db_, "DELETE FROM acquisitions WHERE client_id = ?1");
    if(run(acquisitions.integer(1, toSql(client))) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete the acquisitions of client {}: {}", client, sqlite3_errmsg(db_));
        return false;
    }
    return releaseUnheldLocked(stories, stops);
}

int SqliteCatalogStore::deleteAcquisitionsOfClient(ClientId client, std::vector<CatalogPendingStop> const& stops)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun() || !deleteAcquisitionsOfClientLocked(client, stops))
        return CL_ERR_UNKNOWN;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::insertRecordingGroup(RecordingGroupId group)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement insert(db_, "INSERT OR IGNORE INTO recording_groups(group_id) VALUES (?1)");
    if(run(insert.integer(1, group)) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot insert recording group {}: {}", group, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    return CL_SUCCESS;
}

int SqliteCatalogStore::upsertRecording(CatalogRecording const& row)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    {
        // Only a held story has a roster: one written after its last release
        // would be rebuilt as a held story with no holder.
        Statement held(db_,
                       "SELECT EXISTS(SELECT 1 FROM stories WHERE id = ?1),"
                       " EXISTS(SELECT 1 FROM acquisitions WHERE story_id = ?1)");
        if(run(held.integer(1, toSql(row.story))) != SQLITE_ROW)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the acquisitions of story {}: {}",
                      row.story,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        if(held.column(0) == 0)
            return CL_ERR_NOT_EXIST;
        if(held.column(1) == 0)
            return CL_ERR_NOT_ACQUIRED;
    }
    {
        Statement upsert(db_,
                         "INSERT INTO recordings(story_id, group_id, player_protocol, player_ip, player_port,"
                         " player_provider) VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
                         " ON CONFLICT(story_id) DO UPDATE SET group_id = excluded.group_id,"
                         " player_protocol = excluded.player_protocol, player_ip = excluded.player_ip,"
                         " player_port = excluded.player_port, player_provider = excluded.player_provider");
        int const rc = run(upsert.integer(1, toSql(row.story))
                                   .integer(2, row.group)
                                   .text(3, row.player.getProtocol())
                                   .integer(4, row.player.getIPaddr())
                                   .integer(5, row.player.getPort())
                                   .integer(6, row.player.getProviderId()));
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot write the recording of story {}: {}",
                      row.story,
                      sqlite3_errmsg(db_));
            return rc == SQLITE_CONSTRAINT_FOREIGNKEY ? CL_ERR_NOT_EXIST : CL_ERR_UNKNOWN;
        }
    }
    {
        Statement clear(db_, "DELETE FROM recording_keepers WHERE story_id = ?1");
        if(run(clear.integer(1, toSql(row.story))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot replace the keepers of story {}: {}",
                      row.story,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
    }
    Statement keeper(db_,
                     "INSERT INTO recording_keepers(story_id, position, group_id, protocol, ip, port, provider)"
                     " VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)");
    for(size_t i = 0; i < row.keepers.size(); ++i)
    {
        ServiceId const& service = row.keepers[i].getRecordingServiceId();
        keeper.reset();
        int const rc = run(keeper.integer(1, toSql(row.story))
                                   .integer(2, static_cast<sqlite3_int64>(i))
                                   .integer(3, row.keepers[i].getGroupId())
                                   .text(4, service.getProtocol())
                                   .integer(5, service.getIPaddr())
                                   .integer(6, service.getPort())
                                   .integer(7, service.getProviderId()));
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot write a keeper of story {}: {}", row.story, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
    }
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::deleteRecording(StoryId id)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    // Its keepers go with it (ON DELETE CASCADE).
    Statement remove(db_, "DELETE FROM recordings WHERE story_id = ?1");
    if(run(remove.integer(1, toSql(id))) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete the recording of story {}: {}", id, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    return sqlite3_changes(db_) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
}

int SqliteCatalogStore::insertClient(ClientId client, uint32_t lease_secs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement insert(db_, "INSERT INTO clients(client_id, lease_secs) VALUES (?1, ?2)");
    int const rc = run(insert.integer(1, toSql(client)).integer(2, lease_secs));
    if(rc == SQLITE_DONE)
        return CL_SUCCESS;
    LOG_ERROR("[SqliteCatalogStore] Cannot insert client {}: {}", client, sqlite3_errmsg(db_));
    return insertStatus(rc, CL_ERR_INVALID_ARG);
}

int SqliteCatalogStore::deleteClient(ClientId client, std::vector<CatalogPendingStop> const& stops)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun() || !deleteAcquisitionsOfClientLocked(client, stops))
        return CL_ERR_UNKNOWN;
    Statement remove(db_, "DELETE FROM clients WHERE client_id = ?1");
    if(run(remove.integer(1, toSql(client))) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete client {}: {}", client, sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    // A client that is not stored has no acquisitions either, so the rollback
    // leaves the file as it was.
    if(sqlite3_changes(db_) == 0)
        return CL_ERR_NOT_EXIST;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::insertPendingStops(std::vector<CatalogPendingStop> const& rows)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun() || !insertPendingStopsLocked(rows))
        return CL_ERR_UNKNOWN;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

bool SqliteCatalogStore::insertPendingStopsLocked(std::vector<CatalogPendingStop> const& rows)
{
    if(rows.empty())
        return true;
    Statement insert(db_,
                     "INSERT OR IGNORE INTO pending_stops(story_id, group_id, role, endpoint) VALUES (?1, ?2, ?3, ?4)");
    for(auto const& row: rows)
    {
        insert.reset();
        if(run(insert.integer(1, toSql(row.story)).integer(2, row.group).integer(3, row.role).text(4, row.endpoint)) !=
           SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot insert the pending stop of story {} for {} (group {}, role {}): {}",
                      row.story,
                      row.endpoint,
                      row.group,
                      row.role,
                      sqlite3_errmsg(db_));
            return false;
        }
    }
    return true;
}

int SqliteCatalogStore::deletePendingStop(StoryId id, RecordingGroupId group, int role, std::string const& endpoint)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Statement remove(db_,
                     "DELETE FROM pending_stops WHERE story_id = ?1 AND group_id = ?2 AND role = ?3 AND endpoint = ?4");
    if(run(remove.integer(1, toSql(id)).integer(2, group).integer(3, role).text(4, endpoint)) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete the pending stop of story {} for {}: {}",
                  id,
                  endpoint,
                  sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    return sqlite3_changes(db_) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
}

int SqliteCatalogStore::insertPendingDestroysLocked(char const* select,
                                                    uint64_t id,
                                                    std::vector<RecordingGroupId> const& groups)
{
    std::string const sql = std::string("INSERT OR IGNORE INTO pending_destroys(story_id, chronicle, story, group_id) "
                                        "SELECT *, ?2 FROM (") +
                            select + ")";
    Statement insert(db_, sql.c_str());
    for(RecordingGroupId group: groups)
    {
        insert.reset();
        int const rc = run(insert.integer(1, toSql(id)).integer(2, group));
        if(rc == SQLITE_DONE)
            continue;
        LOG_ERROR("[SqliteCatalogStore] Cannot insert the pending destroys of {} for group {}: {}",
                  id,
                  group,
                  sqlite3_errmsg(db_));
        // The story or chronicle was found, so the reference that failed is
        // the group's.
        return rc == SQLITE_CONSTRAINT_FOREIGNKEY ? CL_ERR_INVALID_ARG : CL_ERR_UNKNOWN;
    }
    return CL_SUCCESS;
}

int SqliteCatalogStore::destroyStoryPending(StoryId id,
                                            std::string const& chronicle,
                                            std::string const& story,
                                            std::vector<RecordingGroupId> const& unregisteredGroups)
{
    if(!catalogIdsMatch(CatalogStory{id, chronicle, story}))
    {
        LOG_ERROR("[SqliteCatalogStore] Refusing the pending destroy of story '{}' of chronicle '{}' with id {}: the "
                  "names hash to {}",
                  story,
                  chronicle,
                  id,
                  storyIdOf(chronicle, story));
        return CL_ERR_INVALID_ARG;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    {
        Statement flag(db_, "UPDATE stories SET destroy_pending = 1 WHERE id = ?1");
        if(run(flag.integer(1, toSql(id))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot set destroy_pending on story {}: {}", id, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        if(sqlite3_changes(db_) == 0)
            return CL_ERR_NOT_EXIST;
    }
    int const status = insertPendingDestroysLocked("SELECT s.id, c.name, s.name FROM stories s"
                                                   " JOIN chronicles c ON c.id = s.chronicle_id WHERE s.id = ?1",
                                                   id,
                                                   unregisteredGroups);
    if(status != CL_SUCCESS)
        return status;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::destroyChroniclePending(ChronicleId id, std::vector<RecordingGroupId> const& unregisteredGroups)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    {
        Statement flag(db_, "UPDATE chronicles SET destroy_pending = 1 WHERE id = ?1");
        if(run(flag.integer(1, toSql(id))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot set destroy_pending on chronicle {}: {}", id, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        if(sqlite3_changes(db_) == 0)
            return CL_ERR_NOT_EXIST;
    }
    {
        // The chronicle's destroy covers its stories' own unconfirmed ones.
        Statement stories(db_,
                          "UPDATE stories SET destroy_pending = 0 WHERE chronicle_id = ?1 AND destroy_pending = 1");
        if(run(stories.integer(1, toSql(id))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot clear the destroy_pending of the stories of chronicle {}: {}",
                      id,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
    }
    int const status = insertPendingDestroysLocked("SELECT s.id, c.name, s.name FROM stories s"
                                                   " JOIN chronicles c ON c.id = s.chronicle_id"
                                                   " WHERE s.chronicle_id = ?1",
                                                   id,
                                                   unregisteredGroups);
    if(status != CL_SUCCESS)
        return status;
    return txn.commit() ? CL_SUCCESS : CL_ERR_UNKNOWN;
}

int SqliteCatalogStore::deletePendingDestroy(StoryId id, RecordingGroupId group, PendingDestroyDeleted* deleted)
{
    if(deleted != nullptr)
        *deleted = PendingDestroyDeleted::Row;
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    {
        Statement remove(db_, "DELETE FROM pending_destroys WHERE story_id = ?1 AND group_id = ?2");
        if(run(remove.integer(1, toSql(id)).integer(2, group)) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot delete the pending destroy of story {} for group {}: {}",
                      id,
                      group,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        if(sqlite3_changes(db_) == 0)
            return CL_ERR_NOT_EXIST;
    }
    PendingDestroyDeleted what = PendingDestroyDeleted::Row;
    int const status = finishDestroyLocked(id, what);
    if(status != CL_SUCCESS)
        return status;
    if(!txn.commit())
        return CL_ERR_UNKNOWN;
    if(deleted != nullptr)
        *deleted = what;
    return CL_SUCCESS;
}

int SqliteCatalogStore::finishDestroyLocked(StoryId id, PendingDestroyDeleted& deleted)
{
    deleted = PendingDestroyDeleted::Row;
    sqlite3_int64 chronicle_id = 0;
    bool whole = false;
    {
        // The last column: the chronicle is Confirmed and none of its other
        // stories has a pending row or an Unconfirmed flag, so the chronicle
        // goes with this story and takes its remaining stories.
        Statement state(db_,
                        "SELECT EXISTS(SELECT 1 FROM pending_destroys WHERE story_id = ?1),"
                        " s.destroy_pending, c.destroy_pending, s.chronicle_id,"
                        " c.destroy_pending = ?2 AND NOT EXISTS (SELECT 1 FROM stories o WHERE"
                        " o.chronicle_id = s.chronicle_id AND o.id <> ?1 AND (o.destroy_pending = ?3"
                        " OR EXISTS (SELECT 1 FROM pending_destroys p WHERE p.story_id = o.id)))"
                        " FROM stories s JOIN chronicles c ON c.id = s.chronicle_id WHERE s.id = ?1");
        state.integer(2, static_cast<int>(DestroyPending::Confirmed))
                .integer(3, static_cast<int>(DestroyPending::Unconfirmed));
        int const rc = run(state.integer(1, toSql(id)));
        if(rc == SQLITE_DONE)
            return CL_SUCCESS;
        if(rc != SQLITE_ROW)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the destroy of story {}: {}", id, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        int const confirmed = static_cast<int>(DestroyPending::Confirmed);
        int const none = static_cast<int>(DestroyPending::None);
        // The destroy is Confirmed by the story's own flag, or by its
        // chronicle's when the story has no destroy of its own. A story at
        // Unconfirmed is never deleted here, whatever its chronicle's flag: a
        // registered grapher has not confirmed its destroy and #750's resend
        // finishes it. Other groups may also still owe it.
        bool const story_confirmed =
                state.column(1) == confirmed || (state.column(1) == none && state.column(2) == confirmed);
        if(state.column(0) != 0 || !story_confirmed)
            return CL_SUCCESS;
        chronicle_id = state.column(3);
        whole = state.column(4) != 0;
    }
    if(!whole)
    {
        // A Confirmed chronicle whose other stories still have rows stays
        // until the last of them goes.
        int const blocked = deleteBlockedLocked("?1", id);
        if(blocked != CL_SUCCESS)
            return blocked;
        Statement story(db_, "DELETE FROM stories WHERE id = ?1");
        if(run(story.integer(1, toSql(id))) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot delete story {} after its last pending destroy: {}",
                      id,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        deleted = PendingDestroyDeleted::Story;
        return CL_SUCCESS;
    }
    // None of the chronicle's stories has a row left, so only an acquisition
    // can block.
    int const blocked = deleteBlockedLocked("SELECT id FROM stories WHERE chronicle_id = ?1", fromSql(chronicle_id));
    if(blocked != CL_SUCCESS)
        return blocked;
    Statement stories(db_, "DELETE FROM stories WHERE chronicle_id = ?1");
    Statement chronicle(db_, "DELETE FROM chronicles WHERE id = ?1");
    if(run(stories.integer(1, chronicle_id)) != SQLITE_DONE || run(chronicle.integer(1, chronicle_id)) != SQLITE_DONE)
    {
        LOG_ERROR("[SqliteCatalogStore] Cannot delete chronicle {} after the last pending destroy of story {}: {}",
                  fromSql(chronicle_id),
                  id,
                  sqlite3_errmsg(db_));
        return CL_ERR_UNKNOWN;
    }
    deleted = PendingDestroyDeleted::StoryAndChronicle;
    return CL_SUCCESS;
}

int SqliteCatalogStore::forgetRecordingGroup(RecordingGroupId group)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return CL_ERR_UNKNOWN;
    Transaction txn(db_);
    if(!txn.begun())
        return CL_ERR_UNKNOWN;
    std::vector<StoryId> stories;
    {
        Statement select(db_, "SELECT story_id FROM pending_destroys WHERE group_id = ?1");
        int rc = run(select.integer(1, group));
        for(; rc == SQLITE_ROW; rc = select.step()) stories.push_back(fromSql(select.column(0)));
        if(rc != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot read the pending destroys of group {}: {}",
                      group,
                      sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
    }
    // The pending destroys first: they reference the group.
    char const* const statements[] = {"DELETE FROM pending_destroys WHERE group_id = ?1",
                                      "DELETE FROM pending_stops WHERE group_id = ?1",
                                      "DELETE FROM recording_groups WHERE group_id = ?1"};
    int counts[3] = {0, 0, 0};
    for(int i = 0; i < 3; ++i)
    {
        Statement remove(db_, statements[i]);
        if(run(remove.integer(1, group)) != SQLITE_DONE)
        {
            LOG_ERROR("[SqliteCatalogStore] Cannot forget recording group {}: {}", group, sqlite3_errmsg(db_));
            return CL_ERR_UNKNOWN;
        }
        counts[i] = sqlite3_changes(db_);
    }
    if(counts[0] + counts[1] + counts[2] == 0)
        return CL_ERR_NOT_EXIST;
    // A story whose last row went is deleted when its destroy is Confirmed.
    // One that is held refuses the whole call and the rollback restores
    // everything, as deletePendingDestroy refuses.
    for(StoryId story: stories)
    {
        PendingDestroyDeleted deleted = PendingDestroyDeleted::Row;
        int const status = finishDestroyLocked(story, deleted);
        if(status == CL_ERR_ACQUIRED)
            LOG_WARNING("[SqliteCatalogStore] Not forgetting recording group {}: story {} would lose its last "
                        "pending destroy and be deleted, but it is held",
                        group,
                        story);
        if(status != CL_SUCCESS)
            return status;
    }
    if(!txn.commit())
        return CL_ERR_UNKNOWN;
    LOG_INFO("[SqliteCatalogStore] Forgot recording group {}: dropped {} pending destroys and {} pending stops",
             group,
             counts[0],
             counts[1]);
    return CL_SUCCESS;
}

TaskClaimReply SqliteCatalogStore::claimTask(TaskClaimRequest const& request, uint64_t now)
{
    return startTaskClaim(request, now, false);
}

TaskClaimReply SqliteCatalogStore::takeOverTask(TaskClaimRequest const& request, uint64_t now)
{
    return startTaskClaim(request, now, true);
}

TaskClaimReply SqliteCatalogStore::startTaskClaim(TaskClaimRequest const& request, uint64_t now, bool takeover)
{
    namespace rules = task_claim_rules;
    auto const until = rules::endTime(request.seconds, now);
    if(checkTaskClaim(request) != CL_SUCCESS || !until)
        return rules::reply(CL_ERR_INVALID_ARG, now, request.request_id);
    auto failure = rules::reply(CL_ERR_UNKNOWN, now, request.request_id);
    std::lock_guard<std::mutex> guard(mutex_);
    if(db_ == nullptr)
        return failure;
    Transaction txn(db_);
    if(!txn.begun())
        return failure;

    ChronicleId id;
    DestroyPending pending;
    auto const status = findTaskChronicle(db_, request.chronicle, request.task, id, pending);
    if(status != CL_SUCCESS)
        return rules::reply(status, now, request.request_id);
    std::optional<TaskClaim> current;
    if(!findTaskClaim(db_, id, request.chronicle, request.task, current))
        return failure;
    auto const* row = current ? &*current : nullptr;
    auto decision = rules::start(request, now, *until, row, takeover, pending != DestroyPending::None);
    if(decision.write != rules::Write::Insert)
    {
        // A live repeat reads its predecessor in the same transaction.
        if(decision.reply.status == CL_SUCCESS &&
           !findTaskClaim(db_, id, request.chronicle, request.task, decision.reply.previous, 1))
            return failure;
        return std::move(decision.reply);
    }

    if(current)
    {
        Statement select(db_, "SELECT 1 FROM task_claims WHERE chronicle_id=?1 AND name=?2 AND request_id=?3 LIMIT 1");
        auto const rc = run(select.integer(1, toSql(id)).text(2, request.task).text(3, request.request_id));
        if(rc == SQLITE_ROW)
            return rules::checkRequestHistory(std::move(decision), row, true).reply;
        if(rc != SQLITE_DONE)
        {
            logTaskClaimSqlError(db_, "request history lookup", request.task);
            return failure;
        }
    }

    auto const& previous = decision.reply.previous;
    if(previous && previous->state != current->state && !storeTaskClaimUpdate(db_, *previous))
        return failure;
    if(!insertTaskClaim(db_, id, *decision.reply.claim) || !txn.commit())
        return failure;
    return std::move(decision.reply);
}

TaskClaimReply SqliteCatalogStore::extendTaskClaim(std::string const& chronicle,
                                                   std::string const& task,
                                                   uint64_t number,
                                                   uint64_t seconds,
                                                   std::optional<std::string> const& note,
                                                   uint64_t now)
{
    return changeTaskClaim(chronicle, task, {task_claim_rules::Change::Extend, number, note, seconds}, now);
}

TaskClaimReply SqliteCatalogStore::finishTaskClaim(std::string const& chronicle,
                                                   std::string const& task,
                                                   uint64_t number,
                                                   TaskClaimState outcome,
                                                   std::optional<EventId> const& result,
                                                   std::optional<std::string> const& note,
                                                   uint64_t now)
{
    return changeTaskClaim(chronicle, task, {task_claim_rules::Change::Finish, number, note, 0, outcome, result}, now);
}

TaskClaimReply SqliteCatalogStore::releaseTaskClaim(std::string const& chronicle,
                                                    std::string const& task,
                                                    uint64_t number,
                                                    uint64_t now)
{
    return changeTaskClaim(chronicle, task, {task_claim_rules::Change::Release, number}, now);
}

TaskClaimReply SqliteCatalogStore::changeTaskClaim(std::string const& chronicle,
                                                   std::string const& task,
                                                   task_claim_rules::Update const& update,
                                                   uint64_t now)
{
    namespace rules = task_claim_rules;
    if(!rules::validUpdate(chronicle, task, update, now))
        return rules::reply(CL_ERR_INVALID_ARG, now);
    auto const failure = rules::reply(CL_ERR_UNKNOWN, now);
    std::lock_guard<std::mutex> guard(mutex_);
    if(db_ == nullptr)
        return failure;
    Transaction txn(db_);
    if(!txn.begun())
        return failure;

    ChronicleId id;
    DestroyPending pending;
    auto const status = findTaskChronicle(db_, chronicle, task, id, pending);
    if(status != CL_SUCCESS)
        return rules::reply(status, now);
    std::optional<TaskClaim> current;
    if(!findTaskClaim(db_, id, chronicle, task, current))
        return failure;
    if(!current)
        return rules::reply(CL_ERR_NOT_EXIST, now);

    bool known = update.number == current->number;
    if(!known && update.number < current->number)
    {
        Statement select(db_, "SELECT 1 FROM task_claims WHERE number=?1 AND chronicle_id=?2 AND name=?3");
        auto const rc = run(select.integer(1, toSql(update.number)).integer(2, toSql(id)).text(3, task));
        if(rc != SQLITE_ROW && rc != SQLITE_DONE)
        {
            logTaskClaimSqlError(db_, "number lookup", task);
            return failure;
        }
        known = rc == SQLITE_ROW;
    }

    auto decision = rules::change(update, now, &*current, known);
    if(decision.write == rules::Write::Update && (!storeTaskClaimUpdate(db_, *decision.reply.claim) || !txn.commit()))
        return failure;
    return std::move(decision.reply);
}

TaskClaimList SqliteCatalogStore::listTaskClaims(TaskClaimQuery const& query, uint64_t now)
{
    namespace rules = task_claim_rules;
    if(auto const status = checkTaskQuery(query); status != CL_SUCCESS)
        return {status, now, {}, false};
    TaskClaimList const failure{CL_ERR_UNKNOWN, now, {}, false};
    std::lock_guard<std::mutex> guard(mutex_);
    if(db_ == nullptr)
        return failure;
    Transaction txn(db_, false);
    if(!txn.begun())
        return failure;

    ChronicleId id;
    DestroyPending pending;
    auto const status = findTaskChronicle(db_, query.chronicle, query.prefix, id, pending);
    if(status != CL_SUCCESS)
        return {status, now, {}, false};
    TaskClaimList list{CL_SUCCESS, now, {}, false};
    if(query.exact)
    {
        auto select = taskClaimSelect(db_, "WHERE chronicle_id=?1 AND name=?2 ORDER BY number DESC");
        for(int rc = run(select.integer(1, toSql(id)).text(2, query.prefix)); rc != SQLITE_DONE; rc = select.step())
        {
            if(rc != SQLITE_ROW)
            {
                logTaskClaimSqlError(db_, "list", query.prefix);
                return failure;
            }
            auto row = readTaskClaim(select, query.chronicle);
            if(!row)
                return failure;
            if(!rules::addToList(list, query, std::move(*row)))
                break;
        }
        return list;
    }

    auto inclusive = seekTaskClaim(db_, true);
    auto next = seekTaskClaim(db_, false);
    auto* seek = query.after < query.prefix ? &inclusive : &next;
    auto lowerBound = std::max(query.after, query.prefix);
    // BINARY order puts every byte prefix in one range, including embedded NULs.
    for(;;)
    {
        auto const rc = run(seek->integer(1, toSql(id)).text(2, lowerBound));
        if(rc == SQLITE_DONE)
            break;
        if(rc != SQLITE_ROW)
        {
            logTaskClaimSqlError(db_, "list", query.prefix);
            return failure;
        }
        auto row = readTaskClaim(*seek, query.chronicle);
        if(!row)
            return failure;
        if(row->task.compare(0, query.prefix.size(), query.prefix) != 0)
            break;
        lowerBound = row->task;
        if(!rules::addToList(list, query, std::move(*row)))
            break;
        seek->reset();
        seek = &next;
    }
    return list;
}

std::string SqliteCatalogStore::pragmaValue(std::string const& name)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(db_ == nullptr)
        return std::string();
    Statement pragma(db_, ("PRAGMA " + name).c_str());
    if(!pragma.prepared() || pragma.step() != SQLITE_ROW)
        return std::string();
    return pragma.columnText(0);
}

} // namespace chronolog
