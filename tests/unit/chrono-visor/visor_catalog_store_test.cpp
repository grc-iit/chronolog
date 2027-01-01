#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include <unistd.h>

#include <sqlite3.h>

#include <InMemoryCatalogStore.h>
#include <SqliteCatalogStore.h>
#include <chronolog_errcode.h>

namespace fs = std::filesystem;
namespace chl = chronolog;

namespace
{

class TempDir
{
public:
    TempDir()
    {
        static std::atomic<int> counter{0};
        path_ = fs::temp_directory_path() /
                ("chronolog_visor_catalog_store_test_" + std::to_string(::getpid()) + "_" + std::to_string(counter++));
        fs::remove_all(path_);
        fs::create_directories(path_);
    }
    ~TempDir()
    {
        std::error_code ec;
        fs::remove_all(path_, ec);
    }
    fs::path const& path() const { return path_; }

private:
    fs::path path_;
};

// Runs one statement on the file through a connection of its own. The store
// must be closed first: it holds an exclusive lock on the file.
void rawExec(fs::path const& file, std::string const& sql)
{
    sqlite3* db = nullptr;
    ASSERT_EQ(sqlite3_open(file.c_str(), &db), SQLITE_OK);
    char* message = nullptr;
    int const rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &message);
    std::string const text = message ? message : "";
    sqlite3_free(message);
    sqlite3_close(db);
    ASSERT_EQ(rc, SQLITE_OK) << text;
}

// A name whose hash has the top bit set, so it is stored as a negative integer.
std::string chronicleNameWithHighBitId()
{
    for(int i = 0;; ++i)
    {
        std::string name = "high_bit_chronicle_" + std::to_string(i);
        if(chl::catalogChronicleIdOf(name) >= (uint64_t{1} << 63))
            return name;
    }
}

std::string storyNameWithHighBitId(std::string const& chronicle)
{
    for(int i = 0;; ++i)
    {
        std::string name = "high_bit_story_" + std::to_string(i);
        if(chl::storyIdOf(chronicle, name) >= (uint64_t{1} << 63))
            return name;
    }
}

int insertChronicle(chl::VisorCatalogStore& store, std::string const& name)
{
    return store.insertChronicle(chl::catalogChronicleIdOf(name), name);
}

int insertStory(chl::VisorCatalogStore& store, std::string const& chronicle, std::string const& story)
{
    return store.insertStory(chl::storyIdOf(chronicle, story), chl::catalogChronicleIdOf(chronicle), chronicle, story);
}

chl::CatalogSnapshot loadOrFail(chl::VisorCatalogStore& store)
{
    chl::CatalogSnapshot snapshot;
    EXPECT_EQ(store.load(snapshot), chl::CL_SUCCESS);
    return snapshot;
}

// A snapshot holding one chronicle and one story, to show that a refused load
// empties it.
chl::CatalogSnapshot filledSnapshot()
{
    chl::CatalogSnapshot snapshot;
    snapshot.chronicles.push_back({chl::catalogChronicleIdOf("stale"), "stale"});
    snapshot.stories.push_back({chl::storyIdOf("stale", "s"), "stale", "s"});
    return snapshot;
}

// "" for no destroy, "*" for an unconfirmed one, "**" for a confirmed one.
std::string mark(chl::DestroyPending state)
{
    switch(state)
    {
        case chl::DestroyPending::Unconfirmed:
            return "*";
        case chl::DestroyPending::Confirmed:
            return "**";
        default:
            return "";
    }
}

// "chronicle/story*" for each story, marked as mark() does; chronicles as
// "chronicle*". In the store's id order.
std::vector<std::string> describe(chl::CatalogSnapshot const& snapshot)
{
    std::vector<std::string> out;
    for(auto const& chronicle: snapshot.chronicles)
    {
        EXPECT_EQ(chronicle.id, chl::catalogChronicleIdOf(chronicle.name));
        out.push_back(chronicle.name + mark(chronicle.destroyPending));
    }
    for(auto const& story: snapshot.stories)
    {
        EXPECT_EQ(story.id, chl::storyIdOf(story.chronicle, story.story));
        out.push_back(story.chronicle + "/" + story.story + mark(story.destroyPending));
    }
    return out;
}

std::vector<std::string> sorted(std::vector<std::string> v)
{
    std::sort(v.begin(), v.end());
    return v;
}

struct SqliteStore
{
    static std::unique_ptr<chl::VisorCatalogStore> make(fs::path const& dir)
    {
        return std::make_unique<chl::SqliteCatalogStore>((dir / "catalog.sqlite").string());
    }
    static constexpr bool persistent = true;
};

struct InMemoryStore
{
    static std::unique_ptr<chl::VisorCatalogStore> make(fs::path const&)
    {
        return std::make_unique<chl::InMemoryCatalogStore>();
    }
    static constexpr bool persistent = false;
};

struct StoreNames
{
    template <typename T>
    static std::string GetName(int)
    {
        return std::is_same<T, SqliteStore>::value ? "Sqlite" : "InMemory";
    }
};

} // namespace

template <typename Store>
class CatalogStore: public ::testing::Test
{
protected:
    void SetUp() override
    {
        store = Store::make(dir.path());
        ASSERT_EQ(store->open(), chl::CL_SUCCESS);
    }

    // Closes the store and opens the file again; the in-memory store stays.
    void reopen()
    {
        if(!Store::persistent)
            return;
        store.reset();
        store = Store::make(dir.path());
        ASSERT_EQ(store->open(), chl::CL_SUCCESS);
    }

    TempDir dir;
    std::unique_ptr<chl::VisorCatalogStore> store;
};

using StoreTypes = ::testing::Types<SqliteStore, InMemoryStore>;
TYPED_TEST_SUITE(CatalogStore, StoreTypes, StoreNames);

TYPED_TEST(CatalogStore, ChangesSurviveReopen)
{
    std::string const high = chronicleNameWithHighBitId();
    std::string const highStory = storyNameWithHighBitId("plain");
    ASSERT_EQ(insertChronicle(*this->store, "plain"), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(*this->store, high), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "plain", "kept"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "plain", highStory), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "plain", "deleted"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, high, "under_high"), chl::CL_SUCCESS);
    ASSERT_EQ(this->store->deleteStory(chl::storyIdOf("plain", "deleted")), chl::CL_SUCCESS);

    this->reopen();

    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    EXPECT_EQ(sorted(describe(snapshot)),
              sorted({"plain", high, "plain/kept", "plain/" + highStory, high + "/under_high"}));
    // The high-bit ids come back unsigned, as they went in.
    bool sawHighChronicle = false;
    for(auto const& chronicle: snapshot.chronicles)
        if(chronicle.name == high)
            sawHighChronicle = chronicle.id == chl::catalogChronicleIdOf(high);
    EXPECT_TRUE(sawHighChronicle);
    bool sawHighStory = false;
    for(auto const& story: snapshot.stories)
        if(story.story == highStory)
            sawHighStory = story.id == chl::storyIdOf("plain", highStory);
    EXPECT_TRUE(sawHighStory);
    // Loaded in unsigned id order.
    for(size_t i = 1; i < snapshot.chronicles.size(); ++i)
        EXPECT_LT(snapshot.chronicles[i - 1].id, snapshot.chronicles[i].id);
    for(size_t i = 1; i < snapshot.stories.size(); ++i) EXPECT_LT(snapshot.stories[i - 1].id, snapshot.stories[i].id);
}

TYPED_TEST(CatalogStore, DeleteChronicleTakesItsStories)
{
    ASSERT_EQ(insertChronicle(*this->store, "doomed"), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(*this->store, "other"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "doomed", "a"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "doomed", "b"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "other", "a"), chl::CL_SUCCESS);

    EXPECT_EQ(this->store->deleteChronicle(chl::catalogChronicleIdOf("doomed")), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"other", "other/a"}));

    EXPECT_EQ(this->store->deleteChronicle(chl::catalogChronicleIdOf("doomed")), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(this->store->deleteStory(chl::storyIdOf("doomed", "a")), chl::CL_ERR_NOT_EXIST);
    // The name can be created again, with the same id.
    EXPECT_EQ(insertChronicle(*this->store, "doomed"), chl::CL_SUCCESS);
    EXPECT_EQ(insertStory(*this->store, "doomed", "a"), chl::CL_SUCCESS);
}

TYPED_TEST(CatalogStore, DuplicateInsertIsRefusedAndChangesNothing)
{
    ASSERT_EQ(insertChronicle(*this->store, "c"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "c", "s"), chl::CL_SUCCESS);
    ASSERT_EQ(this->store->setStoryDestroyPending(chl::storyIdOf("c", "s"), true), chl::CL_SUCCESS);
    std::vector<std::string> const before = describe(loadOrFail(*this->store));

    chl::ChronicleId const cid = chl::catalogChronicleIdOf("c");
    EXPECT_EQ(insertChronicle(*this->store, "c"), chl::CL_ERR_CHRONICLE_EXISTS);
    EXPECT_EQ(insertStory(*this->store, "c", "s"), chl::CL_ERR_STORY_EXISTS);
    EXPECT_EQ(insertStory(*this->store, "missing", "s"), chl::CL_ERR_NOT_EXIST);
    // A stored id under another name, or a stored name under another id, is
    // refused for the id before the stored rows are looked at.
    EXPECT_EQ(this->store->insertChronicle(cid, "another_name"), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(this->store->insertChronicle(cid + 1, "c"), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(this->store->insertStory(chl::storyIdOf("c", "s"), cid, "c", "t"), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(this->store->insertStory(chl::storyIdOf("c", "s") + 1, cid, "c", "s"), chl::CL_ERR_INVALID_ARG);

    this->reopen();
    EXPECT_EQ(describe(loadOrFail(*this->store)), before);
}

TYPED_TEST(CatalogStore, DestroyPendingFlagSurvivesReopenAndGoesWithTheRow)
{
    ASSERT_EQ(insertChronicle(*this->store, "c"), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(*this->store, "d"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "c", "s"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(*this->store, "c", "t"), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d", "c/s", "c/t"}));

    EXPECT_EQ(this->store->setStoryDestroyPending(chl::storyIdOf("c", "s"), true), chl::CL_SUCCESS);
    EXPECT_EQ(this->store->setChronicleDestroyPending(chl::catalogChronicleIdOf("d"), true), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d*", "c/s*", "c/t"}));

    // Cleared explicitly.
    EXPECT_EQ(this->store->setChronicleDestroyPending(chl::catalogChronicleIdOf("d"), false), chl::CL_SUCCESS);
    // Cleared with the row: a story created again starts without the flag.
    EXPECT_EQ(this->store->deleteStory(chl::storyIdOf("c", "s")), chl::CL_SUCCESS);
    EXPECT_EQ(insertStory(*this->store, "c", "s"), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d", "c/s", "c/t"}));

    // A chronicle's flag goes with it too.
    EXPECT_EQ(this->store->setChronicleDestroyPending(chl::catalogChronicleIdOf("c"), true), chl::CL_SUCCESS);
    EXPECT_EQ(this->store->deleteChronicle(chl::catalogChronicleIdOf("c")), chl::CL_SUCCESS);
    EXPECT_EQ(insertChronicle(*this->store, "c"), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d"}));

    EXPECT_EQ(this->store->setStoryDestroyPending(chl::storyIdOf("c", "gone"), true), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(this->store->setChronicleDestroyPending(chl::catalogChronicleIdOf("gone"), true), chl::CL_ERR_NOT_EXIST);
}

TYPED_TEST(CatalogStore, InsertRefusesAnIdThatDoesNotMatchItsNames)
{
    chl::ChronicleId const cid = chl::catalogChronicleIdOf("c");
    chl::StoryId const sid = chl::storyIdOf("c", "s");
    EXPECT_EQ(this->store->insertChronicle(cid ^ 1, "c"), chl::CL_ERR_INVALID_ARG);
    ASSERT_EQ(insertChronicle(*this->store, "c"), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(*this->store, "d"), chl::CL_SUCCESS);
    // A story id that is not storyIdOf its names.
    EXPECT_EQ(this->store->insertStory(sid ^ 1, cid, "c", "s"), chl::CL_ERR_INVALID_ARG);
    // A chronicle id that is not the hash of the chronicle's name, also when
    // it is the id of another stored chronicle.
    EXPECT_EQ(this->store->insertStory(sid, chl::catalogChronicleIdOf("d"), "c", "s"), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(this->store->insertStory(sid, cid ^ 1, "c", "s"), chl::CL_ERR_INVALID_ARG);

    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d"}));
    EXPECT_EQ(insertStory(*this->store, "c", "s"), chl::CL_SUCCESS);
}

TEST(SqliteCatalogStore, JournalModeIsWalAndSynchronousIsFull)
{
    TempDir dir;
    chl::SqliteCatalogStore store((dir.path() / "catalog.sqlite").string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(store.pragmaValue("journal_mode"), "wal");
    EXPECT_EQ(store.pragmaValue("synchronous"), "2"); // FULL
    EXPECT_EQ(store.pragmaValue("foreign_keys"), "1");
    EXPECT_EQ(store.pragmaValue("locking_mode"), "exclusive");
    EXPECT_EQ(store.pragmaValue("busy_timeout"), "5000");
}

TEST(SqliteCatalogStore, SecondOpenOfTheSameFileFails)
{
    TempDir dir;
    std::string const path = (dir.path() / "catalog.sqlite").string();
    // The second open waits this long for the lock before it fails.
    int const busyTimeoutMs = 100;
    {
        chl::SqliteCatalogStore first(path, busyTimeoutMs);
        ASSERT_EQ(first.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(first, "c"), chl::CL_SUCCESS);
    }
    // An existing file, opened with no write to make: the lock must still be held.
    chl::SqliteCatalogStore first(path, busyTimeoutMs);
    ASSERT_EQ(first.open(), chl::CL_SUCCESS);
    EXPECT_EQ(first.pragmaValue("busy_timeout"), std::to_string(busyTimeoutMs));

    chl::SqliteCatalogStore second(path, busyTimeoutMs);
    EXPECT_EQ(second.open(), chl::CL_ERR_INVALID_CONF);
    EXPECT_EQ(insertChronicle(second, "d"), chl::CL_ERR_UNKNOWN);

    // The first store is unaffected.
    EXPECT_EQ(insertChronicle(first, "e"), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(first))), sorted({"c", "e"}));
}

TEST(SqliteCatalogStore, NewerSchemaVersionIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
    }
    rawExec(file, "UPDATE schema_version SET version = " + std::to_string(chl::SqliteCatalogStore::SCHEMA_VERSION + 1));
    {
        chl::SqliteCatalogStore store(file.string());
        EXPECT_EQ(store.open(), chl::CL_ERR_INVALID_CONF);
        chl::CatalogSnapshot snapshot;
        EXPECT_NE(store.load(snapshot), chl::CL_SUCCESS);
    }
    // The refusal changed nothing: the older version opens again once restored.
    rawExec(file, "UPDATE schema_version SET version = " + std::to_string(chl::SqliteCatalogStore::SCHEMA_VERSION));
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(describe(loadOrFail(store)), std::vector<std::string>{"c"});
}

TEST(SqliteCatalogStore, MismatchedIdIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    chl::ChronicleId const cid = chl::catalogChronicleIdOf("c");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }

    // A story row whose id is not storyIdOf its names.
    rawExec(file,
            "INSERT INTO stories(id, chronicle_id, name) VALUES (12345, " + std::to_string(static_cast<int64_t>(cid)) +
                    ", 'wrong')");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        // A refused load empties out, also when it held rows before.
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF);
        EXPECT_TRUE(snapshot.chronicles.empty());
        EXPECT_TRUE(snapshot.stories.empty());
    }

    // A chronicle row whose id is not the hash of its name.
    rawExec(file, "DELETE FROM stories WHERE id = 12345");
    rawExec(file, "INSERT INTO chronicles(id, name) VALUES (-7, 'wrong')");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF);
        EXPECT_TRUE(snapshot.chronicles.empty());
        EXPECT_TRUE(snapshot.stories.empty());
    }

    rawExec(file, "DELETE FROM chronicles WHERE id = -7");
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(store))), sorted({"c", "c/s"}));
}

TEST(SqliteCatalogStore, StoryOfAMissingChronicleIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }

    // A story row, with a matching id, whose chronicle row is missing. Only a
    // connection with foreign keys off can write it.
    chl::ChronicleId const orphanCid = chl::catalogChronicleIdOf("orphan_chronicle");
    rawExec(file,
            "PRAGMA foreign_keys=OFF; INSERT INTO stories(id, chronicle_id, name) VALUES (" +
                    std::to_string(static_cast<int64_t>(chl::storyIdOf("orphan_chronicle", "s"))) + ", " +
                    std::to_string(static_cast<int64_t>(orphanCid)) + ", 's')");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF);
        EXPECT_TRUE(snapshot.chronicles.empty());
        EXPECT_TRUE(snapshot.stories.empty());
    }

    rawExec(file, "DELETE FROM stories WHERE chronicle_id = " + std::to_string(static_cast<int64_t>(orphanCid)));
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(store))), sorted({"c", "c/s"}));
}

TEST(SqliteCatalogStore, MissingDirectoryIsCreated)
{
    TempDir dir;
    fs::path const file = dir.path() / "visor" / "nested" / "catalog.sqlite";
    ASSERT_FALSE(fs::exists(file.parent_path()));
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
    }
    EXPECT_TRUE(fs::is_regular_file(file));
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(describe(loadOrFail(store)), std::vector<std::string>{"c"});
}

TEST(SqliteCatalogStore, UnwritableDirectoryIsRefused)
{
    TempDir dir;
    fs::path const blocker = dir.path() / "not_a_directory";
    {
        std::FILE* f = std::fopen(blocker.c_str(), "w");
        ASSERT_NE(f, nullptr);
        std::fclose(f);
    }
    chl::SqliteCatalogStore store((blocker / "catalog.sqlite").string());
    EXPECT_EQ(store.open(), chl::CL_ERR_INVALID_CONF);
    EXPECT_EQ(insertChronicle(store, "c"), chl::CL_ERR_UNKNOWN);
}

// Schema version 2: acquisitions, recordings,
// clients, recording groups, pending destroys and pending stops.

namespace
{

std::string sqlId(uint64_t id) { return std::to_string(static_cast<int64_t>(id)); }

chl::ServiceId service(uint16_t port)
{
    return chl::ServiceId("ofi+tcp", "127.0.0.1", port, static_cast<uint16_t>(port % 7 + 1));
}

// "story:client@group/lease" for each acquisition, in the snapshot's order.
std::vector<std::string> describeAcquisitions(chl::CatalogSnapshot const& snapshot)
{
    std::vector<std::string> out;
    for(auto const& a: snapshot.acquisitions)
        out.push_back(std::to_string(a.story) + ":" + std::to_string(a.client) + "@" + std::to_string(a.group) + "/" +
                      std::to_string(a.lease_secs));
    return out;
}

std::string acquisition(std::string const& chronicle,
                        std::string const& story,
                        chl::ClientId client,
                        chl::RecordingGroupId group,
                        uint32_t lease)
{
    return std::to_string(chl::storyIdOf(chronicle, story)) + ":" + std::to_string(client) + "@" +
           std::to_string(group) + "/" + std::to_string(lease);
}

std::string describe(chl::ServiceId const& id)
{
    return id.getProtocol() + ":" + std::to_string(id.getIPaddr()) + ":" + std::to_string(id.getPort()) + ":" +
           std::to_string(id.getProviderId());
}

// "story@group [keeper group/service, ...] player service" for each recording.
std::vector<std::string> describeRecordings(chl::CatalogSnapshot const& snapshot)
{
    std::vector<std::string> out;
    for(auto const& r: snapshot.recordings)
    {
        std::string line = std::to_string(r.story) + "@" + std::to_string(r.group) + " [";
        for(auto const& k: r.keepers)
            line += std::to_string(k.getGroupId()) + "/" + describe(k.getRecordingServiceId()) + ",";
        out.push_back(line + "] " + describe(r.player));
    }
    return out;
}

std::string recording(chl::CatalogRecording const& r)
{
    chl::CatalogSnapshot snapshot;
    snapshot.recordings.push_back(r);
    return describeRecordings(snapshot).front();
}

std::vector<chl::ClientId> clientIds(chl::CatalogSnapshot const& snapshot)
{
    std::vector<chl::ClientId> out;
    for(auto const& c: snapshot.clients) out.push_back(c.client);
    return out;
}

// "chronicle/story@group" for each pending destroy.
std::vector<std::string> describeDestroys(chl::CatalogSnapshot const& snapshot)
{
    std::vector<std::string> out;
    for(auto const& d: snapshot.pending_destroys)
    {
        EXPECT_EQ(d.story, chl::storyIdOf(d.chronicle, d.story_name));
        out.push_back(d.chronicle + "/" + d.story_name + "@" + std::to_string(d.group));
    }
    return out;
}

// "story@group/role/endpoint" for each pending stop.
std::vector<std::string> describeStops(chl::CatalogSnapshot const& snapshot)
{
    std::vector<std::string> out;
    for(auto const& s: snapshot.pending_stops)
        out.push_back(std::to_string(s.story) + "@" + std::to_string(s.group) + "/" + std::to_string(s.role) + "/" +
                      s.endpoint);
    return out;
}

std::string stop(chl::CatalogPendingStop const& s)
{
    chl::CatalogSnapshot snapshot;
    snapshot.pending_stops.push_back(s);
    return describeStops(snapshot).front();
}

// A client id with the top bit set, as a packed ip<<32 | port<<16 | pid is
// for an address above 128.0.0.0.
chl::ClientId const highBitClient = (uint64_t{0xC0A80001} << 32) | (uint64_t{5555} << 16) | 42;

} // namespace

// Chronicles "c" (stories "s", "t") and "d" (story "u"), groups 1, 2 and 3,
// clients 7 and highBitClient.
template <typename Store>
class CatalogStoreV2: public CatalogStore<Store>
{
protected:
    void SetUp() override
    {
        CatalogStore<Store>::SetUp();
        auto& store = *this->store;
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "d"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "t"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "d", "u"), chl::CL_SUCCESS);
        for(chl::RecordingGroupId group: {1u, 2u, 3u}) ASSERT_EQ(store.insertRecordingGroup(group), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertClient(7), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertClient(highBitClient), chl::CL_SUCCESS);
    }

    chl::CatalogRecording rosterOf(chl::StoryId story, chl::RecordingGroupId group, uint16_t base_port)
    {
        return chl::CatalogRecording{
                story,
                group,
                {chl::KeeperIdCard(group, service(base_port + 2)), chl::KeeperIdCard(group, service(base_port + 1))},
                service(base_port)};
    }

    chl::StoryId const s = chl::storyIdOf("c", "s");
    chl::StoryId const t = chl::storyIdOf("c", "t");
    chl::StoryId const u = chl::storyIdOf("d", "u");
    chl::ChronicleId const c = chl::catalogChronicleIdOf("c");
    chl::ChronicleId const d = chl::catalogChronicleIdOf("d");
};

TYPED_TEST_SUITE(CatalogStoreV2, StoreTypes, StoreNames);

TYPED_TEST(CatalogStoreV2, AcquisitionRowsSurviveReopen)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->s, highBitClient, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->u, highBitClient, 3, 9}), chl::CL_SUCCESS);
    // The same client again is refused and writes nothing.
    EXPECT_EQ(store->insertAcquisition({this->s, 7, 1, 60}), chl::CL_ERR_ACQUIRED);

    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot const snapshot = loadOrFail(*store);
    EXPECT_EQ(sorted(describeAcquisitions(snapshot)),
              sorted({acquisition("c", "s", 7, 2, 300),
                      acquisition("c", "s", highBitClient, 2, 300),
                      acquisition("d", "u", highBitClient, 3, 9)}));
    // In unsigned (story, client) order.
    for(size_t i = 1; i < snapshot.acquisitions.size(); ++i)
    {
        auto const& a = snapshot.acquisitions[i - 1];
        auto const& b = snapshot.acquisitions[i];
        EXPECT_TRUE(a.story < b.story || (a.story == b.story && a.client < b.client));
    }
    EXPECT_EQ(clientIds(snapshot), (std::vector<chl::ClientId>{7, highBitClient}));
    EXPECT_EQ(snapshot.recording_groups, (std::vector<chl::RecordingGroupId>{1, 2, 3}));

    // A story or chronicle that is held cannot be deleted.
    EXPECT_EQ(store->deleteStory(this->s), chl::CL_ERR_ACQUIRED);
    EXPECT_EQ(store->deleteChronicle(this->d), chl::CL_ERR_ACQUIRED);
    EXPECT_EQ(describe(loadOrFail(*store)), describe(snapshot));

    EXPECT_EQ(store->deleteAcquisition(this->s, 7), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteAcquisition(this->s, 7), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->deleteAcquisition(this->t, 7), chl::CL_ERR_NOT_EXIST);
    this->reopen();
    EXPECT_EQ(sorted(describeAcquisitions(loadOrFail(*this->store))),
              sorted({acquisition("c", "s", highBitClient, 2, 300), acquisition("d", "u", highBitClient, 3, 9)}));
}

TYPED_TEST(CatalogStoreV2, AcquisitionOfUnknownStoryIsRefused)
{
    auto& store = *this->store;
    EXPECT_EQ(store.insertAcquisition({chl::storyIdOf("c", "missing"), 7, 1, 300}), chl::CL_ERR_NOT_EXIST);
    // A client that is not stored is refused the same way.
    EXPECT_EQ(store.insertAcquisition({this->s, 8, 1, 300}), chl::CL_ERR_NOT_EXIST);
    // A deleted story's id is unknown again.
    ASSERT_EQ(store.deleteStory(this->t), chl::CL_SUCCESS);
    EXPECT_EQ(store.insertAcquisition({this->t, 7, 1, 300}), chl::CL_ERR_NOT_EXIST);
    this->reopen();
    EXPECT_TRUE(loadOrFail(*this->store).acquisitions.empty());
}

TYPED_TEST(CatalogStoreV2, RecordingGroupsAndClientsInsertRules)
{
    auto& store = *this->store;
    EXPECT_EQ(store.insertRecordingGroup(2), chl::CL_SUCCESS);
    EXPECT_EQ(store.insertRecordingGroup(0xFFFFFFFFu), chl::CL_SUCCESS);
    EXPECT_EQ(store.insertClient(7), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.deleteClient(8), chl::CL_ERR_NOT_EXIST);
    this->reopen();
    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    EXPECT_EQ(snapshot.recording_groups, (std::vector<chl::RecordingGroupId>{1, 2, 3, 0xFFFFFFFFu}));
    EXPECT_EQ(clientIds(snapshot), (std::vector<chl::ClientId>{7, highBitClient}));
}

// A client row keeps the lease its Connect was answered with, so a visor
// restarted with a shorter configured lease can still give the client the
// length it renews at. A row stored without one loads with 0.
TYPED_TEST(CatalogStoreV2, ClientLeaseSurvivesReopen)
{
    auto& store = *this->store;
    ASSERT_EQ(store.insertClient(8, 300), chl::CL_SUCCESS);
    this->reopen();
    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    std::map<chl::ClientId, uint32_t> leases;
    for(auto const& row: snapshot.clients) leases[row.client] = row.lease_secs;
    EXPECT_EQ(leases, (std::map<chl::ClientId, uint32_t>{{7, 0}, {8, 300}, {highBitClient, 0}}));
}

TYPED_TEST(CatalogStoreV2, DeleteClientTakesItsAcquisitions)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->t, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->s, highBitClient, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->upsertRecording(this->rosterOf(this->s, 2, 4000)), chl::CL_SUCCESS);
    ASSERT_EQ(store->upsertRecording(this->rosterOf(this->t, 2, 4100)), chl::CL_SUCCESS);

    EXPECT_EQ(store->deleteClient(7), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot const snapshot = loadOrFail(*store);
    EXPECT_EQ(clientIds(snapshot), std::vector<chl::ClientId>{highBitClient});
    EXPECT_EQ(describeAcquisitions(snapshot), std::vector<std::string>{acquisition("c", "s", highBitClient, 2, 300)});
    // t lost its last holder and with it its recording; s is still held.
    EXPECT_EQ(describeRecordings(snapshot), std::vector<std::string>{recording(this->rosterOf(this->s, 2, 4000))});

    // deleteAcquisitionsOfClient keeps the client.
    EXPECT_EQ(store->deleteAcquisitionsOfClient(highBitClient), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteAcquisitionsOfClient(highBitClient), chl::CL_SUCCESS);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_EQ(clientIds(after), std::vector<chl::ClientId>{highBitClient});
    EXPECT_TRUE(after.acquisitions.empty());
    EXPECT_TRUE(after.recordings.empty());
    // A client without acquisitions is deleted too, and then the story can go.
    EXPECT_EQ(this->store->deleteClient(highBitClient), chl::CL_SUCCESS);
    EXPECT_EQ(this->store->deleteStory(this->s), chl::CL_SUCCESS);
    EXPECT_TRUE(loadOrFail(*this->store).clients.empty());
}

TYPED_TEST(CatalogStoreV2, RecordingRowsRoundTripAndGoWithTheStory)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->t, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->u, 7, 3, 300}), chl::CL_SUCCESS);
    chl::CatalogRecording const first = this->rosterOf(this->s, 2, 4000);
    ASSERT_EQ(store->upsertRecording(first), chl::CL_SUCCESS);
    ASSERT_EQ(store->upsertRecording(this->rosterOf(this->t, 2, 4100)), chl::CL_SUCCESS);
    ASSERT_EQ(store->upsertRecording(this->rosterOf(this->u, 3, 4200)), chl::CL_SUCCESS);
    EXPECT_EQ(store->upsertRecording(this->rosterOf(chl::storyIdOf("c", "missing"), 2, 4300)), chl::CL_ERR_NOT_EXIST);

    this->reopen();
    store = this->store.get();
    // The keepers come back in the order they were given.
    EXPECT_EQ(sorted(describeRecordings(loadOrFail(*store))),
              sorted({recording(first),
                      recording(this->rosterOf(this->t, 2, 4100)),
                      recording(this->rosterOf(this->u, 3, 4200))}));

    // A settle replaces the roster, here with fewer keepers and another player.
    chl::CatalogRecording const settled{this->s, 1, {chl::KeeperIdCard(1, service(5001))}, service(5000)};
    ASSERT_EQ(store->upsertRecording(settled), chl::CL_SUCCESS);
    // An empty keeper list round-trips too.
    chl::CatalogRecording const empty{this->t, 2, {}, chl::ServiceId()};
    ASSERT_EQ(store->upsertRecording(empty), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describeRecordings(loadOrFail(*store))),
              sorted({recording(settled), recording(empty), recording(this->rosterOf(this->u, 3, 4200))}));

    EXPECT_EQ(store->deleteRecording(this->t), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteRecording(this->t), chl::CL_ERR_NOT_EXIST);
    // Releasing the stories and deleting them leaves no roster, and a story
    // created again starts without one.
    EXPECT_EQ(store->deleteAcquisitionsOfClient(7), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteStory(this->s), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteChronicle(this->d), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_TRUE(loadOrFail(*this->store).recordings.empty());
    EXPECT_EQ(insertStory(*this->store, "c", "s"), chl::CL_SUCCESS);
    EXPECT_TRUE(loadOrFail(*this->store).recordings.empty());
}

TYPED_TEST(CatalogStoreV2, RecordingOfAStoryWithoutHolderIsRefused)
{
    auto& store = *this->store;
    EXPECT_EQ(store.upsertRecording(this->rosterOf(this->s, 2, 4000)), chl::CL_ERR_NOT_ACQUIRED);
    EXPECT_EQ(store.upsertRecording(this->rosterOf(chl::storyIdOf("c", "missing"), 2, 4300)), chl::CL_ERR_NOT_EXIST);

    // The last holder releases; a settle that then writes the roster it kept
    // is refused, so no holderless roster is rebuilt after a restart.
    ASSERT_EQ(store.insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store.upsertRecording(this->rosterOf(this->s, 2, 4000)), chl::CL_SUCCESS);
    ASSERT_EQ(store.deleteAcquisition(this->s, 7), chl::CL_SUCCESS);
    EXPECT_EQ(store.upsertRecording(this->rosterOf(this->s, 1, 5000)), chl::CL_ERR_NOT_ACQUIRED);
    this->reopen();
    EXPECT_TRUE(loadOrFail(*this->store).recordings.empty());
}

TYPED_TEST(CatalogStoreV2, RecordingGoesWithTheLastAcquisition)
{
    auto& store = *this->store;
    ASSERT_EQ(store.insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store.insertAcquisition({this->s, highBitClient, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store.upsertRecording(this->rosterOf(this->s, 2, 4000)), chl::CL_SUCCESS);
    EXPECT_EQ(store.deleteAcquisition(this->s, 7), chl::CL_SUCCESS);
    EXPECT_EQ(loadOrFail(store).recordings.size(), 1u);
    EXPECT_EQ(store.deleteAcquisition(this->s, highBitClient), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_TRUE(loadOrFail(*this->store).recordings.empty());
}

TYPED_TEST(CatalogStoreV2, StopsAreWrittenWithTheLastAcquisition)
{
    auto* store = this->store.get();
    chl::CatalogPendingStop const stopS{this->s, 2, 1, "ofi+tcp://127.0.0.1:6666"};
    chl::CatalogPendingStop const stopT{this->t, 2, 1, "ofi+tcp://127.0.0.1:6667"};
    chl::CatalogPendingStop const stopU{this->u, 3, 3, "ofi+tcp://127.0.0.1:8888"};
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->s, highBitClient, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->t, 7, 2, 300}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->u, highBitClient, 3, 300}), chl::CL_SUCCESS);

    // s is still held by the other client: no stop is written.
    EXPECT_EQ(store->deleteAcquisition(this->s, 7, {stopS}), chl::CL_SUCCESS);
    EXPECT_TRUE(loadOrFail(*store).pending_stops.empty());
    // The last holder of s: its stop is written, the one for t is not.
    EXPECT_EQ(store->deleteAcquisition(this->s, highBitClient, {stopS, stopT}), chl::CL_SUCCESS);
    EXPECT_EQ(describeStops(loadOrFail(*store)), std::vector<std::string>{stop(stopS)});
    // deleteClient writes the stops of the stories it was the last holder of.
    EXPECT_EQ(store->deleteClient(7, {stopT, stopU}), chl::CL_SUCCESS);
    // deleteAcquisitionsOfClient too.
    EXPECT_EQ(store->deleteAcquisitionsOfClient(highBitClient, {stopU}), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describeStops(loadOrFail(*this->store))), sorted({stop(stopS), stop(stopT), stop(stopU)}));
}

// A client that held many stories goes away while another client holds as
// many others: deleteClient checks each released story for other holders and
// picks its stops out of the list in time that grows with holds plus stops,
// not with their product. With 20,000 holds each and 6 stops per story,
// scanning every stop, or every acquisition, for each story takes several
// seconds; the store does it in well under one. The SQLite store picks the
// stops with the same chronolog::stopsOfStories.
TEST(InMemoryCatalogStore, DeleteClientWithManyHoldsIsNotQuadratic)
{
    chl::InMemoryCatalogStore store;
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
    ASSERT_EQ(store.insertClient(7), chl::CL_SUCCESS);
    ASSERT_EQ(store.insertClient(8), chl::CL_SUCCESS);
    int const holds = 20000;
    std::vector<chl::CatalogPendingStop> stops;
    for(int i = 0; i < holds; ++i)
    {
        std::string const name = "s" + std::to_string(i);
        ASSERT_EQ(insertStory(store, "c", name), chl::CL_SUCCESS);
        chl::StoryId const id = chl::storyIdOf("c", name);
        ASSERT_EQ(store.insertAcquisition({id, 7, 1, 300}), chl::CL_SUCCESS);
        for(int k = 0; k < 6; ++k) stops.push_back({id, 1, k % 3, "ofi+tcp://127.0.0.1:" + std::to_string(7000 + k)});
        std::string const other = "t" + std::to_string(i);
        ASSERT_EQ(insertStory(store, "c", other), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertAcquisition({chl::storyIdOf("c", other), 8, 1, 300}), chl::CL_SUCCESS);
    }
    auto const start = std::chrono::steady_clock::now();
    ASSERT_EQ(store.deleteClient(7, stops), chl::CL_SUCCESS);
    auto const took = std::chrono::steady_clock::now() - start;
    EXPECT_EQ(loadOrFail(store).pending_stops.size(), stops.size());
    EXPECT_LT(took, std::chrono::seconds(2))
            << std::chrono::duration_cast<std::chrono::milliseconds>(took).count() << " ms";
}

TYPED_TEST(CatalogStoreV2, PendingDestroyOfAHeldStoryIsRefused)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->s).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 2, 300}), chl::CL_SUCCESS);
    chl::CatalogSnapshot const before = loadOrFail(*store);
    // The last row would delete a held story: refused, nothing changes.
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->s, 1, &deleted), chl::CL_ERR_ACQUIRED);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_EQ(describe(after), describe(before));
    EXPECT_EQ(describeDestroys(after), describeDestroys(before));
    EXPECT_EQ(describeAcquisitions(after), describeAcquisitions(before));
}

TYPED_TEST(CatalogStoreV2, PendingStopsRoundTrip)
{
    auto* store = this->store.get();
    chl::CatalogPendingStop const keeper{this->s, 2, 1, "ofi+tcp://127.0.0.1:6666"};
    chl::CatalogPendingStop const otherKeeper{this->s, 2, 1, "ofi+tcp://127.0.0.1:6667"};
    chl::CatalogPendingStop const grapher{this->s, 2, 2, "ofi+tcp://127.0.0.1:9999"};
    chl::CatalogPendingStop const player{this->u, 3, 3, "ofi+tcp://127.0.0.1:8888"};
    ASSERT_EQ(store->insertPendingStops({keeper, otherKeeper, grapher}), chl::CL_SUCCESS);
    // A stop already owed is kept as it is.
    ASSERT_EQ(store->insertPendingStops({player, keeper}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertPendingStops({}), chl::CL_SUCCESS);

    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describeStops(loadOrFail(*store))),
              sorted({stop(keeper), stop(otherKeeper), stop(grapher), stop(player)}));

    EXPECT_EQ(store->deletePendingStop(this->s, 2, 1, keeper.endpoint), chl::CL_SUCCESS);
    EXPECT_EQ(store->deletePendingStop(this->s, 2, 1, keeper.endpoint), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->deletePendingStop(this->s, 3, 2, grapher.endpoint), chl::CL_ERR_NOT_EXIST);
    // The stop is owed to the process whatever happens to the story.
    EXPECT_EQ(store->deleteChronicle(this->d), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describeStops(loadOrFail(*this->store))),
              sorted({stop(otherKeeper), stop(grapher), stop(player)}));
}

TYPED_TEST(CatalogStoreV2, PendingRowsOnlyForTheGroupsGiven)
{
    auto* store = this->store.get();
    EXPECT_EQ(store->destroyStoryPending(this->s, "c", "s", {2}), chl::CL_SUCCESS);
    // A registered grapher for every group: only the flag.
    EXPECT_EQ(store->destroyStoryPending(this->u, "d", "u", {}), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot snapshot = loadOrFail(*store);
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"c/s@2"});
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d", "c/s*", "c/t", "d/u*"}));

    // A chronicle's destroy writes rows for each of its stories, a row already
    // stored is kept, and the chronicle is flagged; it covers s's own
    // unconfirmed destroy, so s's flag goes to None.
    EXPECT_EQ(store->destroyChroniclePending(this->c, {1, 2}), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    snapshot = loadOrFail(*store);
    EXPECT_EQ(sorted(describeDestroys(snapshot)), sorted({"c/s@1", "c/s@2", "c/t@1", "c/t@2"}));
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c*", "d", "c/s", "c/t", "d/u*"}));

    // Refusals change nothing.
    EXPECT_EQ(store->destroyStoryPending(this->t, "c", "other", {3}), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(store->destroyStoryPending(chl::storyIdOf("c", "missing"), "c", "missing", {3}), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->destroyChroniclePending(chl::catalogChronicleIdOf("missing"), {3}), chl::CL_ERR_NOT_EXIST);
    // A story or chronicle with pending rows cannot be deleted.
    EXPECT_EQ(store->deleteStory(this->s), chl::CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(store->deleteChronicle(this->c), chl::CL_ERR_DESTROY_PENDING);
    chl::CatalogSnapshot const after = loadOrFail(*store);
    EXPECT_EQ(describe(after), describe(snapshot));
    EXPECT_EQ(describeDestroys(after), describeDestroys(snapshot));
}

TYPED_TEST(CatalogStoreV2, DestroyStoryPendingWithAnUnknownGroupChangesNothing)
{
    auto& store = *this->store;
    // Group 9 is not stored: neither the flag nor the row for group 1 is applied.
    EXPECT_EQ(store.destroyStoryPending(this->s, "c", "s", {1, 9}), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.destroyChroniclePending(this->c, {1, 9}), chl::CL_ERR_INVALID_ARG);
    this->reopen();
    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d", "c/s", "c/t", "d/u"}));
}

TYPED_TEST(CatalogStoreV2, SetDestroyConfirmedMovesOnlyAFlaggedRow)
{
    auto* store = this->store.get();
    EXPECT_EQ(store->setDestroyConfirmed(this->s).status, chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->setDestroyConfirmed(chl::storyIdOf("c", "missing")).status, chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->setChronicleDestroyConfirmed(chl::catalogChronicleIdOf("missing")).status, chl::CL_ERR_NOT_EXIST);
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyChroniclePending(this->d, {2}), chl::CL_SUCCESS);
    auto confirmedStory = store->setDestroyConfirmed(this->s);
    EXPECT_EQ(confirmedStory.status, chl::CL_SUCCESS);
    EXPECT_TRUE(confirmedStory.hasPendingRows);
    auto confirmedChronicle = store->setChronicleDestroyConfirmed(this->d);
    EXPECT_EQ(confirmedChronicle.status, chl::CL_SUCCESS);
    EXPECT_TRUE(confirmedChronicle.hasPendingRows);
    this->reopen();
    store = this->store.get();
    // The state survives a reopen; a v1-style set back to unconfirmed works.
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d**", "c/s**", "c/t", "d/u"}));
    EXPECT_EQ(store->setStoryDestroyPending(this->s, true), chl::CL_SUCCESS);
    EXPECT_EQ(store->setChronicleDestroyPending(this->d, false), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d", "c/s*", "c/t", "d/u"}));
}

TYPED_TEST(CatalogStoreV2, LastPendingRowDeletesTheCatalogRowOnlyAtState2)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1, 2}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::StoryAndChronicle;

    EXPECT_EQ(store->deletePendingDestroy(this->s, 1, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    EXPECT_EQ(store->deletePendingDestroy(this->s, 1, &deleted), chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 2, nullptr), chl::CL_ERR_NOT_EXIST);
    // State 1: a registered grapher has not confirmed, so the last row goes
    // alone and the story keeps its row and flag for #750's resend.
    EXPECT_EQ(store->deletePendingDestroy(this->s, 2, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot snapshot = loadOrFail(*store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d", "c/s*", "c/t", "d/u"}));

    // State 2: the last row deletes the story; the chronicle was not being
    // destroyed, so it stays.
    ASSERT_EQ(store->destroyStoryPending(this->t, "c", "t", {1, 2}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->t).status, chl::CL_SUCCESS);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 1, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    // One row left: the name is still held and cannot be created again.
    EXPECT_EQ(insertStory(*store, "c", "t"), chl::CL_ERR_STORY_EXISTS);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 2, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Story);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d", "c/s*", "d/u"}));
    // The name can be created again, without the flag.
    EXPECT_EQ(insertStory(*store, "c", "t"), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d", "c/s*", "c/t", "d/u"}));
}

TYPED_TEST(CatalogStoreV2, ConfirmedChronicleGoesWithItsLastStory)
{
    auto* store = this->store.get();
    // A chronicle destroy at state 1: its stories' last rows go alone.
    ASSERT_EQ(store->destroyChroniclePending(this->d, {3}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->u, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d*", "c/s", "c/t", "d/u"}));

    // At state 2 the chronicle's flag deletes each story with its last row,
    // and the chronicle with the last story. Until then the chronicle stays,
    // flagged, while another story keeps it.
    ASSERT_EQ(store->destroyChroniclePending(this->c, {1, 2}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_SUCCESS);
    EXPECT_EQ(insertChronicle(*store, "c"), chl::CL_ERR_CHRONICLE_EXISTS);
    EXPECT_EQ(store->deletePendingDestroy(this->s, 1, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    EXPECT_EQ(store->deletePendingDestroy(this->s, 2, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Story);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c**", "d*", "c/t", "d/u"}));
    EXPECT_EQ(store->deletePendingDestroy(this->t, 1, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 2, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"d*", "d/u"}));
    EXPECT_EQ(insertChronicle(*this->store, "c"), chl::CL_SUCCESS);
}

TYPED_TEST(CatalogStoreV2, ForgetGroupDropsItsPendingRows)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1, 2}), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(this->u, "d", "u", {1}), chl::CL_SUCCESS);
    chl::CatalogPendingStop const inOne{this->t, 1, 1, "ofi+tcp://127.0.0.1:6666"};
    chl::CatalogPendingStop const inTwo{this->t, 2, 1, "ofi+tcp://127.0.0.1:6667"};
    // A stop for a group that is not stored is dropped too.
    chl::CatalogPendingStop const inFive{this->t, 5, 1, "ofi+tcp://127.0.0.1:6668"};
    ASSERT_EQ(store->insertPendingStops({inOne, inTwo, inFive}), chl::CL_SUCCESS);

    EXPECT_EQ(store->forgetRecordingGroup(1), chl::CL_SUCCESS);
    EXPECT_EQ(store->forgetRecordingGroup(5), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot const snapshot = loadOrFail(*store);
    EXPECT_EQ(snapshot.recording_groups, (std::vector<chl::RecordingGroupId>{2, 3}));
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"c/s@2"});
    EXPECT_EQ(describeStops(snapshot), std::vector<std::string>{stop(inTwo)});
    // u lost its only row at state 1; its catalog row and flag stay for
    // #750's path.
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d", "c/s*", "c/t", "d/u*"}));

    EXPECT_EQ(store->forgetRecordingGroup(1), chl::CL_ERR_NOT_EXIST);
    // A forgotten group is unknown to a destroy until it registers again.
    EXPECT_EQ(store->destroyStoryPending(this->t, "c", "t", {1}), chl::CL_ERR_INVALID_ARG);
    ASSERT_EQ(store->insertRecordingGroup(1), chl::CL_SUCCESS);
    EXPECT_EQ(store->destroyStoryPending(this->t, "c", "t", {1}), chl::CL_SUCCESS);
}

// A story destroyed on its own inside a chronicle whose destroy is already
// confirmed: its own destroy is unconfirmed, so its last row never deletes it.
TYPED_TEST(CatalogStoreV2, UnconfirmedStoryInAConfirmedChronicleKeepsItsRow)
{
    auto* store = this->store.get();
    chl::StoryId const v = chl::storyIdOf("d", "v");
    // The chronicle destroy of d: a row for u with group 2, then confirmed by
    // every registered grapher.
    ASSERT_EQ(store->destroyChroniclePending(this->d, {2}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->d).status, chl::CL_SUCCESS);
    // A story v is created in d and destroyed with group 3 not registered;
    // its registered grapher has not confirmed.
    ASSERT_EQ(insertStory(*store, "d", "v"), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(v, "d", "v", {3}), chl::CL_SUCCESS);

    // Group 2 reports u: u goes, d stays for v.
    auto deleted = chl::PendingDestroyDeleted::Row;
    EXPECT_EQ(store->deletePendingDestroy(this->u, 2, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Story);
    // Group 3 reports v: only the row goes; v keeps its row and flag.
    deleted = chl::PendingDestroyDeleted::StoryAndChronicle;
    EXPECT_EQ(store->deletePendingDestroy(v, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    this->reopen();
    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d**", "c/s", "c/t", "d/v*"}));

    // forgetRecordingGroup follows the same rule.
    ASSERT_EQ(this->store->destroyStoryPending(v, "d", "v", {1}), chl::CL_SUCCESS);
    EXPECT_EQ(this->store->forgetRecordingGroup(1), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "d**", "c/s", "c/t", "d/v*"}));
}

TYPED_TEST(CatalogStoreV2, ForgetGroupDeletesConfirmedStoriesItLeavesWithoutRows)
{
    auto* store = this->store.get();
    // s at state 2 with rows for groups 1 and 2; t at state 2 with a row for
    // group 1 only; u's chronicle d at state 2 with a row for group 1 only.
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1, 2}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->s).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(this->t, "c", "t", {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->t).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyChroniclePending(this->d, {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->d).status, chl::CL_SUCCESS);

    EXPECT_EQ(store->forgetRecordingGroup(1), chl::CL_SUCCESS);
    this->reopen();
    chl::CatalogSnapshot const snapshot = loadOrFail(*this->store);
    // s keeps its row for group 2; t and the chronicle d with u are deleted.
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"c/s@2"});
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "c/s**"}));
}

// A story destroyed on its own, with group 3 unregistered and the registered
// grapher timing out, and then its chronicle: the chronicle's destroy covers
// the story's, so the chronicle's flag finishes both when group 3 reports.
TYPED_TEST(CatalogStoreV2, ChronicleDestroyCoversAStoryLeftUnconfirmed)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->u, "d", "u", {3}), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d", "c/s", "c/t", "d/u*"}));
    ASSERT_EQ(store->destroyChroniclePending(this->d, {3}), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    // u's own flag went to None in the chronicle destroy's transaction; its
    // row for group 3 is kept, once.
    chl::CatalogSnapshot const snapshot = loadOrFail(*store);
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d*", "c/s", "c/t", "d/u"}));
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"d/u@3"});

    // Every registered grapher confirms the chronicle destroy; then group 3
    // reports u, which deletes u and the chronicle.
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->d).status, chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Row;
    EXPECT_EQ(store->deletePendingDestroy(this->u, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_TRUE(after.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(after)), sorted({"c", "c/s", "c/t"}));
    EXPECT_EQ(insertChronicle(*this->store, "d"), chl::CL_SUCCESS);
}

// A chronicle destroy keeps a story's own Confirmed flag, and clears only an
// Unconfirmed one.
TYPED_TEST(CatalogStoreV2, ChronicleDestroyKeepsAStoryConfirmed)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->s).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(this->t, "c", "t", {}), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyChroniclePending(this->c, {}), chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c*", "d", "c/s**", "c/t", "d/u"}));

    // s's row keeps the chronicle; its report deletes s, and t, which has no
    // row and is covered by the chronicle's destroy, goes with the chronicle.
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Row;
    EXPECT_EQ(store->deletePendingDestroy(this->s, 1, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"d", "d/u"}));
}

// The race in which a grapher's report deletes the last row while the flag is
// still Unconfirmed, before every registered grapher's confirmation is
// recorded: the flag stays Unconfirmed, so it is not Confirmed with no row
// left, and the caller deletes the name itself.
TYPED_TEST(CatalogStoreV2, ConfirmAfterTheLastRowWentLeavesTheFlag)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {3}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->s, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    auto confirmedStory = store->setDestroyConfirmed(this->s);
    EXPECT_EQ(confirmedStory.status, chl::CL_SUCCESS);
    EXPECT_FALSE(confirmedStory.hasPendingRows);

    ASSERT_EQ(store->destroyChroniclePending(this->d, {3}), chl::CL_SUCCESS);
    EXPECT_EQ(store->deletePendingDestroy(this->u, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    auto confirmedChronicle = store->setChronicleDestroyConfirmed(this->d);
    EXPECT_EQ(confirmedChronicle.status, chl::CL_SUCCESS);
    EXPECT_FALSE(confirmedChronicle.hasPendingRows);

    // A flag that is None is still CL_ERR_NOT_EXIST, rows or not.
    EXPECT_EQ(store->setDestroyConfirmed(this->t).status, chl::CL_ERR_NOT_EXIST);
    EXPECT_EQ(store->setDestroyConfirmed(this->u).status, chl::CL_ERR_NOT_EXIST);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "d*", "c/s*", "c/t", "d/u"}));

    // The caller deletes the names directly.
    EXPECT_EQ(store->deleteStory(this->s), chl::CL_SUCCESS);
    EXPECT_EQ(store->deleteChronicle(this->d), chl::CL_SUCCESS);
    this->reopen();
    EXPECT_EQ(sorted(describe(loadOrFail(*this->store))), sorted({"c", "c/t"}));
}

// The chronicle destroy with group 3 unregistered and the registered grapher
// timing out: group 3 reports s while the flag is Unconfirmed, then the
// registered graphers confirm while t's row remains. t's report then deletes
// the chronicle with both stories, rather than leaving s, which has no row
// left, to keep the chronicle forever.
TYPED_TEST(CatalogStoreV2, ChronicleGoesWithAStoryWhoseRowWentBeforeTheConfirm)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyChroniclePending(this->c, {3}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->s, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c**", "d", "c/s", "c/t", "d/u"}));

    // s, the story without a row, is held: the report is refused and changes
    // nothing.
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 3, 300}), chl::CL_SUCCESS);
    chl::CatalogSnapshot const before = loadOrFail(*store);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 3, &deleted), chl::CL_ERR_ACQUIRED);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    EXPECT_EQ(describe(loadOrFail(*store)), describe(before));
    EXPECT_EQ(describeDestroys(loadOrFail(*store)), std::vector<std::string>{"c/t@3"});

    ASSERT_EQ(store->deleteAcquisition(this->s, 7), chl::CL_SUCCESS);
    EXPECT_EQ(store->deletePendingDestroy(this->t, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_TRUE(after.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(after)), sorted({"d", "d/u"}));

    // forgetRecordingGroup finishes a chronicle the same way.
    ASSERT_EQ(insertStory(*this->store, "d", "v"), chl::CL_SUCCESS);
    ASSERT_EQ(this->store->destroyChroniclePending(this->d, {3}), chl::CL_SUCCESS);
    EXPECT_EQ(this->store->deletePendingDestroy(chl::storyIdOf("d", "v"), 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    ASSERT_EQ(this->store->setChronicleDestroyConfirmed(this->d).status, chl::CL_SUCCESS);
    EXPECT_EQ(this->store->forgetRecordingGroup(3), chl::CL_SUCCESS);
    this->reopen();
    chl::CatalogSnapshot const forgotten = loadOrFail(*this->store);
    EXPECT_TRUE(forgotten.chronicles.empty());
    EXPECT_TRUE(forgotten.stories.empty());
}

// The chronicle c is destroyed with group 3 unregistered, then its story s on
// its own, which keeps the row for group 3 and sets s to 1. Group 3 reports s
// while s is at 1, so only the row goes. When the registered graphers confirm
// the chronicle, its confirm covers s too, so t's report finishes both.
TYPED_TEST(CatalogStoreV2, ChronicleConfirmCoversAStoryDestroyedAfterIt)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyChroniclePending(this->c, {3}), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {3}), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describeDestroys(loadOrFail(*store))), sorted({"c/s@3", "c/t@3"}));
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c*", "d", "c/s*", "c/t", "d/u"}));
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->s, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);

    // t's row remains, so the chronicle goes to 2, and s goes to 0 in the
    // same transaction.
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c**", "d", "c/s", "c/t", "d/u"}));
    EXPECT_EQ(store->deletePendingDestroy(this->t, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_TRUE(after.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(after)), sorted({"d", "d/u"}));
}

// The same, but group 3 reports t first, so s's row is the only one left when
// the chronicle is confirmed.
TYPED_TEST(CatalogStoreV2, ChronicleConfirmCoversAStoryWhoseRowIsTheLast)
{
    auto* store = this->store.get();
    ASSERT_EQ(store->destroyChroniclePending(this->c, {3}), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {3}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Story;
    EXPECT_EQ(store->deletePendingDestroy(this->t, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::Row);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->c).status, chl::CL_SUCCESS);
    this->reopen();
    store = this->store.get();
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c**", "d", "c/s", "c/t", "d/u"}));
    EXPECT_EQ(describeDestroys(loadOrFail(*store)), std::vector<std::string>{"c/s@3"});
    // s's report deletes s and the chronicle with t, which has no row.
    EXPECT_EQ(store->deletePendingDestroy(this->s, 3, &deleted), chl::CL_SUCCESS);
    EXPECT_EQ(deleted, chl::PendingDestroyDeleted::StoryAndChronicle);
    this->reopen();
    chl::CatalogSnapshot const after = loadOrFail(*this->store);
    EXPECT_TRUE(after.pending_destroys.empty());
    EXPECT_EQ(sorted(describe(after)), sorted({"d", "d/u"}));
}

// forgetRecordingGroup refuses, changing nothing, when it would delete a held
// story, by the story's own flag 2 or with its chronicle at 2. A held story
// at 1 only loses its rows.
TYPED_TEST(CatalogStoreV2, ForgetGroupRefusesToDeleteAHeldStory)
{
    auto* store = this->store.get();
    // s at 2 with its only row for group 1, held by client 7.
    ASSERT_EQ(store->destroyStoryPending(this->s, "c", "s", {1}), chl::CL_SUCCESS);
    ASSERT_EQ(store->setDestroyConfirmed(this->s).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->s, 7, 1, 300}), chl::CL_SUCCESS);
    chl::CatalogPendingStop const owed{this->t, 1, 1, "ofi+tcp://127.0.0.1:6666"};
    ASSERT_EQ(store->insertPendingStops({owed}), chl::CL_SUCCESS);
    chl::CatalogSnapshot const before = loadOrFail(*store);
    EXPECT_EQ(store->forgetRecordingGroup(1), chl::CL_ERR_ACQUIRED);
    this->reopen();
    store = this->store.get();
    chl::CatalogSnapshot snapshot = loadOrFail(*store);
    EXPECT_EQ(snapshot.recording_groups, (std::vector<chl::RecordingGroupId>{1, 2, 3}));
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"c/s@1"});
    EXPECT_EQ(describeStops(snapshot), std::vector<std::string>{stop(owed)});
    EXPECT_EQ(describe(snapshot), describe(before));
    EXPECT_EQ(describeAcquisitions(snapshot), describeAcquisitions(before));
    // Once released, the forget deletes s.
    ASSERT_EQ(store->deleteAcquisition(this->s, 7), chl::CL_SUCCESS);
    EXPECT_EQ(store->forgetRecordingGroup(1), chl::CL_SUCCESS);
    snapshot = loadOrFail(*store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_TRUE(snapshot.pending_stops.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "d", "c/t", "d/u"}));

    // d at 2 with u's row for group 2 and a story v without a row, held: the
    // forget would delete d with u and v, so it is refused.
    chl::StoryId const v = chl::storyIdOf("d", "v");
    ASSERT_EQ(insertStory(*store, "d", "v"), chl::CL_SUCCESS);
    ASSERT_EQ(store->destroyChroniclePending(this->d, {2}), chl::CL_SUCCESS);
    auto deleted = chl::PendingDestroyDeleted::Story;
    ASSERT_EQ(store->deletePendingDestroy(v, 2, &deleted), chl::CL_SUCCESS);
    ASSERT_EQ(store->setChronicleDestroyConfirmed(this->d).status, chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({v, 7, 2, 300}), chl::CL_SUCCESS);
    chl::CatalogSnapshot const held = loadOrFail(*store);
    EXPECT_EQ(store->forgetRecordingGroup(2), chl::CL_ERR_ACQUIRED);
    this->reopen();
    store = this->store.get();
    snapshot = loadOrFail(*store);
    EXPECT_EQ(snapshot.recording_groups, (std::vector<chl::RecordingGroupId>{2, 3}));
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"d/u@2"});
    EXPECT_EQ(describe(snapshot), describe(held));
    ASSERT_EQ(store->deleteAcquisition(v, 7), chl::CL_SUCCESS);
    EXPECT_EQ(store->forgetRecordingGroup(2), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(*store))), sorted({"c", "c/t"}));

    // t at 1, held: the forget drops its row and t keeps its flag and hold.
    ASSERT_EQ(store->destroyStoryPending(this->t, "c", "t", {3}), chl::CL_SUCCESS);
    ASSERT_EQ(store->insertAcquisition({this->t, 7, 3, 300}), chl::CL_SUCCESS);
    EXPECT_EQ(store->forgetRecordingGroup(3), chl::CL_SUCCESS);
    this->reopen();
    snapshot = loadOrFail(*this->store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_TRUE(snapshot.recording_groups.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "c/t*"}));
    EXPECT_EQ(describeAcquisitions(snapshot), std::vector<std::string>{acquisition("c", "t", 7, 3, 300)});
}

TEST(SqliteCatalogStore, VersionOneMigratesToThree)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    std::string const cid = sqlId(chl::catalogChronicleIdOf("c"));
    // A version 1 file as the version 1 store wrote it, with a flagged chronicle and story.
    std::string v1 = "CREATE TABLE schema_version(version INTEGER NOT NULL);"
                     "INSERT INTO schema_version(version) VALUES (1);"
                     "CREATE TABLE chronicles(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL,"
                     " destroy_pending INTEGER NOT NULL DEFAULT 0);"
                     "CREATE TABLE stories(id INTEGER PRIMARY KEY,"
                     " chronicle_id INTEGER NOT NULL REFERENCES chronicles(id), name TEXT NOT NULL,"
                     " destroy_pending INTEGER NOT NULL DEFAULT 0, UNIQUE(chronicle_id, name));";
    v1 += "INSERT INTO chronicles(id, name, destroy_pending) VALUES (" + cid + ", 'c', 1);";
    v1 += "INSERT INTO stories(id, chronicle_id, name, destroy_pending) VALUES (" + sqlId(chl::storyIdOf("c", "s")) +
          ", " + cid + ", 's', 1);";
    v1 += "INSERT INTO stories(id, chronicle_id, name) VALUES (" + sqlId(chl::storyIdOf("c", "t")) + ", " + cid +
          ", 't');";
    rawExec(file, v1);
    auto const microseconds = []() -> uint64_t
    {
        return std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                .count();
    };
    auto const before = microseconds();
    uint64_t after = 0;
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        after = microseconds();
        EXPECT_EQ(sorted(describe(loadOrFail(store))), sorted({"c*", "c/s*", "c/t"}));
        // The new tables are there.
        ASSERT_EQ(store.insertRecordingGroup(1), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertClient(7), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertAcquisition({chl::storyIdOf("c", "t"), 7, 1, 300}), chl::CL_SUCCESS);
        ASSERT_EQ(store.destroyStoryPending(chl::storyIdOf("c", "s"), "c", "s", {1}), chl::CL_SUCCESS);
    }
    {
        sqlite3* db = nullptr;
        ASSERT_EQ(sqlite3_open(file.c_str(), &db), SQLITE_OK);
        sqlite3_stmt* stmt = nullptr;
        ASSERT_EQ(sqlite3_prepare_v2(db, "SELECT version FROM schema_version", -1, &stmt, nullptr), SQLITE_OK);
        ASSERT_EQ(sqlite3_step(stmt), SQLITE_ROW);
        EXPECT_EQ(sqlite3_column_int(stmt, 0), 3);
        EXPECT_EQ(sqlite3_step(stmt), SQLITE_DONE);
        sqlite3_finalize(stmt);
        sqlite3_close(db);
    }
    EXPECT_EQ(chl::SqliteCatalogStore::SCHEMA_VERSION, 3);
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    chl::CatalogSnapshot const snapshot = loadOrFail(store);
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c*", "c/s*", "c/t"}));
    EXPECT_EQ(describeAcquisitions(snapshot), std::vector<std::string>{acquisition("c", "t", 7, 1, 300)});
    EXPECT_EQ(describeDestroys(snapshot), std::vector<std::string>{"c/s@1"});

    ASSERT_EQ(store.setChronicleDestroyPending(chl::catalogChronicleIdOf("c"), false), chl::CL_SUCCESS);
    auto claim = store.claimTask({"c", "task", "holder", 5, "", "first"}, 1);
    ASSERT_EQ(claim.status, chl::CL_SUCCESS);
    ASSERT_TRUE(claim.claim);
    // The migration started the numbers at the Unix time in microseconds.
    EXPECT_GE(claim.claim->number, before);
    EXPECT_LE(claim.claim->number, after + 1);
}

// A version 2 file written before the clients table had lease_secs: open
// adds the column, the stored client loads with lease 0, and a new client's
// lease is stored and loads again.
TEST(SqliteCatalogStore, VersionTwoClientsTableGainsLeaseSecs)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    }
    rawExec(file,
            "DROP TABLE task_claims;"
            "DELETE FROM sqlite_sequence WHERE name='task_claims';"
            "UPDATE schema_version SET version=2;"
            "DROP TABLE clients;"
            "CREATE TABLE clients(client_id INTEGER PRIMARY KEY);"
            "INSERT INTO clients(client_id) VALUES (7);");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot const snapshot = loadOrFail(store);
        ASSERT_EQ(snapshot.clients.size(), 1u);
        EXPECT_EQ(snapshot.clients[0].client, 7u);
        EXPECT_EQ(snapshot.clients[0].lease_secs, 0u);
        ASSERT_EQ(store.insertClient(8, 300), chl::CL_SUCCESS);
    }
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    std::map<chl::ClientId, uint32_t> leases;
    for(auto const& row: loadOrFail(store).clients) leases[row.client] = row.lease_secs;
    EXPECT_EQ(leases, (std::map<chl::ClientId, uint32_t>{{7, 0}, {8, 300}}));
}

TEST(SqliteCatalogStore, DestroyStoryPendingIsOneTransaction)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    chl::StoryId const sid = chl::storyIdOf("c", "s");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "t"), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertRecordingGroup(1), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertRecordingGroup(2), chl::CL_SUCCESS);
    }
    // The row for group 2 fails after the flag and the row for group 1 were
    // written; likewise the second of two pending stops.
    rawExec(file,
            "CREATE TRIGGER fail_group_two BEFORE INSERT ON pending_destroys"
            " WHEN NEW.group_id = 2 BEGIN SELECT RAISE(ABORT, 'injected'); END;"
            "CREATE TRIGGER fail_role_two BEFORE INSERT ON pending_stops"
            " WHEN NEW.role = 2 BEGIN SELECT RAISE(ABORT, 'injected'); END;");
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(store.destroyStoryPending(sid, "c", "s", {1, 2}), chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(store.destroyChroniclePending(chl::catalogChronicleIdOf("c"), {1, 2}), chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(store.insertPendingStops({{sid, 1, 1, "a"}, {sid, 1, 2, "b"}}), chl::CL_ERR_UNKNOWN);
    chl::CatalogSnapshot const snapshot = loadOrFail(store);
    EXPECT_TRUE(snapshot.pending_destroys.empty());
    EXPECT_TRUE(snapshot.pending_stops.empty());
    EXPECT_EQ(sorted(describe(snapshot)), sorted({"c", "c/s", "c/t"}));
    // The store still works for a call the trigger lets through.
    EXPECT_EQ(store.destroyStoryPending(sid, "c", "s", {1}), chl::CL_SUCCESS);
    EXPECT_EQ(describeDestroys(loadOrFail(store)), std::vector<std::string>{"c/s@1"});
}

TEST(SqliteCatalogStore, OrphanAcquisitionIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }
    // An acquisition by a client that is not stored. Only a connection with
    // foreign keys off can write it.
    rawExec(file,
            "PRAGMA foreign_keys=OFF; INSERT INTO acquisitions(story_id, client_id, recording_group, lease_secs)"
            " VALUES (" +
                    sqlId(chl::storyIdOf("c", "s")) + ", 99, 1, 300)");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF);
        EXPECT_TRUE(snapshot.chronicles.empty());
        EXPECT_TRUE(snapshot.acquisitions.empty());
    }
    rawExec(file, "DELETE FROM acquisitions");
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(store))), sorted({"c", "c/s"}));
}

TEST(SqliteCatalogStore, UnknownDestroyStateIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }
    for(char const* sql: {"UPDATE stories SET destroy_pending = 3", "UPDATE chronicles SET destroy_pending = -1"})
    {
        rawExec(file, "UPDATE stories SET destroy_pending = 0; UPDATE chronicles SET destroy_pending = 0");
        rawExec(file, sql);
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF) << sql;
        EXPECT_TRUE(snapshot.chronicles.empty());
    }
}

TEST(SqliteCatalogStore, RecordingWithoutAcquisitionIsRefused)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }
    // A roster for a story nobody holds, written behind the store's back.
    rawExec(file,
            "INSERT INTO recordings(story_id, group_id, player_protocol, player_ip, player_port, player_provider)"
            " VALUES (" +
                    sqlId(chl::storyIdOf("c", "s")) + ", 1, 'ofi+tcp', 2130706433, 4000, 1)");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        chl::CatalogSnapshot snapshot = filledSnapshot();
        EXPECT_EQ(store.load(snapshot), chl::CL_ERR_INVALID_CONF);
        EXPECT_TRUE(snapshot.chronicles.empty());
        EXPECT_TRUE(snapshot.recordings.empty());
    }
    rawExec(file, "DELETE FROM recordings");
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    EXPECT_EQ(sorted(describe(loadOrFail(store))), sorted({"c", "c/s"}));
}

TEST(SqliteCatalogStore, StopsOfTheLastReleaseAreOneTransaction)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    chl::StoryId const sid = chl::storyIdOf("c", "s");
    auto const roster = chl::CatalogRecording{sid, 2, {chl::KeeperIdCard(2, service(4001))}, service(4000)};
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertClient(7), chl::CL_SUCCESS);
        ASSERT_EQ(store.insertAcquisition({sid, 7, 2, 300}), chl::CL_SUCCESS);
        ASSERT_EQ(store.upsertRecording(roster), chl::CL_SUCCESS);
    }
    // The second stop row fails after the acquisition and the recording were
    // deleted and the first stop was written.
    rawExec(file,
            "CREATE TRIGGER fail_role_two BEFORE INSERT ON pending_stops"
            " WHEN NEW.role = 2 BEGIN SELECT RAISE(ABORT, 'injected'); END;");
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    std::vector<chl::CatalogPendingStop> const stops{{sid, 2, 1, "keeper"}, {sid, 2, 2, "grapher"}};
    EXPECT_EQ(store.deleteAcquisition(sid, 7, stops), chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(store.deleteAcquisitionsOfClient(7, stops), chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(store.deleteClient(7, stops), chl::CL_ERR_UNKNOWN);
    chl::CatalogSnapshot const snapshot = loadOrFail(store);
    EXPECT_EQ(describeAcquisitions(snapshot), std::vector<std::string>{acquisition("c", "s", 7, 2, 300)});
    EXPECT_EQ(describeRecordings(snapshot), std::vector<std::string>{recording(roster)});
    EXPECT_EQ(clientIds(snapshot), std::vector<chl::ClientId>{7});
    EXPECT_TRUE(snapshot.pending_stops.empty());
    // The same release with a stop the trigger lets through commits.
    EXPECT_EQ(store.deleteAcquisition(sid, 7, {stops.front()}), chl::CL_SUCCESS);
    chl::CatalogSnapshot const after = loadOrFail(store);
    EXPECT_TRUE(after.acquisitions.empty());
    EXPECT_TRUE(after.recordings.empty());
    EXPECT_EQ(describeStops(after), std::vector<std::string>{stop(stops.front())});
}

TEST(SqliteCatalogStore, FailedMigrationLeavesVersionOne)
{
    TempDir dir;
    fs::path const file = dir.path() / "catalog.sqlite";
    std::string const cid = sqlId(chl::catalogChronicleIdOf("c"));
    // A version 1 file holding a table named like one of version 2's indexes,
    // so the migration fails part way through.
    std::string v1 = "CREATE TABLE schema_version(version INTEGER NOT NULL);"
                     "INSERT INTO schema_version(version) VALUES (1);"
                     "CREATE TABLE chronicles(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL,"
                     " destroy_pending INTEGER NOT NULL DEFAULT 0);"
                     "CREATE TABLE stories(id INTEGER PRIMARY KEY,"
                     " chronicle_id INTEGER NOT NULL REFERENCES chronicles(id), name TEXT NOT NULL,"
                     " destroy_pending INTEGER NOT NULL DEFAULT 0, UNIQUE(chronicle_id, name));"
                     "CREATE TABLE acquisitions_by_client(x INTEGER);";
    v1 += "INSERT INTO chronicles(id, name, destroy_pending) VALUES (" + cid + ", 'c', 1);";
    v1 += "INSERT INTO stories(id, chronicle_id, name) VALUES (" + sqlId(chl::storyIdOf("c", "s")) + ", " + cid +
          ", 's');";
    rawExec(file, v1);
    {
        chl::SqliteCatalogStore store(file.string());
        EXPECT_EQ(store.open(), chl::CL_ERR_INVALID_CONF);
    }
    sqlite3* db = nullptr;
    ASSERT_EQ(sqlite3_open(file.c_str(), &db), SQLITE_OK);
    auto count = [db](char const* sql)
    {
        sqlite3_stmt* stmt = nullptr;
        EXPECT_EQ(sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr), SQLITE_OK);
        EXPECT_EQ(sqlite3_step(stmt), SQLITE_ROW);
        int const value = sqlite3_column_int(stmt, 0);
        sqlite3_finalize(stmt);
        return value;
    };
    EXPECT_EQ(count("SELECT version FROM schema_version"), 1);
    EXPECT_EQ(count("SELECT count(*) FROM chronicles WHERE name = 'c' AND destroy_pending = 1"), 1);
    EXPECT_EQ(count("SELECT count(*) FROM stories"), 1);
    // None of version 2's tables was left behind.
    EXPECT_EQ(count("SELECT count(*) FROM sqlite_master WHERE name IN ('recording_groups', 'clients', "
                    "'acquisitions', 'recordings', 'recording_keepers', 'pending_destroys', 'pending_stops')"),
              0);
    sqlite3_close(db);
}

TEST(SqliteCatalogStore, StoryIncarnationSurvivesReopenAndChangesOnRecreate)
{
    TempDir dir;
    auto file = dir.path() / "catalog.sqlite";
    auto id = chl::storyIdOf("c", "s");
    chl::StoryIncarnation original;
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(insertChronicle(store, "c"), chl::CL_SUCCESS);
        ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    }
    // A catalog written before the player tracked story incarnations.
    rawExec(file,
            "DROP TRIGGER assign_story_incarnation; DROP TABLE story_incarnations; DROP TABLE story_roster_catalog;");
    {
        chl::SqliteCatalogStore store(file.string());
        ASSERT_EQ(store.open(), chl::CL_SUCCESS);
        ASSERT_EQ(store.storyIncarnation(id, original), chl::CL_SUCCESS);
        ASSERT_GT(original.number, 0u);
        ASSERT_FALSE(original.catalog.empty());
    }
    chl::SqliteCatalogStore store(file.string());
    ASSERT_EQ(store.open(), chl::CL_SUCCESS);
    auto snapshot = loadOrFail(store);
    ASSERT_EQ(snapshot.stories.size(), 1u);
    EXPECT_EQ(snapshot.stories.front().incarnation.number, original.number);
    EXPECT_EQ(snapshot.stories.front().incarnation.catalog, original.catalog);
    EXPECT_GT(snapshot.stories.front().incarnation.visorRun, original.visorRun);
    ASSERT_EQ(store.deleteStory(id), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(store, "c", "s"), chl::CL_SUCCESS);
    chl::StoryIncarnation recreated;
    ASSERT_EQ(store.storyIncarnation(id, recreated), chl::CL_SUCCESS);
    EXPECT_GT(recreated.number, original.number);
    EXPECT_EQ(recreated.catalog, original.catalog);
    EXPECT_EQ(recreated.visorRun, snapshot.stories.front().incarnation.visorRun);

    chl::SqliteCatalogStore replacement((dir.path() / "replacement.sqlite").string());
    ASSERT_EQ(replacement.open(), chl::CL_SUCCESS);
    ASSERT_EQ(insertChronicle(replacement, "c"), chl::CL_SUCCESS);
    ASSERT_EQ(insertStory(replacement, "c", "s"), chl::CL_SUCCESS);
    chl::StoryIncarnation afterLoss;
    ASSERT_EQ(replacement.storyIncarnation(id, afterLoss), chl::CL_SUCCESS);
    EXPECT_NE(afterLoss.catalog, original.catalog);
    EXPECT_EQ(afterLoss.number, 1u);
}
