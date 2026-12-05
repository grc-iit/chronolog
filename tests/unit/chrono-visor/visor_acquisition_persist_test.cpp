// The visor commits each acquisition, the roster a story's first acquire
// fixes, and each client record to its catalog store, and rebuilds its client
// registry and the stories' holders from those rows at startup (visor
// persistence, PR 2). The graphers, keepers and player are the fake peers of
// admin_test_fixture.h, all in recording group 1.
#include "admin_test_fixture.h"

#include <algorithm>
#include <string>
#include <vector>

#include "recording_catalog_store.h"

namespace
{
CatalogAcquisition const* findAcquisition(CatalogSnapshot const& rows, StoryId story, ClientId client)
{
    for(auto const& a: rows.acquisitions)
        if(a.story == story && a.client == client)
            return &a;
    return nullptr;
}

CatalogRecording const* findRecording(CatalogSnapshot const& rows, StoryId story)
{
    for(auto const& r: rows.recordings)
        if(r.story == story)
            return &r;
    return nullptr;
}

bool hasClient(CatalogSnapshot const& rows, ClientId client)
{
    return std::any_of(rows.clients.begin(),
                       rows.clients.end(),
                       [&](CatalogClient const& c) { return c.client == client; });
}
} // namespace

class AcquisitionPersistence: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    StoryId const storyId = storyIdOf("chronicle", "story");
    void SetUp() override
    {
        AdminDeadline::SetUp();
        delays[1] = delays[2] = 0;
    }
    void load(VisorClientPortal& portal)
    {
        CatalogSnapshot loaded;
        ASSERT_EQ(portal.LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
    }
    void connect(VisorClientPortal& portal, ClientId client)
    {
        uint64_t offset = 0;
        ASSERT_EQ(portal.ClientConnect(0, client, offset), CL_SUCCESS);
    }
    // Rows of an earlier run: the chronicle and its story, and the clients.
    void storeStory(std::string const& chronicle, std::string const& story)
    {
        if(findChronicle(store->rows(), chronicle) == nullptr)
            ASSERT_EQ(store->inner.insertChronicle(chronicleId(chronicle), chronicle), CL_SUCCESS);
        ASSERT_EQ(store->inner.insertStory(storyIdOf(chronicle, story), chronicleId(chronicle), chronicle, story),
                  CL_SUCCESS);
    }
};

class VisorAcquisitions: public AcquisitionPersistence
{
};

class VisorClients: public AcquisitionPersistence
{
};

// The acquisition row is in the store before any start is sent. The grapher
// refuses its start, so the acquire answers CL_ERR_OUTCOME_UNCONFIRMED and the
// client still holds the story: the row stays.
TEST_P(VisorAcquisitions, RowCommittedBeforeTheStartIsSent)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    int startsAtCommit = -1;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("insertAcquisition", 0) == 0)
        {
            startsAtCommit = 0;
            for(auto const& c: starts) startsAtCommit += c.load();
        }
    };
    replies[0] = CL_ERR_UNKNOWN;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(startsAtCommit, 0);
    EXPECT_GT(starts[0].load(), 0);
    auto const rows = store->rows();
    auto row = findAcquisition(rows, storyId, 100);
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->group, 1u);
    EXPECT_EQ(row->lease_secs, portal.core()->leaseSecs);
    EXPECT_EQ(findRecording(rows, storyId), nullptr);
}

// An acquire refused before anything is sent leaves no acquisition row: no
// free slot for the starts, and a failed insert of the row itself, which
// answers CL_ERR_UNKNOWN with no start sent.
TEST_P(VisorAcquisitions, LocalRejectionDeletesTheRow)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    auto tokens = occupy(4, rpc::RpcDeadline::after(120ms));
    ASSERT_EQ(tokens.size(), 4u);
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_RPC_CAPACITY);
    tokens.clear();
    std::this_thread::sleep_for(10ms);
    EXPECT_TRUE(store->rows().acquisitions.empty());
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);

    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("insertAcquisition", 0) == 0)
            store->failNext = true;
    };
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_UNKNOWN);
    for(auto const& c: starts) EXPECT_EQ(c.load(), 0);
    EXPECT_TRUE(store->rows().acquisitions.empty());
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);

    store->onChange = nullptr;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_NE(findAcquisition(store->rows(), storyId, 100), nullptr);
}

// The holder's repeated acquire answers with the story's recording and writes
// nothing.
TEST_P(VisorAcquisitions, SecondAcquireBySameClientWritesNothing)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    auto first = portal.AcquireStory(100, "chronicle", "story");
    ASSERT_EQ(first.getErrorCode(), CL_SUCCESS);
    auto before = store->log().size();
    auto again = portal.AcquireStory(100, "chronicle", "story");
    EXPECT_EQ(again.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(again.getKeepers().size(), first.getKeepers().size());
    EXPECT_EQ(store->log().size(), before);
    EXPECT_EQ(store->rows().acquisitions.size(), 1u);
}

// A release deletes its row, and the story's roster with the last one; a
// disconnect deletes the client's rows and its client record.
TEST_P(VisorAcquisitions, ReleaseAndDisconnectDeleteRows)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "other").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(store->rows().acquisitions.size(), 2u);

    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    auto rows = store->rows();
    EXPECT_EQ(findAcquisition(rows, storyId, 100), nullptr);
    EXPECT_EQ(findRecording(rows, storyId), nullptr);
    EXPECT_NE(findAcquisition(rows, storyIdOf("chronicle", "other"), 100), nullptr);

    // A release whose delete fails changes nothing and is answered
    // CL_ERR_UNKNOWN; the hold is still there.
    store->failNext = true;
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "other"), CL_ERR_UNKNOWN);
    EXPECT_NE(findAcquisition(store->rows(), storyIdOf("chronicle", "other"), 100), nullptr);
    EXPECT_EQ(portal.DestroyStory(200, "chronicle", "other"), CL_ERR_ACQUIRED);

    EXPECT_EQ(portal.ClientDisconnect(100), CL_SUCCESS);
    rows = store->rows();
    EXPECT_TRUE(rows.acquisitions.empty());
    EXPECT_TRUE(rows.recordings.empty());
    EXPECT_FALSE(hasClient(rows, 100));
}

// The recordings row holds the keepers and player the first acquire answered;
// a second holder writes no new one, and it goes with the last acquisition.
TEST_P(VisorAcquisitions, RosterStoredWithTheFirstAcquire)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    connect(portal, 200);
    auto acquired = portal.AcquireStory(100, "chronicle", "story");
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    auto rows = store->rows();
    auto roster = findRecording(rows, storyId);
    ASSERT_NE(roster, nullptr);
    EXPECT_EQ(roster->group, 1u);
    std::vector<ServiceId> stored;
    for(auto const& k: roster->keepers) stored.push_back(k.getRecordingServiceId());
    ASSERT_EQ(stored.size(), acquired.getKeepers().size());
    EXPECT_FALSE(stored.empty());
    for(std::size_t i = 0; i < stored.size(); ++i) EXPECT_TRUE(stored[i] == acquired.getKeepers()[i]);
    EXPECT_TRUE(roster->player == acquired.getPlayer());
    EXPECT_TRUE(roster->player == service(5));
    EXPECT_EQ(count(store->log(), "upsertRecording"), 1u);

    ASSERT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(count(store->log(), "upsertRecording"), 1u);
    EXPECT_NE(findAcquisition(store->rows(), storyId, 200), nullptr);

    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_NE(findRecording(store->rows(), storyId), nullptr);
    ASSERT_EQ(portal.ReleaseStory(200, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(findRecording(store->rows(), storyId), nullptr);
    EXPECT_EQ(count(store->log(), "deleteRecording"), 0u);
}

// The roster write of a first acquire fails: the client holds the story and
// its starts ran, so the answer is CL_ERR_OUTCOME_UNCONFIRMED with the
// acquisition row kept. The holder's repeated acquire writes the roster once
// and answers CL_SUCCESS; the next writes nothing.
TEST_P(VisorAcquisitions, FailedRosterWriteIsWrittenByTheRepeatedAcquire)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    bool failed = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("upsertRecording", 0) == 0 && !failed)
        {
            failed = true;
            store->failNext = true;
        }
    };
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    auto rows = store->rows();
    EXPECT_NE(findAcquisition(rows, storyId, 100), nullptr);
    EXPECT_EQ(findRecording(rows, storyId), nullptr);

    auto upserts = count(store->log(), "upsertRecording");
    auto again = portal.AcquireStory(100, "chronicle", "story");
    EXPECT_EQ(again.getErrorCode(), CL_SUCCESS);
    EXPECT_FALSE(again.getKeepers().empty());
    EXPECT_EQ(count(store->log(), "upsertRecording"), upserts + 1);
    EXPECT_NE(findRecording(store->rows(), storyId), nullptr);
    EXPECT_EQ(store->rows().acquisitions.size(), 1u);

    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(count(store->log(), "upsertRecording"), upserts + 1);
}

// A second client's acquisition row cannot be written while the first holds
// the story: it gets CL_ERR_UNKNOWN, no row and no start, and the recording is
// untouched, so the holder's next acquire still answers with the roster.
TEST_P(VisorAcquisitions, FailedHoldOnAnActiveRecordingSendsNothing)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    connect(portal, 200);
    auto first = portal.AcquireStory(100, "chronicle", "story");
    ASSERT_EQ(first.getErrorCode(), CL_SUCCESS);
    int startsBefore = 0;
    for(auto const& c: starts) startsBefore += c.load();
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "insertAcquisition " + std::to_string(storyId) + " 200")
            store->failNext = true;
    };
    EXPECT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_ERR_UNKNOWN);
    int startsAfter = 0;
    for(auto const& c: starts) startsAfter += c.load();
    EXPECT_EQ(startsAfter, startsBefore);
    EXPECT_EQ(findAcquisition(store->rows(), storyId, 200), nullptr);
    EXPECT_EQ(portal.ReleaseStory(200, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);

    store->onChange = nullptr;
    auto again = portal.AcquireStory(100, "chronicle", "story");
    EXPECT_EQ(again.getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(again.getKeepers().size(), first.getKeepers().size());
    for(std::size_t i = 0; i < first.getKeepers().size(); ++i)
        EXPECT_TRUE(again.getKeepers()[i] == first.getKeepers()[i]);
    EXPECT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_NE(findAcquisition(store->rows(), storyId, 200), nullptr);
}

// The player answers its start only after the first acquire's deadline: the
// acquire answers CL_ERR_OUTCOME_UNCONFIRMED, keeps the acquisition row and
// stores no roster. The holder's repeated acquire settles the recording (its
// start timed out, so the stop goes out and the story starts again), writes
// nothing for the acquisition and stores the roster it answers with.
TEST_P(VisorAcquisitions, UnconfirmedStartWritesTheRosterOnSettle)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    delays[4] = 300;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_NE(findAcquisition(store->rows(), storyId, 100), nullptr);
    EXPECT_EQ(findRecording(store->rows(), storyId), nullptr);
    std::this_thread::sleep_for(400ms);
    delays[4] = 0;
    auto settled = portal.AcquireStory(100, "chronicle", "story");
    EXPECT_EQ(settled.getErrorCode(), CL_SUCCESS);
    auto rows = store->rows();
    auto roster = findRecording(rows, storyId);
    ASSERT_NE(roster, nullptr);
    EXPECT_EQ(roster->keepers.size(), settled.getKeepers().size());
    EXPECT_TRUE(roster->player == service(5));
    EXPECT_EQ(count(store->log(), "upsertRecording"), 1u);
    EXPECT_EQ(count(store->log(), "insertAcquisition"), 1u);
}

// The acquisitions of an earlier run come back with their clients: those
// clients release and disconnect without Connect, and a destroy of a story
// they hold is refused.
TEST_P(VisorAcquisitions, RestartRestoresHoldersAndRegistry)
{
    storeStory("old", "a");
    storeStory("old", "b");
    for(ClientId c: {300, 301}) ASSERT_EQ(store->inner.insertClient(c), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({storyIdOf("old", "a"), 300, 1, 300}), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({storyIdOf("old", "b"), 301, 1, 300}), CL_SUCCESS);
    ASSERT_EQ(store->inner.upsertRecording({storyIdOf("old", "b"), 1, {keeper(1)}, service(5)}), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);

    EXPECT_EQ(portal.DestroyStory(100, "old", "a"), CL_ERR_ACQUIRED);
    EXPECT_EQ(portal.DestroyChronicle(100, "old"), CL_ERR_ACQUIRED);
    for(auto const& c: storyDestroys) EXPECT_EQ(c.load(), 0);

    EXPECT_EQ(portal.ReleaseStory(300, "old", "a"), CL_SUCCESS);
    EXPECT_EQ(findAcquisition(store->rows(), storyIdOf("old", "a"), 300), nullptr);
    EXPECT_EQ(portal.ReleaseStory(300, "old", "a"), CL_ERR_NOT_ACQUIRED);
    EXPECT_EQ(portal.ClientDisconnect(300), CL_SUCCESS);

    EXPECT_EQ(portal.DestroyStory(100, "old", "b"), CL_ERR_ACQUIRED);
    EXPECT_EQ(portal.ClientDisconnect(301), CL_SUCCESS);
    auto rows = store->rows();
    EXPECT_TRUE(rows.acquisitions.empty());
    EXPECT_TRUE(rows.recordings.empty());
    EXPECT_FALSE(hasClient(rows, 300));
    EXPECT_FALSE(hasClient(rows, 301));
    EXPECT_EQ(portal.DestroyStory(100, "old", "b"), CL_SUCCESS);
}

// Connect writes the client's row before the client is known, and Disconnect
// deletes it. A duplicate Connect is refused and writes nothing; a Connect
// whose insert fails answers CL_ERR_UNKNOWN and leaves the client unknown.
TEST_P(VisorClients, ConnectAndDisconnectWriteRows)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    bool knownAtCommit = true;
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "insertClient 200")
            knownAtCommit = portal.core()->clients.get_client_info(200) != nullptr;
    };
    connect(portal, 200);
    EXPECT_FALSE(knownAtCommit);
    EXPECT_TRUE(hasClient(store->rows(), 200));
    auto before = store->log().size();
    ClientId duplicate = 200;
    uint64_t offset = 0;
    EXPECT_EQ(portal.ClientConnect(0, duplicate, offset), CL_ERR_INVALID_ARG);
    EXPECT_EQ(store->log().size(), before);

    EXPECT_EQ(portal.ClientDisconnect(200), CL_SUCCESS);
    EXPECT_FALSE(hasClient(store->rows(), 200));

    store->onChange = nullptr;
    store->failNext = true;
    ClientId failed = 201;
    EXPECT_EQ(portal.ClientConnect(0, failed, offset), CL_ERR_UNKNOWN);
    EXPECT_FALSE(hasClient(store->rows(), 201));
    EXPECT_EQ(portal.AcquireStory(201, "chronicle", "story").getErrorCode(), CL_ERR_NO_CONNECTION);
}

// Review Focus 10: a client loaded with no acquisitions acquires and
// disconnects without Connect; a client the catalog does not know still gets
// CL_ERR_NO_CONNECTION.
TEST_P(VisorClients, RestartRestoresClientsWithoutHolds)
{
    ASSERT_EQ(store->inner.insertClient(400), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    EXPECT_EQ(portal.AcquireStory(400, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_NE(findAcquisition(store->rows(), storyId, 400), nullptr);
    EXPECT_EQ(portal.ClientDisconnect(400), CL_SUCCESS);
    EXPECT_FALSE(hasClient(store->rows(), 400));
    EXPECT_TRUE(store->rows().acquisitions.empty());
    EXPECT_EQ(portal.AcquireStory(401, "chronicle", "story").getErrorCode(), CL_ERR_NO_CONNECTION);
    EXPECT_EQ(portal.AcquireStory(400, "chronicle", "story").getErrorCode(), CL_ERR_NO_CONNECTION);
}

// A loaded client that connects again is accepted once, writing nothing: its
// record is filled in. A second Connect is a duplicate.
TEST_P(VisorClients, ConnectAgainAfterRestartIsAccepted)
{
    ASSERT_EQ(store->inner.insertClient(500), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    auto before = store->log().size();
    ClientId client = 500;
    uint64_t offset = 0;
    EXPECT_EQ(portal.ClientConnect(0, client, offset), CL_SUCCESS);
    EXPECT_EQ(store->log().size(), before);
    EXPECT_EQ(portal.ClientConnect(0, client, offset), CL_ERR_INVALID_ARG);
    EXPECT_EQ(portal.ClientDisconnect(500), CL_SUCCESS);
    EXPECT_FALSE(hasClient(store->rows(), 500));
}

INSTANTIATE_TEST_SUITE_P(Native, VisorAcquisitions, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Native, VisorClients, ::testing::Values("ofi+sockets", "ofi+tcp"));
