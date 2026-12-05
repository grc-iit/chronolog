// The visor's directory writes its chronicles and stories through a
// VisorCatalogStore before it changes memory, and is rebuilt from the store's
// rows at startup (visor persistence, PR 1). The graphers, keepers and player
// are the fake peers of admin_test_fixture.h.
#include "admin_test_fixture.h"

#include <algorithm>
#include <functional>
#include <future>
#include <string>
#include <vector>

#include "recording_catalog_store.h"

class VisorCatalog: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    std::vector<std::string> names(VisorClientPortal& portal)
    {
        std::vector<std::string> out;
        EXPECT_EQ(portal.ShowChronicles(100, out), CL_SUCCESS);
        std::sort(out.begin(), out.end());
        return out;
    }
    std::vector<std::string> stories(VisorClientPortal& portal, std::string const& chronicle)
    {
        std::vector<std::string> out;
        portal.ShowStories(100, chronicle, out);
        std::sort(out.begin(), out.end());
        return out;
    }
    void load(VisorClientPortal& portal)
    {
        CatalogSnapshot loaded;
        ASSERT_EQ(portal.LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
    }
};

// The row is in the store before the chronicle is in the directory.
TEST_P(VisorCatalog, CreateChronicleCommitsBeforeMemory)
{
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    bool inMemoryAtCommit = true;
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "insertChronicle fresh")
            inMemoryAtCommit = portal.core()->directory.getChronicleMap()->count(chronicleId("fresh")) != 0;
    };
    EXPECT_EQ(portal.CreateChronicle(100, "fresh"), CL_SUCCESS);
    EXPECT_FALSE(inMemoryAtCommit);
    EXPECT_NE(findChronicle(store->rows(), "fresh"), nullptr);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"chronicle", "fresh"}));
}

// A create, a first acquire and a destroy whose commit fails each answer
// CL_ERR_UNKNOWN, and the directory, the store and the components are as they
// were: no start or destroy is sent.
TEST_P(VisorCatalog, FailedCommitLeavesDirectoryUnchanged)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);

    store->failNext = true;
    EXPECT_EQ(portal.CreateChronicle(100, "fresh"), CL_ERR_UNKNOWN);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"chronicle"}));
    EXPECT_EQ(findChronicle(store->rows(), "fresh"), nullptr);

    store->failNext = true;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_UNKNOWN);
    for(auto const& c: starts) EXPECT_EQ(c.load(), 0);
    EXPECT_TRUE(stories(portal, "chronicle").empty());
    EXPECT_TRUE(store->rows().stories.empty());
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_EXIST);

    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    store->failNext = true;
    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "story"), CL_ERR_UNKNOWN);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    EXPECT_EQ(stories(portal, "chronicle"), (std::vector<std::string>{"story"}));
    auto const rows = store->rows();
    auto row = findStory(rows, "chronicle", "story");
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->destroyPending, DestroyPending::None);

    store->failNext = true;
    EXPECT_EQ(portal.DestroyChronicle(100, "chronicle"), CL_ERR_UNKNOWN);
    EXPECT_EQ(chronicleDestroys[0].load(), 0);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"chronicle"}));
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::None);

    // Nothing is left pending: the next destroy goes through once.
    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 1);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);
}

// The caller holds the story when the destroy's flag write fails: the answer
// is CL_ERR_UNKNOWN and nothing goes to the graphers, but the hold is already
// released and its stop sent, as when the destroy answers -22 or -24. The row
// stays unflagged and the name still works.
TEST_P(VisorCatalog, FailedFlagWriteOfAHeldStoryReleasesTheHold)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("destroy", 0) == 0)
            store->failNext = true;
    };
    auto stopsSent = [&]
    {
        int total = 0;
        for(auto const& c: stops) total += c.load();
        return total;
    };

    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    auto stopsBefore = stopsSent();
    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "story"), CL_ERR_UNKNOWN);
    EXPECT_GT(stopsSent(), stopsBefore);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);
    auto const rows = store->rows();
    auto row = findStory(rows, "chronicle", "story");
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->destroyPending, DestroyPending::None);
    EXPECT_EQ(stories(portal, "chronicle"), (std::vector<std::string>{"story"}));

    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    stopsBefore = stopsSent();
    EXPECT_EQ(portal.DestroyChronicle(100, "chronicle"), CL_ERR_UNKNOWN);
    EXPECT_GT(stopsSent(), stopsBefore);
    EXPECT_EQ(chronicleDestroys[0].load(), 0);
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::None);
    ASSERT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story")->destroyPending, DestroyPending::None);

    store->onChange = nullptr;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    EXPECT_EQ(chronicleDestroys[0].load(), 0);
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
}

TEST_P(VisorCatalog, FirstAcquireInsertsStoryLaterAcquireWritesNothing)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    ClientId second = 200;
    uint64_t offset = 0;
    ASSERT_EQ(portal.ClientConnect(0, second, offset), CL_SUCCESS);
    auto before = catalogChanges(store->log());
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(catalogChanges(store->log()), before + 1);
    EXPECT_EQ(count(store->log(), "insertStory chronicle/story"), 1u);
    EXPECT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    // A second holder, the holder's repeated acquire, a release and an
    // acquire after it write nothing but their acquisition and recording
    // rows (visor_acquisition_persist_test checks those).
    EXPECT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(portal.ReleaseStory(200, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(catalogChanges(store->log()), before + 1);
}

// The acquire is refused before any start is sent (no free slot for them), so
// its acquisition is rolled back; the story it created stays, in the
// directory and in the store, as after a release.
TEST_P(VisorCatalog, StoryRowStaysWhenStartNotificationFails)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    auto tokens = occupy(4, rpc::RpcDeadline::after(120ms));
    ASSERT_EQ(tokens.size(), 4u);
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_RPC_CAPACITY);
    for(auto const& c: starts) EXPECT_EQ(c.load(), 0);
    tokens.clear();
    std::this_thread::sleep_for(10ms);
    EXPECT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(stories(portal, "chronicle"), (std::vector<std::string>{"story"}));
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);
    // The next acquire finds the story and writes nothing but its
    // acquisition and recording rows.
    auto before = catalogChanges(store->log());
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(catalogChanges(store->log()), before);
}

// The rows of an earlier run come back: they are listed, and a client acquires
// an old story without creating its chronicle.
TEST_P(VisorCatalog, DirectoryRebuiltFromSnapshot)
{
    delays[1] = delays[2] = 0;
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("empty"), "empty"), CL_SUCCESS);
    for(std::string s: {"s1", "s2"})
        ASSERT_EQ(store->inner.insertStory(storyIdOf("old", s), chronicleId("old"), "old", s), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"chronicle", "empty", "old"}));
    EXPECT_EQ(stories(portal, "old"), (std::vector<std::string>{"s1", "s2"}));
    EXPECT_TRUE(stories(portal, "empty").empty());
    EXPECT_EQ(portal.CreateChronicle(100, "old"), CL_ERR_CHRONICLE_EXISTS);
    auto before = catalogChanges(store->log());
    auto acquired = portal.AcquireStory(100, "old", "s1");
    EXPECT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(acquired.getStoryId(), storyIdOf("old", "s1"));
    // No chronicle or story row, only the acquisition and its roster.
    EXPECT_EQ(catalogChanges(store->log()), before);
    EXPECT_EQ(count(store->log(), "insertAcquisition"), 1u);
    EXPECT_EQ(starts[0].load(), 1);
}

// The portal opens its port only once the catalog is loaded: while the store's
// load is held, StartServices is refused, and once it returns the first
// request sees every loaded name.
TEST_P(VisorCatalog, LoadCompletesBeforePortsOpen)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    store->holdLoad = true;
    VisorClientPortal portal(store);
    RPCProviderConf conf;
    conf.PROTO_CONF = protocol;
    conf.IP = "127.0.0.1";
    conf.BASE_PORT = 0;
    conf.SERVICE_PROVIDER_ID = 40;
    CatalogSnapshot loaded;
    auto loading = std::async(std::launch::async, [&] { return portal.LoadCatalog(loaded); });
    store->loadEntered.get_future().wait();
    EXPECT_NE(portal.StartServices(conf, registry), CL_SUCCESS);
    EXPECT_EQ(portal.core()->engine, nullptr);
    store->loadReleased.set_value();
    ASSERT_EQ(loading.get(), CL_SUCCESS);
    ASSERT_EQ(portal.StartServices(conf, registry), CL_SUCCESS);
    ClientId client = 100;
    uint64_t offset = 0;
    ASSERT_EQ(portal.ClientConnect(0, client, offset), CL_SUCCESS);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"old"}));
}

// The flag is committed before the destroy is sent. A destroy that every
// grapher confirms leaves no row; one that a grapher does not confirm leaves
// the row with the flag.
TEST_P(VisorCatalog, DestroyFlagSetBeforeSendAndClearedWithTheRow)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    for(std::string s: {"confirmed", "unconfirmed"})
    {
        ASSERT_EQ(portal.AcquireStory(100, "chronicle", s).getErrorCode(), CL_SUCCESS);
        ASSERT_EQ(portal.ReleaseStory(100, "chronicle", s), CL_SUCCESS);
    }
    int destroysAtFlag = -1;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("destroy", 0) == 0)
            destroysAtFlag = storyDestroys[0].load() + chronicleDestroys[0].load();
    };

    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "confirmed"), CL_SUCCESS);
    EXPECT_EQ(destroysAtFlag, 0);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "confirmed"), nullptr);
    EXPECT_EQ(store->log().back(), "deleteStory " + std::to_string(storyIdOf("chronicle", "confirmed")));

    destroysAtFlag = -1;
    destroyDelays[0] = 300;
    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "unconfirmed"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(destroysAtFlag, 1);
    auto const rows = store->rows();
    auto row = findStory(rows, "chronicle", "unconfirmed");
    ASSERT_NE(row, nullptr);
    EXPECT_EQ(row->destroyPending, DestroyPending::Unconfirmed);
    EXPECT_EQ(stories(portal, "chronicle"), (std::vector<std::string>{"unconfirmed"}));
    std::this_thread::sleep_for(400ms);

    destroysAtFlag = -1;
    EXPECT_EQ(portal.DestroyChronicle(100, "chronicle"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(destroysAtFlag, 2);
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::Unconfirmed);
    std::this_thread::sleep_for(400ms);

    destroyDelays[0] = 0;
    EXPECT_EQ(portal.DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_TRUE(store->rows().chronicles.empty());
    EXPECT_TRUE(store->rows().stories.empty());
}

// Review Focus 8: a destroy left unconfirmed when the visor stopped is sent
// again by the next create or acquire of the name, before anything else, as
// a destroy that ended unconfirmed in the same run would be.
TEST_P(VisorCatalog, PendingDestroyFlagSeedsTheMarker)
{
    delays[1] = delays[2] = 0;
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("gone"), "gone"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("gone", "s"), chronicleId("gone"), "gone", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setChronicleDestroyPending(chronicleId("gone"), true), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("kept"), "kept"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("kept", "s"), chronicleId("kept"), "kept", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("kept", "t"), chronicleId("kept"), "kept", "t"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setStoryDestroyPending(storyIdOf("kept", "s"), true), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);

    // The other story of the chronicle is not touched.
    ASSERT_EQ(portal.AcquireStory(100, "kept", "t").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    ASSERT_EQ(portal.ReleaseStory(100, "kept", "t"), CL_SUCCESS);

    auto startsBefore = starts[0].load();
    auto acquired = portal.AcquireStory(100, "kept", "s");
    EXPECT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 1);
    EXPECT_EQ(starts[0].load(), startsBefore + 1);
    auto log = store->log();
    auto removed = indexOf(log, "deleteStory " + std::to_string(storyIdOf("kept", "s")));
    auto inserted = indexOf(log, "insertStory kept/s");
    ASSERT_LT(removed, log.size());
    ASSERT_LT(inserted, log.size());
    EXPECT_LT(removed, inserted);
    ASSERT_NE(findStory(store->rows(), "kept", "s"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "kept", "s")->destroyPending, DestroyPending::None);

    EXPECT_EQ(portal.CreateChronicle(100, "gone"), CL_SUCCESS);
    EXPECT_EQ(chronicleDestroys[0].load(), 1);
    log = store->log();
    EXPECT_LT(indexOf(log, "deleteChronicle " + std::to_string(chronicleId("gone"))),
              indexOf(log, "insertChronicle gone"));
    ASSERT_NE(findChronicle(store->rows(), "gone"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "gone")->destroyPending, DestroyPending::None);
    EXPECT_EQ(findStory(store->rows(), "gone", "s"), nullptr);
    EXPECT_TRUE(stories(portal, "gone").empty());
}

// A destroy every registered grapher confirmed (destroy_pending 2) is not a
// marker: load does not seed it and the next create or acquire of the name
// sends no destroy (plan Amendment P12). Its pending rows block the name.
TEST_P(VisorCatalog, ConfirmedDestroyFlagDoesNotSeedTheMarker)
{
    delays[1] = delays[2] = 0;
    // Confirmed always has a pending row left, here for group 9.
    ASSERT_EQ(store->inner.insertRecordingGroup(9), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("gone"), "gone"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("gone", "s"), chronicleId("gone"), "gone", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.destroyChroniclePending(chronicleId("gone"), {9}), CL_SUCCESS);
    ASSERT_EQ(store->inner.setChronicleDestroyConfirmed(chronicleId("gone")).status, CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("kept"), "kept"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("kept", "s"), chronicleId("kept"), "kept", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.destroyStoryPending(storyIdOf("kept", "s"), "kept", "s", {9}), CL_SUCCESS);
    ASSERT_EQ(store->inner.setDestroyConfirmed(storyIdOf("kept", "s")).status, CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);

    EXPECT_EQ(portal.AcquireStory(100, "kept", "s").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    EXPECT_EQ(portal.CreateChronicle(100, "gone"), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(chronicleDestroys[0].load(), 0);
    EXPECT_EQ(count(store->log(), "delete"), 0u);
}

// The restored destroy is sent again but no grapher answers in time: the
// acquire gets CL_ERR_OUTCOME_UNCONFIRMED with no start sent, the create gets
// CL_ERR_CHRONICLE_EXISTS, and both rows stay flagged.
TEST_P(VisorCatalog, PendingDestroyFlagResendTimesOut)
{
    delays[1] = delays[2] = 0;
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("gone"), "gone"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("gone", "s"), chronicleId("gone"), "gone", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setChronicleDestroyPending(chronicleId("gone"), true), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("kept"), "kept"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("kept", "s"), chronicleId("kept"), "kept", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setStoryDestroyPending(storyIdOf("kept", "s"), true), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    destroyDelays[0] = 300;

    EXPECT_EQ(portal.AcquireStory(100, "kept", "s").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(storyDestroys[0].load(), 1);
    for(auto const& c: starts) EXPECT_EQ(c.load(), 0);
    ASSERT_NE(findStory(store->rows(), "kept", "s"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "kept", "s")->destroyPending, DestroyPending::Unconfirmed);
    std::this_thread::sleep_for(400ms);

    EXPECT_EQ(portal.CreateChronicle(100, "gone"), CL_ERR_CHRONICLE_EXISTS);
    EXPECT_EQ(chronicleDestroys[0].load(), 1);
    ASSERT_NE(findChronicle(store->rows(), "gone"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "gone")->destroyPending, DestroyPending::Unconfirmed);
    EXPECT_NE(findStory(store->rows(), "gone", "s"), nullptr);
    EXPECT_EQ(count(store->log(), "delete"), 0u);
    std::this_thread::sleep_for(400ms);
}

// A destroy of a name whose restored destroy is pending writes the flag again
// (the registry's placeholder or marker already exists) and, once the grapher
// answers in time, removes the rows.
TEST_P(VisorCatalog, DestroyAfterARestoredMarkerWritesTheFlagAgain)
{
    delays[1] = delays[2] = 0;
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("gone"), "gone"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("gone", "s"), chronicleId("gone"), "gone", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setChronicleDestroyPending(chronicleId("gone"), true), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("kept"), "kept"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("kept", "s"), chronicleId("kept"), "kept", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setStoryDestroyPending(storyIdOf("kept", "s"), true), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    int destroysAtFlag = -1;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("destroy", 0) == 0)
            destroysAtFlag = storyDestroys[0].load() + chronicleDestroys[0].load();
    };

    EXPECT_EQ(portal.DestroyStory(100, "kept", "s"), CL_SUCCESS);
    EXPECT_EQ(count(store->log(), "destroyStoryPending kept/s"), 1u);
    EXPECT_EQ(destroysAtFlag, 0);
    EXPECT_EQ(storyDestroys[0].load(), 1);
    EXPECT_EQ(findStory(store->rows(), "kept", "s"), nullptr);
    EXPECT_TRUE(stories(portal, "kept").empty());

    destroysAtFlag = -1;
    EXPECT_EQ(portal.DestroyChronicle(100, "gone"), CL_SUCCESS);
    EXPECT_EQ(count(store->log(), "destroyChroniclePending " + std::to_string(chronicleId("gone"))), 1u);
    EXPECT_EQ(destroysAtFlag, 1);
    EXPECT_EQ(chronicleDestroys[0].load(), 1);
    EXPECT_EQ(findChronicle(store->rows(), "gone"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "gone", "s"), nullptr);
    EXPECT_EQ(names(portal), (std::vector<std::string>{"chronicle", "kept"}));
}

// A destroy that ended unconfirmed and that the next acquire or create
// finishes removes the name from the store as well as from the directory.
TEST_P(VisorCatalog, FinishedDestroyRemovesTheNameFromTheStore)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    destroyDelays[0] = 300;
    EXPECT_NE(portal.DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    std::this_thread::sleep_for(400ms);
    destroyDelays[0] = 0;
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 2);
    auto log = store->log();
    EXPECT_EQ(count(log, "deleteStory"), 1u);
    EXPECT_EQ(count(log, "insertStory chronicle/story"), 2u);
    ASSERT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story")->destroyPending, DestroyPending::None);
    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);

    destroyDelays[0] = 300;
    EXPECT_NE(portal.DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    std::this_thread::sleep_for(400ms);
    destroyDelays[0] = 0;
    EXPECT_EQ(portal.CreateChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_EQ(count(store->log(), "deleteChronicle"), 1u);
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::None);
    EXPECT_TRUE(store->rows().stories.empty());
}

// Every grapher confirmed the destroy but the row's delete failed: the name
// stays, flagged, and the next acquire sends the destroy again and removes it.
TEST_P(VisorCatalog, FailedDeleteAfterAConfirmedDestroyIsFinishedLater)
{
    delays[1] = delays[2] = 0;
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("deleteStory", 0) == 0 && storyDestroys[0].load() == 1)
            store->failNext = true;
    };
    EXPECT_EQ(portal.DestroyStory(100, "chronicle", "story"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(storyDestroys[0].load(), 1);
    ASSERT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story")->destroyPending, DestroyPending::Unconfirmed);
    EXPECT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[0].load(), 2);
    ASSERT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story")->destroyPending, DestroyPending::None);
}

TEST(VisorCatalogDirectory, RejectsInvalidSnapshotWithoutKeepingPartialMetadata)
{
    InMemoryCatalogStore store;
    ChronicleMetaDirectory directory(store);
    CatalogChronicle const valid{chronicleId("valid"), "valid"};
    CatalogChronicle const other{chronicleId("other"), "other"};
    EXPECT_EQ(directory.load({{valid, valid}, {}}), CL_ERR_UNKNOWN);
    EXPECT_EQ(directory.load({{valid, {other.id, "mismatched"}}, {}}), CL_ERR_UNKNOWN);
    EXPECT_EQ(directory.load({{valid}, {{0, "valid", "story"}}}), CL_ERR_UNKNOWN);
    ASSERT_EQ(directory.load({{other}, {}}), CL_SUCCESS);
    std::vector<std::string> names;
    EXPECT_EQ(directory.show_chronicles(names), CL_SUCCESS);
    EXPECT_EQ(names, std::vector<std::string>{"other"});
}

TEST_P(VisorCatalog, DestroyStoryFinishesItsRestoredChronicleDestroy)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("pending"), "pending"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertStory(storyIdOf("pending", "s"), chronicleId("pending"), "pending", "s"), CL_SUCCESS);
    ASSERT_EQ(store->inner.setChronicleDestroyPending(chronicleId("pending"), true), CL_SUCCESS);
    VisorClientPortal portal(store);
    load(portal);
    attach(portal);

    destroyReplies[0] = CL_ERR_UNKNOWN;
    EXPECT_EQ(portal.DestroyStory(100, "pending", "s"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(chronicleDestroys[0].load(), 1);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    ASSERT_NE(findStory(store->rows(), "pending", "s"), nullptr);

    destroyReplies[0] = CL_SUCCESS;
    EXPECT_EQ(portal.DestroyStory(100, "pending", "s"), CL_SUCCESS);
    EXPECT_EQ(chronicleDestroys[0].load(), 2);
    EXPECT_EQ(storyDestroys[0].load(), 0);
    EXPECT_EQ(findChronicle(store->rows(), "pending"), nullptr);
    EXPECT_EQ(portal.DestroyStory(100, "missing", "s"), CL_ERR_NOT_EXIST);
}

INSTANTIATE_TEST_SUITE_P(Native, VisorCatalog, ::testing::Values("ofi+sockets", "ofi+tcp"));
