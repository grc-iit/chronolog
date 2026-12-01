// Stops that a process has not confirmed are kept in the catalog's
// pending_stops rows (visor persistence, PR 2): one row per process, written
// with the delete of the story's last acquisition or when a settle makes a
// recording Closing, deleted when that process confirms, and sent again when
// it registers or sends its stats. A row's stop never reaches a process after
// a later start of the story there. The peers are the fake grapher, keepers
// and player of admin_test_fixture.h: grapher at provider 1 (peer 0), keeper i
// at provider i + 1 (peer i), player at provider 5 (peer 4).
#include "admin_test_fixture.h"

#include <VisorForgetGroups.h>
#include <chronolog_client.h>

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include "recording_catalog_store.h"

namespace
{
bool waitFor(std::function<bool()> const& done, std::chrono::milliseconds limit)
{
    auto until = std::chrono::steady_clock::now() + limit;
    while(!done())
    {
        if(std::chrono::steady_clock::now() >= until)
            return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}
} // namespace

class PendingStops: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    std::unique_ptr<VisorClientPortal> portal;

    bool registerAtSetUp() const override { return false; }
    // Room for an acquire beside the held waves, and a deadline that a slow
    // peer (600 ms and more) misses while a quick one (60 ms) does not. A
    // test that keeps a start out across several steps gets a longer one.
    RpcTimeoutPolicy fixturePolicy() const override
    {
        RpcTimeoutPolicy policy;
        policy.control_ms = 300;
        policy.attempt_ms = 300;
        auto name = std::string(::testing::UnitTest::GetInstance()->current_test_info()->name());
        if(name.find("RegisteredAgain") != std::string::npos)
        {
            policy.control_ms = 2000;
            policy.attempt_ms = 2000;
        }
        return policy;
    }
    std::size_t fixtureCapacity() const override { return 16; }
    void SetUp() override
    {
        AdminDeadline::SetUp();
        for(auto& d: delays) d = 0;
    }
    void registerGrapher(RecordingGroupId group, int provider)
    {
        ASSERT_EQ(registry->registerGrapherProcess(
                          GrapherRegistrationMsg(GrapherIdCard(group, service(provider)), service(provider))),
                  CL_SUCCESS);
    }
    void registerPlayer(RecordingGroupId group, int provider)
    {
        ASSERT_EQ(registry->registerPlayerProcess(
                          PlayerRegistrationMsg(PlayerIdCard(group, service(provider)), service(provider))),
                  CL_SUCCESS);
    }
    KeeperIdCard keeperOf(RecordingGroupId group, int i) { return KeeperIdCard(group, keeperRecordingService(i)); }
    void registerKeeper(RecordingGroupId group, int i, int provider)
    {
        ASSERT_EQ(registry->registerKeeperProcess(KeeperRegistrationMsg(keeperOf(group, i), service(provider))),
                  CL_SUCCESS);
    }
    void registerGroupOne(int keepers = 3)
    {
        registerGrapher(1, 1);
        registerPlayer(1, 5);
        for(int i = 1; i <= keepers; ++i) registerKeeper(1, i, i + 1);
    }
    void keeperStats(RecordingGroupId group, int i)
    {
        EXPECT_EQ(registry->answerKeeperStats(KeeperStatsMsg(keeperOf(group, i), 0)), CL_SUCCESS);
    }
    void grapherStats(RecordingGroupId group, int provider)
    {
        EXPECT_EQ(registry->answerGrapherStats(GrapherStatsMsg(GrapherIdCard(group, service(provider)), 0, {})),
                  CL_SUCCESS);
    }
    void playerStats(RecordingGroupId group, int provider)
    {
        EXPECT_EQ(registry->answerPlayerStats(PlayerStatsMsg(PlayerIdCard(group, service(provider)), 0)), CL_SUCCESS);
    }
    CatalogPendingStop keeperRow(StoryId id, RecordingGroupId group, int i)
    {
        return {id, group, KeeperRegistry::StopRoleKeeper, KeeperRegistry::keeperStopEndpoint(keeperOf(group, i))};
    }
    CatalogPendingStop grapherRow(StoryId id, RecordingGroupId group)
    {
        return {id, group, KeeperRegistry::StopRoleGrapher, ""};
    }
    CatalogPendingStop playerRow(StoryId id, RecordingGroupId group)
    {
        return {id, group, KeeperRegistry::StopRolePlayer, ""};
    }
    std::vector<CatalogPendingStop> pendingRows() { return store->rows().pending_stops; }
    static bool hasRow(std::vector<CatalogPendingStop> const& rows, CatalogPendingStop const& row)
    {
        return std::any_of(rows.begin(),
                           rows.end(),
                           [&](CatalogPendingStop const& r) {
                               return r.story == row.story && r.group == row.group && r.role == row.role &&
                                      r.endpoint == row.endpoint;
                           });
    }
    void storeChronicleAndStory(std::string const& chronicle, std::string const& story)
    {
        auto rows = store->rows();
        if(findChronicle(rows, chronicle) == nullptr)
            ASSERT_EQ(store->inner.insertChronicle(chronicleId(chronicle), chronicle), CL_SUCCESS);
        if(findStory(rows, chronicle, story) == nullptr)
            ASSERT_EQ(store->inner.insertStory(storyIdOf(chronicle, story), chronicleId(chronicle), chronicle, story),
                      CL_SUCCESS);
    }
    // The rows a story held by `client` left: its acquisition and the roster
    // its first acquire fixed.
    void storeHeld(std::string const& chronicle,
                   std::string const& story,
                   ClientId client,
                   RecordingGroupId group,
                   std::vector<KeeperIdCard> const& keepers,
                   ServiceId const& player)
    {
        storeChronicleAndStory(chronicle, story);
        ASSERT_EQ(store->inner.insertClient(client), CL_SUCCESS);
        ASSERT_EQ(store->inner.insertAcquisition({storyIdOf(chronicle, story), client, group, 300}), CL_SUCCESS);
        ASSERT_EQ(store->inner.upsertRecording({storyIdOf(chronicle, story), group, keepers, player}), CL_SUCCESS);
    }
    // What the visor does at startup, before any process registers.
    void load()
    {
        portal = std::make_unique<VisorClientPortal>(store);
        CatalogSnapshot loaded;
        ASSERT_EQ(portal->LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
        registry->restoreHeldRecordings(loaded);
        registry->restorePendingStops(loaded);
        portal->core()->bindRegistry(registry);
    }
    void connect(ClientId client)
    {
        uint64_t offset = 0;
        ASSERT_EQ(portal->ClientConnect(0, client, offset), CL_SUCCESS);
    }
    int stopCount(int peer, StoryId id)
    {
        auto list = callsOf(peer);
        return static_cast<int>(std::count(list.begin(), list.end(), "stop " + std::to_string(id)));
    }
};

// A release whose stop one keeper does not confirm: the rows go into the
// catalog with the delete of the last acquisition, those of the processes
// that confirmed are deleted, and the keeper's stays. Its next stats message
// sends that stop again; once it confirms, the row is gone, the recording
// with it, and the next acquire starts the story afresh.
TEST_P(PendingStops, UnconfirmedStopWritesRowsAndConfirmationDeletesThem)
{
    load();
    registerGroupOne();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "c"), CL_SUCCESS);
    ASSERT_EQ(portal->AcquireStory(100, "c", "s").getErrorCode(), CL_SUCCESS);
    StoryId const id = storyIdOf("c", "s");

    stopDelays[2] = 600;
    EXPECT_NE(portal->ReleaseStory(100, "c", "s"), CL_SUCCESS);
    // The reply can come at the client's deadline, before the release has
    // read the last answer and deleted the rows of those that confirmed.
    ASSERT_TRUE(waitFor([&] { return pendingRows().size() == 1; }, 2s));
    auto rows = pendingRows();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(hasRow(rows, keeperRow(id, 1, 2)));
    // No row was written on its own: they went with the delete.
    auto log = store->log();
    EXPECT_EQ(std::count_if(log.begin(),
                            log.end(),
                            [](std::string const& e) { return e.rfind("insertPendingStops", 0) == 0; }),
              0);
    for(int peer: {0, 1, 2, 3, 4}) EXPECT_EQ(stopCount(peer, id), 1) << "peer " << peer;

    std::this_thread::sleep_for(600ms); // the keeper's first stop has run
    stopDelays[2] = 0;
    keeperStats(1, 2);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    EXPECT_EQ(stopCount(2, id), 2);
    EXPECT_EQ(stopCount(1, id), 1); // only the keeper whose row was left

    ASSERT_EQ(portal->AcquireStory(100, "c", "s").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(started(2).size(), 2u);
}

// An acquire whose player start gets no answer leaves the story Unresolved.
// The next acquire settles it: every start that may have run gets a stop,
// and the rows for those stops are committed before they are sent, while the
// first client still holds the story. The player's stop is not confirmed, so
// its row stays until its stats message sends it again.
TEST_P(PendingStops, SettledUnresolvedRecordingWritesRowsForItsStopTargets)
{
    load();
    registerGroupOne();
    connect(100);
    connect(101);
    ASSERT_EQ(portal->CreateChronicle(100, "c"), CL_SUCCESS);
    StoryId const id = storyIdOf("c", "s");
    delays[4] = 600;
    EXPECT_EQ(portal->AcquireStory(100, "c", "s").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_TRUE(pendingRows().empty());
    std::this_thread::sleep_for(650ms);
    delays[4] = 0;
    stopDelays[4] = 600;

    EXPECT_EQ(portal->AcquireStory(101, "c", "s").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    ASSERT_TRUE(waitFor([&] { return pendingRows().size() == 1; }, 2s));
    auto log = store->log();
    EXPECT_NE(std::find(log.begin(), log.end(), "insertPendingStops 5"), log.end());
    auto rows = pendingRows();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(hasRow(rows, playerRow(id, 1)));

    std::this_thread::sleep_for(600ms);
    stopDelays[4] = 0;
    playerStats(1, 5);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    EXPECT_EQ(stopCount(4, id), 2);
}

// Rows loaded at startup are sent to no one then, since nothing is
// registered. Each process gets its own stop once, when it registers,
// whichever registers first, and a later stats message sends nothing more.
TEST_P(PendingStops, RowsResentAtStartupAndWhenTheTargetRegisters)
{
    storeChronicleAndStory("c", "s");
    StoryId const id = storyIdOf("c", "s");
    ASSERT_EQ(store->inner.insertPendingStops({grapherRow(id, 1), keeperRow(id, 1, 1)}), CL_SUCCESS);
    load();
    std::this_thread::sleep_for(100ms);
    for(int peer: {0, 1, 2, 3, 4}) EXPECT_EQ(stopCount(peer, id), 0);

    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return stopCount(1, id) == 1; }, 2s));
    EXPECT_EQ(stopCount(0, id), 0);
    ASSERT_TRUE(waitFor([&] { return pendingRows().size() == 1; }, 2s));
    EXPECT_TRUE(hasRow(pendingRows(), grapherRow(id, 1)));

    registerGrapher(1, 1);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    EXPECT_EQ(stopCount(0, id), 1);

    keeperStats(1, 1);
    grapherStats(1, 1);
    std::this_thread::sleep_for(200ms);
    EXPECT_EQ(stopCount(0, id), 1);
    EXPECT_EQ(stopCount(1, id), 1);
}

// A story held across a visor restart is released while one keeper of its
// stored roster has not registered again: the release leaves a row for that
// keeper (Review Focus 11), and the keeper gets the stop when it registers,
// with no start, since nobody holds the story.
TEST_P(PendingStops, ReleaseOfRebuiltStoryCoversUnregisteredKeepers)
{
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1), keeperOf(1, 2), keeperOf(1, 3)}, service(5));
    StoryId const id = storyIdOf("held", "a");
    load();
    registerGrapher(1, 1);
    registerPlayer(1, 5);
    registerKeeper(1, 1, 2);
    registerKeeper(1, 2, 3);
    ASSERT_TRUE(waitFor([&]
                        { return started(0).size() + started(1).size() + started(2).size() + started(4).size() == 4; },
                        2s));
    std::this_thread::sleep_for(50ms);

    EXPECT_EQ(portal->ReleaseStory(300, "held", "a"), CL_SUCCESS);
    for(int peer: {0, 1, 2, 4}) EXPECT_EQ(stopCount(peer, id), 1) << "peer " << peer;
    auto rows = pendingRows();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(hasRow(rows, keeperRow(id, 1, 3)));

    registerKeeper(1, 3, 4);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    EXPECT_EQ(callsOf(3), (std::vector<std::string>{"stop " + std::to_string(id)}));
}

// --forget-recording-group drops the group's rows before the load, so its
// processes get none of those stops; another group's rows are kept.
TEST_P(PendingStops, RowsOfAForgottenGroupAreDropped)
{
    storeChronicleAndStory("c", "s");
    StoryId const id = storyIdOf("c", "s");
    ASSERT_EQ(store->inner.insertRecordingGroup(1), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertRecordingGroup(2), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertPendingStops({keeperRow(id, 1, 1), keeperRow(id, 2, 3), grapherRow(id, 2)}),
              CL_SUCCESS);
    ASSERT_EQ(forgetRecordingGroups(*store, {2}), CL_SUCCESS);
    auto rows = pendingRows();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(hasRow(rows, keeperRow(id, 1, 1)));
    load();

    registerKeeper(2, 3, 4);
    registerGrapher(2, 1);
    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(stopCount(1, id), 1);
    EXPECT_EQ(stopCount(3, id), 0);
    EXPECT_EQ(stopCount(0, id), 0);
}

// A row for a process that never had the story, or no longer has it, is
// sent like any other: the process answers CL_SUCCESS to a stop of a story
// it does not record (KeeperDataStore::stopStoryRecording), the row goes, and
// nothing is started there.
TEST_P(PendingStops, StopIsIdempotentOnAProcessWithoutTheStory)
{
    storeChronicleAndStory("c", "s1");
    storeChronicleAndStory("c", "s2");
    StoryId const s1 = storyIdOf("c", "s1"), s2 = storyIdOf("c", "s2");
    ASSERT_EQ(store->inner.insertPendingStops({keeperRow(s1, 1, 1), keeperRow(s2, 1, 1)}), CL_SUCCESS);
    load();
    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return pendingRows().empty(); }, 2s));
    keeperStats(1, 1);
    std::this_thread::sleep_for(200ms);
    EXPECT_EQ(stopCount(1, s1), 1);
    EXPECT_EQ(stopCount(1, s2), 1);
    EXPECT_TRUE(started(1).empty());
}

// A row's stop is never delivered after a later start of the story on the
// same process:
// - an acquire of a story whose rows' processes are registered waits for the
//   stops their registration sent, and sends its starts after them;
// - a keeper with a row for a story held across the restart gets the stop
//   before its held start;
// - one that does not confirm that stop gets no held start, and its row stays.
TEST_P(PendingStops, OwedStopGoesBeforeANewStart)
{
    storeChronicleAndStory("c", "s");
    StoryId const s = storyIdOf("c", "s");
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1), keeperOf(1, 2)}, ServiceId());
    StoryId const a = storyIdOf("held", "a");
    ASSERT_EQ(store->inner.insertPendingStops(
                      {grapherRow(s, 1), keeperRow(s, 1, 1), keeperRow(a, 1, 2), keeperRow(a, 1, 3)}),
              CL_SUCCESS);
    load();
    stopDelays[0] = 60;
    stopDelays[1] = 60;
    stopDelays[3] = 700;
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);
    registerKeeper(1, 2, 3);
    registerKeeper(1, 3, 4);
    connect(100);
    ASSERT_EQ(portal->AcquireStory(100, "c", "s").getErrorCode(), CL_SUCCESS);
    for(int peer: {0, 1})
    {
        auto list = callsOf(peer);
        auto start = std::find(list.begin(), list.end(), "start " + std::to_string(s));
        ASSERT_NE(start, list.end()) << "peer " << peer;
        auto stop = std::find(list.begin(), list.end(), "stop " + std::to_string(s));
        ASSERT_NE(stop, list.end()) << "peer " << peer;
        EXPECT_LT(stop - list.begin(), start - list.begin()) << "peer " << peer;
        EXPECT_EQ(std::find(start, list.end(), "stop " + std::to_string(s)), list.end()) << "peer " << peer;
    }

    // Keepers 2 and 3 also got the acquire's start of the other story.
    auto ofHeld = [&](int peer)
    {
        std::vector<std::string> out;
        for(auto const& call: callsOf(peer))
            if(call.substr(call.find(' ') + 1) == std::to_string(a))
                out.push_back(call);
        return out;
    };
    ASSERT_TRUE(waitFor([&] { return ofHeld(2).size() == 2; }, 2s));
    EXPECT_EQ(ofHeld(2), (std::vector<std::string>{"stop " + std::to_string(a), "start " + std::to_string(a)}));
    std::this_thread::sleep_for(900ms);
    EXPECT_EQ(ofHeld(3), (std::vector<std::string>{"stop " + std::to_string(a)}));
    auto rows = pendingRows();
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(hasRow(rows, keeperRow(a, 1, 3)));
}

// The last holder releases a story while a held start to one of its keepers
// is still out and its deadline ends first: the release answers an unknown
// outcome, as before, but the story no longer stays Active with no holder. Its rows cover the
// keeper, whose stop goes once the start has returned (its next stats
// message), and the next acquire starts the story afresh after that stop.
TEST_P(PendingStops, ReleaseWhileAHeldStartIsOutStopsItOnceItReturns)
{
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1)}, ServiceId());
    StoryId const a = storyIdOf("held", "a");
    load();
    registerGrapher(1, 1);
    delays[1] = 700;
    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return starts[1].load() == 1; }, 2s));

    // A release whose budget ends before the start returns, as a client's
    // shorter deadline can.
    auto release = [&](ClientId client)
    {
        return portal->core()
                ->Execute(VisorControlAction::Release,
                          client,
                          "held",
                          "a",
                          0,
                          CLIENT_PROTOCOL_VERSION,
                          rpc::RpcDeadline::after(50ms))
                ->status;
    };
    EXPECT_NE(release(300), CL_SUCCESS);
    EXPECT_TRUE(hasRow(pendingRows(), keeperRow(a, 1, 1)));
    EXPECT_EQ(stopCount(1, a), 0);
    // An acquire meanwhile is not answered with the released recording.
    connect(100);
    EXPECT_EQ(portal->core()
                      ->Execute(VisorControlAction::Acquire,
                                100,
                                "held",
                                "a",
                                0,
                                CLIENT_PROTOCOL_VERSION,
                                rpc::RpcDeadline::after(50ms))
                      ->status,
              CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_NE(release(100), CL_SUCCESS);
    EXPECT_EQ(stopCount(1, a), 0);

    ASSERT_TRUE(waitFor([&] { return completions[1].load() == 1; }, 2s));
    std::this_thread::sleep_for(50ms);
    delays[1] = 0;
    keeperStats(1, 1);
    grapherStats(1, 1);
    ASSERT_TRUE(waitFor([&] { return stopCount(1, a) >= 1 && stopCount(0, a) >= 1; }, 2s));
    ASSERT_TRUE(waitFor([&] { return !hasRow(pendingRows(), keeperRow(a, 1, 1)); }, 2s));

    ASSERT_EQ(portal->AcquireStory(100, "held", "a").getErrorCode(), CL_SUCCESS);
    auto list = callsOf(1);
    ASSERT_GE(list.size(), 3u);
    EXPECT_EQ(list.front(), "start " + std::to_string(a));
    EXPECT_EQ(list.back(), "start " + std::to_string(a));
    EXPECT_EQ(std::count(list.begin(), list.end(), "start " + std::to_string(a)), 2);
}

// A held start to keeper 1 is still out when the keeper registers again at
// the same address, with a new admin client, and gets a second held start
// that returns at once. The story is then released and the keeper sends its
// stats: the first start, sent through the old admin client, still holds the
// stop of the row, which names the process. The stop goes once that start has
// returned, and its confirmation deletes the row.
TEST_P(PendingStops, StartSentBeforeTheKeeperRegisteredAgainHoldsItsStop)
{
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1)}, ServiceId());
    StoryId const a = storyIdOf("held", "a");
    load();
    registerGrapher(1, 1);
    delays[1] = 1200;
    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return starts[1].load() == 1; }, 2s));
    // The first start has read its delay before this one is set.
    std::this_thread::sleep_for(50ms);
    delays[1] = 0;
    auto old = KeeperRegistryTestAccess::keeperAdminClient(*registry, keeperOf(1, 1)).lock();
    ASSERT_NE(old, nullptr);
    ASSERT_EQ(registry->unregisterKeeperProcess(keeperOf(1, 1)), CL_SUCCESS);
    registerKeeper(1, 1, 2);
    auto renewed = KeeperRegistryTestAccess::keeperAdminClient(*registry, keeperOf(1, 1)).lock();
    ASSERT_NE(renewed, nullptr);
    EXPECT_NE(renewed, old);
    ASSERT_TRUE(waitFor([&] { return completions[1].load() == 1; }, 2s));
    std::this_thread::sleep_for(50ms);

    EXPECT_NE(portal->core()
                      ->Execute(VisorControlAction::Release,
                                300,
                                "held",
                                "a",
                                0,
                                CLIENT_PROTOCOL_VERSION,
                                rpc::RpcDeadline::after(50ms))
                      ->status,
              CL_SUCCESS);
    EXPECT_TRUE(hasRow(pendingRows(), keeperRow(a, 1, 1)));
    keeperStats(1, 1);
    std::this_thread::sleep_for(150ms);
    // The first start is still out, so no stop has gone.
    ASSERT_EQ(completions[1].load(), 1u);
    EXPECT_EQ(stopCount(1, a), 0);
    EXPECT_TRUE(hasRow(pendingRows(), keeperRow(a, 1, 1)));

    ASSERT_TRUE(waitFor([&] { return completions[1].load() == 2; }, 3s));
    std::this_thread::sleep_for(50ms);
    keeperStats(1, 1);
    ASSERT_TRUE(waitFor([&] { return stopCount(1, a) >= 1; }, 3s));
    ASSERT_TRUE(waitFor([&] { return !hasRow(pendingRows(), keeperRow(a, 1, 1)); }, 3s));
    EXPECT_EQ(callsOf(1),
              (std::vector<std::string>{"start " + std::to_string(a),
                                        "start " + std::to_string(a),
                                        "stop " + std::to_string(a)}));
}

// An acquire that must send three owed stops gets one slot: it fails before
// sending any, and no send stays recorded as out. Once the slots are free the
// next acquire sends the stops, then its starts.
TEST_P(PendingStops, StopsAnAcquireHadNoSlotsForAreSentByTheNext)
{
    registerGroupOne();
    storeChronicleAndStory("c", "s");
    StoryId const id = storyIdOf("c", "s");
    ASSERT_EQ(store->inner.insertPendingStops({grapherRow(id, 1), keeperRow(id, 1, 1), keeperRow(id, 1, 2)}),
              CL_SUCCESS);
    // Loaded after the processes registered, so no wave sends the rows.
    load();
    connect(100);
    {
        auto taken = occupy(fixtureCapacity() - 1, rpc::RpcDeadline::after(2s));
        ASSERT_EQ(taken.size(), fixtureCapacity() - 1);
        auto reply = portal->core()->Execute(VisorControlAction::Acquire,
                                             100,
                                             "c",
                                             "s",
                                             0,
                                             CLIENT_PROTOCOL_VERSION,
                                             rpc::RpcDeadline::after(200ms));
        EXPECT_NE(reply->status, CL_SUCCESS);
    }
    // A dropped reservation hands its slot back on a runtime worker, so a
    // reserve right after can still be refused.
    std::this_thread::sleep_for(100ms);
    for(int peer: {0, 1, 2}) EXPECT_EQ(stopCount(peer, id), 0) << "peer " << peer;
    EXPECT_EQ(pendingRows().size(), 3u);

    ASSERT_EQ(portal->AcquireStory(100, "c", "s").getErrorCode(), CL_SUCCESS);
    EXPECT_TRUE(pendingRows().empty());
    for(int peer: {0, 1, 2})
        EXPECT_EQ(callsOf(peer),
                  (std::vector<std::string>{"stop " + std::to_string(id), "start " + std::to_string(id)}))
                << "peer " << peer;
}

// Every way a last hold ends commits the story's rows with the delete of its
// acquisition (or of its client), never as a write of their own: a
// disconnect, a lease expiry, the destroy of a held story and the destroy of
// a chronicle with a held story. Keeper 2 does not confirm its stops, so its
// row is still there to see afterwards. An expired client record holds no
// story, so it releases nothing and has no rows.
TEST_P(PendingStops, EveryReleaseCommitsTheRowsWithTheDelete)
{
    load();
    VisorLeaseTable::Clock::time_point const origin = VisorLeaseTable::Clock::now() + std::chrono::hours(1000);
    std::atomic<int64_t> elapsedMs{0};
    portal->core()->leaseSecs = 30;
    portal->core()->leases.setClock([&] { return origin + std::chrono::milliseconds(elapsedMs.load()); });
    registerGroupOne();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "c"), CL_SUCCESS);
    ASSERT_EQ(portal->CreateChronicle(100, "c2"), CL_SUCCESS);
    stopDelays[2] = 600;
    auto rowLeft = [&](StoryId story)
    { return waitFor([&] { return hasRow(pendingRows(), keeperRow(story, 1, 2)); }, 2s); };
    auto acquire = [&](ClientId client, std::string const& chronicle, std::string const& story)
    { ASSERT_EQ(portal->AcquireStory(client, chronicle, story).getErrorCode(), CL_SUCCESS); };

    connect(201);
    acquire(201, "c", "d1");
    portal->ClientDisconnect(201);
    EXPECT_TRUE(rowLeft(storyIdOf("c", "d1")));
    auto log = store->log();
    EXPECT_NE(std::find(log.begin(), log.end(), "deleteClient 201"), log.end());
    std::this_thread::sleep_for(650ms);

    connect(202);
    acquire(202, "c", "d2");
    elapsedMs += 31000;
    portal->core()->ExpireLeases();
    EXPECT_TRUE(rowLeft(storyIdOf("c", "d2")));
    std::this_thread::sleep_for(650ms);

    connect(203);
    acquire(203, "c", "d3");
    portal->DestroyStory(203, "c", "d3");
    EXPECT_TRUE(rowLeft(storyIdOf("c", "d3")));
    std::this_thread::sleep_for(650ms);

    connect(204);
    acquire(204, "c2", "e1");
    portal->DestroyChronicle(204, "c2");
    EXPECT_TRUE(rowLeft(storyIdOf("c2", "e1")));

    log = store->log();
    EXPECT_EQ(std::count_if(log.begin(),
                            log.end(),
                            [](std::string const& e) { return e.rfind("insertPendingStops", 0) == 0; }),
              0);
    for(StoryId story: {storyIdOf("c", "d1"), storyIdOf("c", "d2"), storyIdOf("c", "d3"), storyIdOf("c2", "e1")})
        EXPECT_EQ(stopCount(1, story), 1);
}

// A story held across a visor restart with no stored roster is bound to its
// acquisition row's group. Its release commits rows for that group's grapher,
// player and registered keepers; those registered get the stop at once, and
// one that does not confirm keeps its row. A keeper of the group that had not
// registered again gets no row: the visor cannot name it.
TEST_P(PendingStops, ReleaseOfRosterlessHeldStoryCoversItsBoundGroup)
{
    storeChronicleAndStory("held", "r");
    StoryId const id = storyIdOf("held", "r");
    ASSERT_EQ(store->inner.insertClient(300), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({id, 300, 1, 300}), CL_SUCCESS);
    load();
    registerGrapher(1, 1);
    registerPlayer(1, 5);
    registerKeeper(1, 1, 2);
    registerKeeper(1, 2, 3);
    stopDelays[2] = 600;

    EXPECT_NE(portal->ReleaseStory(300, "held", "r"), CL_SUCCESS);
    ASSERT_TRUE(waitFor([&] { return pendingRows().size() == 1; }, 2s));
    EXPECT_TRUE(hasRow(pendingRows(), keeperRow(id, 1, 2)));
    for(int peer: {0, 1, 2, 4}) EXPECT_EQ(stopCount(peer, id), 1) << "peer " << peer;
    auto log = store->log();
    EXPECT_NE(std::find(log.begin(), log.end(), "deleteAcquisition " + std::to_string(id) + " 300"), log.end());
    EXPECT_EQ(std::count_if(log.begin(),
                            log.end(),
                            [](std::string const& e) { return e.rfind("insertPendingStops", 0) == 0; }),
              0);

    registerKeeper(1, 3, 4);
    std::this_thread::sleep_for(200ms);
    EXPECT_EQ(stopCount(3, id), 0);
}

INSTANTIATE_TEST_SUITE_P(Native, PendingStops, ::testing::Values("ofi+sockets", "ofi+tcp"));
