// Stories clients held when the visor stopped are rebuilt from the catalog's
// recordings rows, bound to the group in each row, and started again on that
// group's grapher, keepers and player as each registers (visor persistence,
// PR 2). The peers are the fake grapher, keepers and player of
// admin_test_fixture.h; each test registers them itself, after the load, as a
// restarted visor sees them.
#include "admin_test_fixture.h"

#include <StoryGroupSelection.h>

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

std::vector<std::string> names(std::vector<ServiceId> const& services)
{
    std::vector<std::string> out;
    for(auto const& s: services) out.push_back(to_string(s));
    return out;
}
} // namespace

class HeldStories: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    std::unique_ptr<VisorClientPortal> portal;

    bool registerAtSetUp() const override { return false; }
    void SetUp() override
    {
        AdminDeadline::SetUp();
        for(auto& d: delays) d = 0;
    }
    // Group 1: grapher at provider 1, keepers 1 to 3 at providers 2 to 4,
    // player at provider 5.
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
    // The acquisition row of a story held by `client` on `group`.
    void
    storeAcquisition(std::string const& chronicle, std::string const& story, ClientId client, RecordingGroupId group)
    {
        auto rows = store->rows();
        if(findChronicle(rows, chronicle) == nullptr)
            ASSERT_EQ(store->inner.insertChronicle(chronicleId(chronicle), chronicle), CL_SUCCESS);
        if(findStory(rows, chronicle, story) == nullptr)
            ASSERT_EQ(store->inner.insertStory(storyIdOf(chronicle, story), chronicleId(chronicle), chronicle, story),
                      CL_SUCCESS);
        if(std::none_of(rows.clients.begin(),
                        rows.clients.end(),
                        [&](CatalogClient const& c) { return c.client == client; }))
            ASSERT_EQ(store->inner.insertClient(client), CL_SUCCESS);
        ASSERT_EQ(store->inner.insertAcquisition({storyIdOf(chronicle, story), client, group, 300}), CL_SUCCESS);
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
        storeAcquisition(chronicle, story, client, group);
        ASSERT_EQ(store->inner.upsertRecording({storyIdOf(chronicle, story), group, keepers, player}), CL_SUCCESS);
    }
    // A story name in `chronicle` that the hash puts on group 1 while groups
    // 1 and 2 are both active, other than those in `taken`.
    std::string hashedToGroupOne(std::string const& chronicle, std::vector<std::string> const& taken = {})
    {
        for(int i = 0;; ++i)
        {
            auto name = "h" + std::to_string(i);
            if(std::find(taken.begin(), taken.end(), name) == taken.end() &&
               select_recording_group(storyIdOf(chronicle, name), {1, 2}) == RecordingGroupId(1))
                return name;
        }
    }
    // What the visor does at startup, before any process registers.
    // The lease table's clock, moved by advance(). Leases set at the visor
    // are 30 s; the stored acquisitions keep their 300 s.
    VisorLeaseTable::Clock::time_point const origin = VisorLeaseTable::Clock::now() + std::chrono::hours(1000);
    std::atomic<int64_t> elapsedMs{0};
    void advance(std::chrono::seconds by) { elapsedMs += std::chrono::milliseconds(by).count(); }
    void load()
    {
        portal = std::make_unique<VisorClientPortal>(store);
        portal->core()->leaseSecs = 30;
        portal->core()->leases.setClock([this] { return origin + std::chrono::milliseconds(elapsedMs.load()); });
        CatalogSnapshot loaded;
        ASSERT_EQ(portal->LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
        registry->restoreHeldRecordings(loaded);
        portal->core()->registry = registry;
    }
    void connect(ClientId client)
    {
        uint64_t offset = 0;
        ASSERT_EQ(portal->ClientConnect(0, client, offset), CL_SUCCESS);
    }
    std::size_t startsOf(int peer, StoryId id)
    {
        auto list = started(peer);
        return std::count(list.begin(), list.end(), id);
    }
};

class HeldStoryGroups: public HeldStories
{
};

class HeldStoryRoster: public HeldStories
{
};

// More held stories than slots, and slow answers, so the waves take a while.
class HeldStoryWaves: public HeldStories
{
protected:
    RpcTimeoutPolicy fixturePolicy() const override
    {
        RpcTimeoutPolicy policy;
        policy.control_ms = 1000;
        policy.attempt_ms = 1000;
        return policy;
    }
    std::size_t fixtureCapacity() const override { return 12; }
};

// Two groups register, their processes interleaved. Each held story starts
// only on the group in its row, also the one whose id the hash would put on
// the other group now that both are active, and an acquire of it answers with
// its stored roster and sends nothing.
TEST_P(HeldStoryGroups, LoadedStoryStartsOnlyOnItsGroup)
{
    // Group 2: grapher at provider 3, its keeper at provider 4.
    std::string moved;
    for(int i = 0; moved.empty(); ++i)
        if(select_recording_group(storyIdOf("held", "b" + std::to_string(i)), {1, 2}) == RecordingGroupId(1))
            moved = "b" + std::to_string(i);
    StoryId const a = storyIdOf("held", "a"), b = storyIdOf("held", moved);
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1)}, ServiceId());
    storeHeld("held", moved, 301, 2, {keeperOf(2, 3)}, ServiceId());
    load();
    registerGrapher(2, 3);
    registerKeeper(1, 1, 2);
    registerGrapher(1, 1);
    registerKeeper(2, 3, 4);

    ASSERT_TRUE(waitFor([&]
                        { return started(0).size() + started(1).size() + started(2).size() + started(3).size() == 4; },
                        2s));
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(started(0), (std::vector<StoryId>{a}));
    EXPECT_EQ(started(1), (std::vector<StoryId>{a}));
    EXPECT_EQ(started(2), (std::vector<StoryId>{b}));
    EXPECT_EQ(started(3), (std::vector<StoryId>{b}));

    connect(100);
    auto acquired = portal->AcquireStory(100, "held", moved);
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(3))}));
    std::this_thread::sleep_for(50ms);
    for(int i = 0; i < 4; ++i) EXPECT_EQ(started(i).size(), 1u) << "peer " << i;
}

// Review Focus 4. Only group 1 registers. An acquire of a held story of group
// 2 gets CL_ERR_NO_KEEPERS with no row written and nothing sent, while a held
// story of group 1 and a new story are acquired as usual. The dead holder of
// the group 2 story never renews: its lease still expires, its row and the
// story's roster go, and nothing is sent anywhere for that story.
TEST_P(HeldStoryGroups, MissingGroupBlocksOnlyItsStories)
{
    StoryId const a = storyIdOf("held", "a"), b = storyIdOf("held", "b");
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1)}, service(5));
    storeHeld("held", "b", 301, 2, {keeperOf(2, 9)}, ServiceId());
    load();
    registerGroupOne();
    connect(100);

    EXPECT_EQ(portal->AcquireStory(100, "held", "b").getErrorCode(), CL_ERR_NO_KEEPERS);
    auto rows = store->rows();
    EXPECT_TRUE(std::none_of(rows.acquisitions.begin(),
                             rows.acquisitions.end(),
                             [&](CatalogAcquisition const& row) { return row.client == 100; }));
    EXPECT_EQ(portal->ReleaseStory(100, "held", "b"), CL_ERR_NOT_ACQUIRED);

    auto acquired = portal->AcquireStory(100, "held", "a");
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(1))}));
    EXPECT_EQ(portal->AcquireStory(100, "held", "c").getErrorCode(), CL_SUCCESS);

    // 300 and 100 renew; 301 stays silent past its stored 300 s lease.
    advance(290s);
    ASSERT_EQ(portal->RenewAcquisitions(300, {a}).getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal->RenewAcquisitions(100, {a, storyIdOf("held", "c")}).getErrorCode(), CL_SUCCESS);
    advance(20s);
    portal->core()->ExpireLeases();
    rows = store->rows();
    EXPECT_TRUE(std::none_of(rows.acquisitions.begin(),
                             rows.acquisitions.end(),
                             [&](CatalogAcquisition const& row) { return row.client == 301; }));
    EXPECT_TRUE(std::none_of(rows.recordings.begin(),
                             rows.recordings.end(),
                             [&](CatalogRecording const& row) { return row.story == b; }));
    EXPECT_TRUE(std::any_of(rows.acquisitions.begin(),
                            rows.acquisitions.end(),
                            [&](CatalogAcquisition const& row) { return row.client == 300 && row.story == a; }));
    EXPECT_EQ(portal->ReleaseStory(301, "held", "b"), CL_ERR_NOT_ACQUIRED);
    for(int i = 0; i < 5; ++i) EXPECT_EQ(startsOf(i, b), 0u) << "peer " << i;
    for(int i = 0; i < 5; ++i) EXPECT_EQ(stops[i].load(), 0) << "peer " << i;
    // a's start reaches the grapher in the held wave its registration
    // queued, which a worker sends while the test goes on.
    EXPECT_TRUE(waitFor([&] { return startsOf(0, a) >= 1; }, 5s));
}

// The last holder of a rosterless story bound to group 2, which never
// registers, lets its lease run out: the binding goes with it, and the next
// acquire starts the story on the group the hash picks, group 1.
TEST_P(HeldStoryGroups, LeaseExpiryOfTheLastHolderEndsTheBinding)
{
    auto const s = hashedToGroupOne("held");
    storeAcquisition("held", s, 300, 2);
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);
    connect(100);
    EXPECT_EQ(portal->AcquireStory(100, "held", s).getErrorCode(), CL_ERR_NO_KEEPERS);

    advance(290s);
    ASSERT_EQ(portal->RenewAcquisitions(100, {}).getErrorCode(), CL_SUCCESS);
    advance(20s);
    portal->core()->ExpireLeases();
    auto rows = store->rows();
    EXPECT_TRUE(std::none_of(rows.acquisitions.begin(),
                             rows.acquisitions.end(),
                             [&](CatalogAcquisition const& row) { return row.client == 300; }));

    auto acquired = portal->AcquireStory(100, "held", s);
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(1))}));
    EXPECT_EQ(startsOf(0, storyIdOf("held", s)), 1u);
}

// The check comes before the answer for an Active recording, so the caller's
// hook, which commits the acquisition, never runs for a group that cannot
// record. Once that group registers, the same call answers with the roster.
TEST_P(HeldStoryGroups, UnregisteredGroupRefusesBeforeTheActiveBranch)
{
    StoryId const b = storyIdOf("held", "b");
    storeHeld("held", "b", 301, 2, {keeperOf(2, 3)}, ServiceId());
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);

    std::vector<RecordingGroupId> hooked;
    auto hook = [&](RecordingGroupId group)
    {
        hooked.push_back(group);
        return CL_SUCCESS;
    };
    std::vector<KeeperIdCard> roster;
    ServiceId player;
    bool rejected = false;
    auto deadline = rpc::RpcDeadline::after(120ms);
    EXPECT_EQ(registry->notifyRecordingGroupOfStoryRecordingStart("held",
                                                                  "b",
                                                                  b,
                                                                  roster,
                                                                  player,
                                                                  &deadline,
                                                                  &rejected,
                                                                  hook),
              CL_ERR_NO_KEEPERS);
    EXPECT_TRUE(rejected);
    EXPECT_TRUE(hooked.empty());
    EXPECT_TRUE(roster.empty());

    // A grapher alone cannot record either.
    registerGrapher(2, 3);
    deadline = rpc::RpcDeadline::after(120ms);
    EXPECT_EQ(registry->notifyRecordingGroupOfStoryRecordingStart("held",
                                                                  "b",
                                                                  b,
                                                                  roster,
                                                                  player,
                                                                  &deadline,
                                                                  &rejected,
                                                                  hook),
              CL_ERR_NO_KEEPERS);
    EXPECT_TRUE(hooked.empty());

    registerKeeper(2, 3, 4);
    deadline = rpc::RpcDeadline::after(120ms);
    EXPECT_EQ(registry->notifyRecordingGroupOfStoryRecordingStart("held",
                                                                  "b",
                                                                  b,
                                                                  roster,
                                                                  player,
                                                                  &deadline,
                                                                  &rejected,
                                                                  hook),
              CL_SUCCESS);
    EXPECT_FALSE(rejected);
    EXPECT_EQ(hooked, (std::vector<RecordingGroupId>{2}));
    ASSERT_EQ(roster.size(), 1u);
    EXPECT_EQ(to_string(roster[0]), to_string(keeperOf(2, 3)));
}

// The grapher and the player get their starts as they register, before any
// keeper has: the player's carries the stored roster, so it waits for no
// keeper to confirm. The keeper gets its start when it registers.
TEST_P(HeldStoryGroups, GrapherAndPlayerGetStartsOnRegistration)
{
    StoryId const a = storyIdOf("held", "a");
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1), keeperOf(1, 2)}, service(5));
    load();
    registerGrapher(1, 1);
    registerPlayer(1, 5);
    ASSERT_TRUE(waitFor([&] { return started(0).size() == 1 && started(4).size() == 1; }, 2s));
    EXPECT_EQ(started(0), (std::vector<StoryId>{a}));
    EXPECT_EQ(started(4), (std::vector<StoryId>{a}));
    {
        std::lock_guard<std::mutex> lock(rosterMutex);
        EXPECT_FALSE(grapherAdminSources[0].empty());
        EXPECT_NE(grapherAdminSources[0], KeeperRegistryTestAccess::address(*registry));
        EXPECT_EQ(
                names(playerRoster),
                (std::vector<std::string>{to_string(keeperRecordingService(1)), to_string(keeperRecordingService(2))}));
    }
    for(int i = 1; i <= 3; ++i) EXPECT_TRUE(started(i).empty());

    registerKeeper(1, 1, 2);
    ASSERT_TRUE(waitFor([&] { return started(1).size() == 1; }, 2s));
    EXPECT_EQ(started(1), (std::vector<StoryId>{a}));
}

// Review Focus 9. After the restart a second client's acquire of a held story
// answers CL_SUCCESS with the stored keepers and player. Keepers 2 and 3 are
// not in the roster: their held starts succeed and they are still not added.
// Nothing is sent and no roster is written for the acquire.
TEST_P(HeldStoryRoster, AcquireAfterRestartAnswersTheStoredRoster)
{
    StoryId const a = storyIdOf("held", "a");
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1)}, service(5));
    load();
    registerGroupOne();
    ASSERT_TRUE(waitFor(
            [&]
            {
                for(int i = 0; i < 5; ++i)
                    if(completions[i].load() != 1u)
                        return false;
                return true;
            },
            2s));
    for(int i = 0; i < 5; ++i) EXPECT_EQ(started(i), (std::vector<StoryId>{a})) << "peer " << i;
    auto writes = store->log().size();

    connect(100);
    auto acquired = portal->AcquireStory(100, "held", "a");
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(1))}));
    EXPECT_TRUE(acquired.getPlayer() == service(5));
    std::this_thread::sleep_for(50ms);
    for(int i = 0; i < 5; ++i) EXPECT_EQ(starts[i].load(), 1) << "peer " << i;
    auto log = store->log();
    std::vector<std::string> added(log.begin() + static_cast<std::ptrdiff_t>(writes), log.end());
    EXPECT_EQ(count(added, "upsertRecording"), 0u);
    EXPECT_EQ(count(added, "insertAcquisition"), 1u);
}

// A rebuilt story has no starts from a first acquire, so every held start is
// a later start: the release sends a stop to each process one was sent to,
// also keeper 2, which refused it. Keeper 3 never registered and gets none.
TEST_P(HeldStoryRoster, RebuiltStartsCountAsLaterStarts)
{
    StoryId const a = storyIdOf("held", "a");
    storeHeld("held", "a", 300, 1, {keeperOf(1, 1), keeperOf(1, 2)}, service(5));
    load();
    replies[2] = CL_ERR_UNKNOWN;
    registerGroupOne(2);
    ASSERT_TRUE(waitFor(
            [&] { return completions[0] == 1 && completions[1] == 1 && completions[2] == 1 && completions[4] == 1; },
            2s));
    std::this_thread::sleep_for(20ms);

    EXPECT_EQ(portal->ReleaseStory(300, "held", "a"), CL_SUCCESS);
    for(int i: {0, 1, 2, 4}) EXPECT_EQ(stops[i].load(), 1) << "peer " << i;
    EXPECT_EQ(stops[3].load(), 0);
    EXPECT_EQ(startsOf(3, a), 0u);
}

// Review Focus 12. Each registration replies before its held starts are
// sent, although each start takes 200 ms to answer, and every one of them is
// sent afterwards.
TEST_P(HeldStoryWaves, RegistrationRepliesBeforeTheWaves)
{
    for(int i = 0; i < 20; ++i) storeHeld("held", "s" + std::to_string(i), 300, 1, {keeperOf(1, 1)}, service(5));
    load();
    // One answer takes longer than the bound on a registration, and the 20
    // starts need at least three waves on each process.
    for(auto& d: delays) d = 200;
    auto timed = [](std::function<void()> const& call)
    {
        auto begin = std::chrono::steady_clock::now();
        call();
        return std::chrono::steady_clock::now() - begin;
    };
    EXPECT_LT(timed([&] { registerGrapher(1, 1); }), 150ms);
    EXPECT_LT(completions[0].load(), 20u);
    EXPECT_LT(timed([&] { registerPlayer(1, 5); }), 150ms);
    for(int i = 1; i <= 3; ++i) EXPECT_LT(timed([&] { registerKeeper(1, i, i + 1); }), 150ms) << "keeper " << i;
    ASSERT_TRUE(waitFor(
            [&]
            {
                for(int i = 0; i < 5; ++i)
                    if(started(i).size() != 20)
                        return false;
                return true;
            },
            20s));
}

// Review Focus 12. While 40 held stories go out to the five processes of a
// group of 3 keepers, 7 slots (K + 4) of the 12 come free at every check, and
// a client's acquire of a new story meanwhile gets its slots and succeeds.
// The starts sent while only the grapher and player were registered were
// budgeted for one keeper (K is the largest keeper count known then) and may
// hold 7 slots until they return, 50 ms each, so each check waits up to four
// start delays. Waves that kept no slots free would refill every slot and
// still fail it.
TEST_P(HeldStoryWaves, LeaveSlotsForAcquires)
{
    for(int i = 0; i < 40; ++i) storeHeld("held", "s" + std::to_string(i), 300, 1, {keeperOf(1, 1)}, service(5));
    load();
    connect(100);
    auto const startDelay = std::chrono::milliseconds(50);
    for(auto& d: delays) d = static_cast<int>(startDelay.count());
    registerGroupOne();
    auto total = [&]
    {
        std::size_t n = 0;
        for(int i = 0; i < 5; ++i) n += started(i).size();
        return n;
    };
    int checks = 0;
    auto until = std::chrono::steady_clock::now() + 8s;
    while(total() < 150 && std::chrono::steady_clock::now() < until)
    {
        auto tokens = occupy(7, rpc::RpcDeadline::after(4 * startDelay));
        EXPECT_EQ(tokens.size(), 7u) << "after " << total() << " held starts";
        tokens.clear();
        ++checks;
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_GE(checks, 5);
    ASSERT_LT(total(), 200u);
    // The acquire's own starts are not held back by the waves still going.
    EXPECT_EQ(portal->AcquireStory(100, "held", "fresh").getErrorCode(), CL_SUCCESS);
    EXPECT_LT(total(), 205u);
    // Every held story, and the new one, reached all five processes.
    ASSERT_TRUE(waitFor([&] { return total() == 205; }, 8s));
}

// The check of the story's group applies on a visor that never restarted as
// well. Story s is recording on group 1 when group 1's grapher unregisters,
// while group 2 keeps the visor running: a second client's acquire gets
// CL_ERR_NO_KEEPERS with no row written, and the holder's repeated acquire
// gets CL_ERR_OUTCOME_UNCONFIRMED and keeps its hold.
TEST_P(HeldStoryGroups, RunningVisorRefusesAnActiveStoryWhoseGroupLeft)
{
    // Group 1: grapher at provider 1, keeper at 2, player at 5. Group 2:
    // grapher at 3, keeper at 4.
    auto const s = hashedToGroupOne("c");
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);
    registerPlayer(1, 5);
    registerGrapher(2, 3);
    registerKeeper(2, 3, 4);
    connect(100);
    connect(200);
    ASSERT_EQ(portal->CreateChronicle(100, "c"), CL_SUCCESS);
    auto first = portal->AcquireStory(100, "c", s);
    ASSERT_EQ(first.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(first.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(1))}));

    ASSERT_EQ(registry->unregisterGrapherProcess(GrapherIdCard(1, service(1))), CL_SUCCESS);
    ASSERT_TRUE(registry->is_running());
    EXPECT_EQ(portal->AcquireStory(200, "c", s).getErrorCode(), CL_ERR_NO_KEEPERS);
    auto rows = store->rows();
    EXPECT_TRUE(std::none_of(rows.acquisitions.begin(),
                             rows.acquisitions.end(),
                             [&](CatalogAcquisition const& row) { return row.client == 200; }));
    EXPECT_EQ(portal->ReleaseStory(200, "c", s), CL_ERR_NOT_ACQUIRED);

    EXPECT_EQ(portal->AcquireStory(100, "c", s).getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    rows = store->rows();
    EXPECT_EQ(std::count_if(rows.acquisitions.begin(),
                            rows.acquisitions.end(),
                            [&](CatalogAcquisition const& row) { return row.client == 100; }),
              1);
    for(int i: {2, 3}) EXPECT_EQ(startsOf(i, storyIdOf("c", s)), 0u) << "peer " << i;
    EXPECT_EQ(portal->ReleaseStory(100, "c", s), CL_SUCCESS);
}

// A held story whose acquisition rows have no roster beside them stays on
// the group those rows name: the hash would put both stories on group 1, but
// an acquire is refused until group 2 registers and then starts them there.
// Rows that disagree are settled by the group most of them name.
TEST_P(HeldStoryGroups, HeldStoryWithoutRosterStartsOnItsAcquisitionGroup)
{
    auto const moved = hashedToGroupOne("held");
    auto const split = hashedToGroupOne("held", {moved});
    storeAcquisition("held", moved, 300, 2);
    storeAcquisition("held", split, 300, 2);
    storeAcquisition("held", split, 301, 2);
    storeAcquisition("held", split, 302, 1);
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);
    connect(100);
    EXPECT_EQ(portal->AcquireStory(100, "held", moved).getErrorCode(), CL_ERR_NO_KEEPERS);
    EXPECT_EQ(portal->AcquireStory(100, "held", split).getErrorCode(), CL_ERR_NO_KEEPERS);
    auto rows = store->rows();
    EXPECT_TRUE(std::none_of(rows.acquisitions.begin(),
                             rows.acquisitions.end(),
                             [&](CatalogAcquisition const& row) { return row.client == 100; }));

    registerGrapher(2, 3);
    registerKeeper(2, 3, 4);
    for(auto const& story: {moved, split})
    {
        auto acquired = portal->AcquireStory(100, "held", story);
        ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS) << story;
        EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(3))}));
        auto id = storyIdOf("held", story);
        for(int i: {0, 1}) EXPECT_EQ(startsOf(i, id), 0u) << story << " peer " << i;
        for(int i: {2, 3}) EXPECT_EQ(startsOf(i, id), 1u) << story << " peer " << i;
    }
    rows = store->rows();
    for(auto const& story: {moved, split})
    {
        auto id = storyIdOf("held", story);
        auto row = std::find_if(rows.recordings.begin(),
                                rows.recordings.end(),
                                [&](CatalogRecording const& r) { return r.story == id; });
        ASSERT_NE(row, rows.recordings.end()) << story;
        EXPECT_EQ(row->group, 2u) << story;
    }
}

// The binding of a rosterless held story lasts until its last holder
// releases it. Both holders' rows name group 2, which never registers, while
// the hash puts the story on group 1: after the first release a new acquire
// is still refused, and after the last one it starts on group 1.
TEST_P(HeldStoryGroups, LastReleaseEndsTheBinding)
{
    auto const s = hashedToGroupOne("held");
    storeAcquisition("held", s, 300, 2);
    storeAcquisition("held", s, 301, 2);
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);
    connect(100);

    ASSERT_EQ(portal->ReleaseStory(300, "held", s), CL_SUCCESS);
    EXPECT_EQ(portal->AcquireStory(100, "held", s).getErrorCode(), CL_ERR_NO_KEEPERS);
    ASSERT_EQ(portal->ReleaseStory(301, "held", s), CL_SUCCESS);
    auto acquired = portal->AcquireStory(100, "held", s);
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(names(acquired.getKeepers()), (std::vector<std::string>{to_string(keeperRecordingService(1))}));
    EXPECT_EQ(startsOf(0, storyIdOf("held", s)), 1u);
}

// A disconnect shares one deadline across every stop it sends, so a stop can
// be called with its deadline already gone. The binding is erased anyway:
// the story no longer has a holder, and its next acquire uses the hash.
TEST_P(HeldStoryGroups, StopWithAnExpiredDeadlineEndsTheBinding)
{
    auto const s = hashedToGroupOne("held");
    StoryId const id = storyIdOf("held", s);
    storeAcquisition("held", s, 300, 2);
    load();
    registerGrapher(1, 1);
    registerKeeper(1, 1, 2);

    auto expired = rpc::RpcDeadline::after(1ms);
    std::this_thread::sleep_for(5ms);
    ASSERT_TRUE(expired.expired());
    registry->notifyRecordingGroupOfStoryRecordingStop(id, &expired);

    std::vector<KeeperIdCard> roster;
    ServiceId player;
    auto deadline = rpc::RpcDeadline::after(120ms);
    EXPECT_EQ(registry->notifyRecordingGroupOfStoryRecordingStart("held", s, id, roster, player, &deadline),
              CL_SUCCESS);
    ASSERT_EQ(roster.size(), 1u);
    EXPECT_EQ(to_string(roster[0]), to_string(keeperOf(1, 1)));
}

// The waves leave K + 4 slots for the largest group, not the one whose
// process registers. Group 2 has three keepers and no held story; group 1's
// grapher registers alone (K = 0 there) with 40 held stories. 7 of the 12
// slots stay free, and an acquire of a new story on group 2 succeeds.
TEST_P(HeldStoryWaves, LeaveSlotsForTheLargestGroup)
{
    for(int i = 0; i < 40; ++i) storeHeld("held", "s" + std::to_string(i), 300, 1, {keeperOf(1, 1)}, ServiceId());
    load();
    connect(100);
    registerGrapher(2, 2);
    for(int i = 3; i <= 5; ++i) registerKeeper(2, i, i);
    delays[0] = 50;
    registerGrapher(1, 1);
    int checks = 0;
    auto until = std::chrono::steady_clock::now() + 8s;
    while(started(0).size() < 30 && std::chrono::steady_clock::now() < until)
    {
        auto tokens = occupy(7, rpc::RpcDeadline::after(20ms));
        EXPECT_EQ(tokens.size(), 7u) << "after " << started(0).size() << " held starts";
        tokens.clear();
        ++checks;
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_GE(checks, 5);
    ASSERT_LT(started(0).size(), 40u);
    EXPECT_EQ(portal->AcquireStory(100, "held", "fresh").getErrorCode(), CL_SUCCESS);
    ASSERT_TRUE(waitFor([&] { return started(0).size() == 40; }, 8s));
}

INSTANTIATE_TEST_SUITE_P(Native, HeldStoryGroups, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Native, HeldStoryRoster, ::testing::Values("ofi+sockets", "ofi+tcp"));
INSTANTIATE_TEST_SUITE_P(Native, HeldStoryWaves, ::testing::Values("ofi+sockets", "ofi+tcp"));
