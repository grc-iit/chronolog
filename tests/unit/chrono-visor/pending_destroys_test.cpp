// Per-group pending destroys on top of #750's destroy. A destroy reaches
// every registered grapher as in #750; a group whose grapher is not
// registered gets a pending_destroys row, which is sent to that grapher when
// it registers and deleted when the grapher reports the destroy finished in
// its stats. The peers are the fake processes of admin_test_fixture.h:
// group 1 has the grapher at provider 1, keeper 1 at provider 2 and the
// player at provider 5; group 2 has only a grapher, at provider 3.
#include "admin_test_fixture.h"

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include <VisorForgetGroups.h>

#include "recording_catalog_store.h"

namespace
{
bool waitFor(std::function<bool()> const& done, std::chrono::milliseconds limit = 3000ms)
{
    auto until = std::chrono::steady_clock::now() + limit;
    while(!done())
    {
        if(std::chrono::steady_clock::now() >= until)
            return false;
        std::this_thread::sleep_for(2ms);
    }
    return true;
}
} // namespace

class PendingDestroys: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    std::unique_ptr<VisorClientPortal> portal;
    StoryId const story = storyIdOf("chronicle", "story");

    bool registerAtSetUp() const override { return false; }
    RpcTimeoutPolicy fixturePolicy() const override
    {
        RpcTimeoutPolicy policy;
        policy.control_ms = 1000;
        policy.attempt_ms = 1000;
        return policy;
    }
    void SetUp() override
    {
        AdminDeadline::SetUp();
        for(auto& d: delays) d = 0;
    }
    // What the visor does at startup, before any process registers.
    void load()
    {
        portal = std::make_unique<VisorClientPortal>(store);
        CatalogSnapshot loaded;
        ASSERT_EQ(portal->LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
        registry->restoreHeldRecordings(loaded);
        portal->core()->bindRegistry(registry);
    }
    int grapherProvider(RecordingGroupId group) const { return group == 1 ? 1 : 3; }
    int peerOf(RecordingGroupId group) const { return grapherProvider(group) - 1; }
    GrapherIdCard grapher(RecordingGroupId group) { return GrapherIdCard(group, service(grapherProvider(group))); }
    // A grapher that unregistered a moment ago may wait for its old admin
    // client's delayed exit.
    void registerGrapher(RecordingGroupId group)
    {
        ASSERT_TRUE(waitFor(
                [&]
                {
                    return registry->registerGrapherProcess(
                                   GrapherRegistrationMsg(grapher(group), service(grapherProvider(group)))) ==
                           CL_SUCCESS;
                }));
    }
    void unregisterGrapher(RecordingGroupId group)
    {
        ASSERT_EQ(registry->unregisterGrapherProcess(grapher(group)), CL_SUCCESS);
    }
    void registerGroupOne()
    {
        registerGrapher(1);
        ASSERT_EQ(registry->registerPlayerProcess(PlayerRegistrationMsg(PlayerIdCard(1, service(5)), service(5))),
                  CL_SUCCESS);
        ASSERT_EQ(registry->registerKeeperProcess(KeeperRegistrationMsg(keeper(1), service(2))), CL_SUCCESS);
    }
    bool groupStored(RecordingGroupId group)
    {
        auto groups = store->rows().recording_groups;
        return std::find(groups.begin(), groups.end(), group) != groups.end();
    }
    // Both groups known to the catalog, group 2's grapher gone.
    void groupTwoAway()
    {
        registerGroupOne();
        registerGrapher(2);
        ASSERT_TRUE(waitFor([&] { return groupStored(1) && groupStored(2); }));
        unregisterGrapher(2);
    }
    void connect(ClientId client)
    {
        uint64_t offset = 0;
        ASSERT_EQ(portal->ClientConnect(0, client, offset), CL_SUCCESS);
    }
    void makeStory(std::string const& chronicle, std::string const& name)
    {
        ASSERT_EQ(portal->AcquireStory(100, chronicle, name).getErrorCode(), CL_SUCCESS);
        ASSERT_EQ(portal->ReleaseStory(100, chronicle, name), CL_SUCCESS);
    }
    int stats(RecordingGroupId group, std::vector<StoryId> finished)
    {
        std::vector<FinishedDestroy> reports;
        {
            std::lock_guard<std::mutex> lock(rosterMutex);
            for(auto id: finished) reports.emplace_back(id, destroyRequests[peerOf(group)][id]);
        }
        return registry->answerGrapherStats(GrapherStatsMsg(grapher(group), 0, std::move(reports)));
    }
    std::size_t pendingRows() { return store->rows().pending_destroys.size(); }
    // The grapher reports `finished` until the rows are gone.
    bool reportUntilCleared(RecordingGroupId group, std::vector<StoryId> const& finished)
    {
        return waitFor([&] { return stats(group, finished) == CL_SUCCESS && pendingRows() == 0; });
    }
    std::vector<std::string> storiesOf(std::string const& chronicle)
    {
        std::vector<std::string> out;
        portal->ShowStories(100, chronicle, out);
        std::sort(out.begin(), out.end());
        return out;
    }
};

// The destroy is confirmed by group 1's grapher and answered CL_SUCCESS;
// group 2's grapher, away, gets a row, and the name stays until that grapher
// registers, is sent the destroy, and reports it finished. The same for a
// chronicle with two stories: the last report deletes the chronicle.
TEST_P(PendingDestroys, RowsClearedByFinishedReport)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");

    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[peerOf(1)].load(), 1);
    EXPECT_EQ(storyDestroys[peerOf(2)].load(), 0);
    auto rows = store->rows();
    ASSERT_EQ(rows.pending_destroys.size(), 1u);
    EXPECT_EQ(rows.pending_destroys[0].group, 2u);
    ASSERT_NE(findStory(rows, "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(rows, "chronicle", "story")->destroyPending, DestroyPending::Confirmed);
    EXPECT_EQ(storiesOf("chronicle"), (std::vector<std::string>{"story"}));

    // A report from the grapher before it registers again clears nothing.
    EXPECT_EQ(stats(2, {story}), CL_ERR_NOT_REGISTERED);
    EXPECT_EQ(pendingRows(), 1u);
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_TRUE(storiesOf("chronicle").empty());
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal->ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);

    makeStory("chronicle", "other");
    unregisterGrapher(2);
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_EQ(chronicleDestroys[peerOf(1)].load(), 1);
    EXPECT_EQ(pendingRows(), 2u);
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::Confirmed);
    // Each row of the chronicle is sent as destroy_story.
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 3; }));
    StoryId const other = storyIdOf("chronicle", "other");
    ASSERT_TRUE(waitFor([&] { return stats(2, {other}) == CL_SUCCESS && pendingRows() == 1; }));
    // The other story went alone; the chronicle waits for the last row.
    EXPECT_EQ(storiesOf("chronicle"), (std::vector<std::string>{"story"}));
    ASSERT_NE(findChronicle(store->rows(), "chronicle"), nullptr);
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_TRUE(store->rows().chronicles.empty());
    EXPECT_TRUE(store->rows().stories.empty());
    std::vector<std::string> names;
    ASSERT_EQ(portal->ShowChronicles(100, names), CL_SUCCESS);
    EXPECT_TRUE(names.empty());
    EXPECT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
}

// The grapher was sent the destroy and went away again before
// it reported; the row stays, and it is sent again when the grapher registers
// again, also after a visor restart. Only the registration that confirmed the
// send can clear it.
TEST_P(PendingDestroys, ResentAfterGrapherRestart)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);

    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    std::this_thread::sleep_for(50ms);
    unregisterGrapher(2);
    EXPECT_EQ(pendingRows(), 1u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);

    // The visor restarts: the rows and the groups come back from the catalog.
    portal.reset();
    registry = KeeperRegistry::Create(fixturePolicy(), fixtureCapacity());
    RPCProviderConf conf;
    conf.PROTO_CONF = protocol;
    conf.IP = "127.0.0.1";
    conf.BASE_PORT = 0;
    conf.SERVICE_PROVIDER_ID = 30;
    ASSERT_EQ(registry->InitializeRegistryService(conf, 0), CL_SUCCESS);
    load();
    registerGroupOne();
    connect(100);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    // Nothing is sent by the acquire: the row waits for its grapher.
    EXPECT_EQ(storyDestroys[peerOf(2)].load(), 1);
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 2; }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// A grapher's list can still hold a story it finished destroying earlier,
// when a later destroy of the same story left a row for its group. That entry
// must not clear the row before the destroy sent again has reached the
// grapher: while the send is unanswered the report is taken (CL_SUCCESS) and
// the row stays.
TEST_P(PendingDestroys, OlderFinishedEntryDoesNotClearANewerRow)
{
    load();
    registerGroupOne();
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return groupStored(1) && groupStored(2); }));
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    // Both graphers registered: no row. Group 2's grapher lists the story.
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[peerOf(2)].load(), 1);
    EXPECT_EQ(pendingRows(), 0u);

    unregisterGrapher(2);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    ASSERT_EQ(pendingRows(), 1u);

    destroyDelays[peerOf(2)] = 400;
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 2; }));
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 1u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// CL_ERR_DESTROY_PENDING is answered only for a name blocked by rows of
// unregistered groups: a create of the chronicle and an acquire of its story
// are refused until the last report, then succeed. An acquire of the story if
// it exists is refused too, and then finds none.
TEST_P(PendingDestroys, RecreateRefusedUntilFinished)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    auto startsBefore = starts[0].load();
    EXPECT_EQ(portal->CreateChronicle(100, "chronicle"), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(portal->CreateChronicle(200, "chronicle"), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(portal->AcquireExistingStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(starts[0].load(), startsBefore);

    registerGrapher(2);
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(portal->AcquireExistingStory(100, "chronicle", "story").getErrorCode(), CL_ERR_NOT_EXIST);
    EXPECT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// Rows exist only while the name is kept, so a story created again after the
// last report cannot meet a report that comes late: the new story stays.
TEST_P(PendingDestroys, LateReportCannotTouchARecreatedStory)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    std::string original;
    {
        std::lock_guard<std::mutex> lock(rosterMutex);
        original = destroyRequests[peerOf(2)].at(story);
    }
    ASSERT_FALSE(original.empty());
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    makeStory("chronicle", "story");
    auto before = store->log().size();
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(store->log().size(), before);
    EXPECT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(storiesOf("chronicle"), (std::vector<std::string>{"story"}));

    unregisterGrapher(2);
    ASSERT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    registerGrapher(2);
    // A direct retry returns after the new destroy has been acknowledged.
    ASSERT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(registry->answerGrapherStats(GrapherStatsMsg(grapher(2), 0, {{story, original}})), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 1u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// With every grapher registered, #750's answers stand: a grapher that does
// not confirm makes the destroy CL_ERR_OUTCOME_UNCONFIRMED, no pending row is
// written, a create blocked by it gets CL_ERR_CHRONICLE_EXISTS and an acquire
// CL_ERR_OUTCOME_UNCONFIRMED, and once the grapher confirms the name is free.
TEST_P(PendingDestroys, RegisteredGraphersKeepTheUnconfirmedAnswers)
{
    load();
    registerGroupOne();
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return groupStored(1) && groupStored(2); }));
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    destroyReplies[peerOf(2)] = CL_ERR_SHUTDOWN_INCOMPLETE;
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(portal->CreateChronicle(100, "chronicle"), CL_ERR_CHRONICLE_EXISTS);
    EXPECT_EQ(pendingRows(), 0u);
    EXPECT_EQ(count(store->log(), "destroyStoryPending"), 2u);
    destroyReplies[peerOf(2)] = CL_SUCCESS;
    EXPECT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 0u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// While a chronicle's destroy is Confirmed with rows left, none of its
// stories is created, acquired or destroyed on its own: the chronicle would
// otherwise be left Confirmed with no row to finish it.
TEST_P(PendingDestroys, StoryOpsInAFlaggedChronicleAreRefused)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    auto before = store->log().size();
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "fresh").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(store->log().size(), before);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "fresh"), nullptr);
    ASSERT_NE(findStory(store->rows(), "chronicle", "story"), nullptr);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story")->destroyPending, DestroyPending::None);
    EXPECT_EQ(findChronicle(store->rows(), "chronicle")->destroyPending, DestroyPending::Confirmed);
    EXPECT_EQ(storyDestroys[peerOf(1)].load(), 0);
}

// A delete that fails to commit answers the stats message with something
// other than CL_SUCCESS, so the grapher keeps its list; the next message
// clears the row.
TEST_P(PendingDestroys, FailedDeleteKeepsTheGraphersList)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    registerGrapher(2);
    // Wait for the send to be confirmed: a report is then taken.
    ASSERT_TRUE(waitFor(
            [&]
            {
                store->failNext = true;
                int answer = stats(2, {story});
                bool tried = count(store->log(), "deletePendingDestroy") != 0;
                if(!tried)
                    store->failNext = false;
                return tried && answer == CL_ERR_UNKNOWN;
            }));
    EXPECT_EQ(pendingRows(), 1u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_ERR_DESTROY_PENDING);
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 0u);
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// A group seen for the first time is stored when its grapher registers, with
// no pending rows; one known already is not written again.
TEST_P(PendingDestroys, FirstRegistrationStoresTheGroup)
{
    load();
    registerGroupOne();
    ASSERT_TRUE(waitFor([&] { return groupStored(1); }));
    EXPECT_EQ(pendingRows(), 0u);
    unregisterGrapher(1);
    registerGrapher(1);
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(count(store->log(), "insertRecordingGroup"), 1u);
}

// --forget-recording-group drops the group's rows before the load: a story
// whose last row it was is deleted, and the next visor run creates it anew.
// The option is refused for a value that is no group id and for an id given
// twice.
TEST_P(PendingDestroys, ForgetGroupDropsRows)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    ASSERT_EQ(pendingRows(), 1u);
    portal.reset();

    std::vector<std::string> args{"chrono-visor", "--forget-recording-group", "2", "-c", "conf.json"};
    std::vector<char*> argv;
    for(auto& a: args) argv.push_back(a.data());
    argv.push_back(nullptr);
    int argc = static_cast<int>(args.size());
    std::vector<RecordingGroupId> groups;
    std::string error;
    ASSERT_EQ(takeForgetRecordingGroups(argc, argv.data(), groups, error), CL_SUCCESS);
    EXPECT_EQ(groups, (std::vector<RecordingGroupId>{2}));
    ASSERT_EQ(argc, 3);
    EXPECT_EQ(std::string(argv[1]), "-c");
    EXPECT_EQ(std::string(argv[2]), "conf.json");

    for(auto bad: {std::vector<std::string>{"v", "--forget-recording-group=2", "--forget-recording-group", "2"},
                   std::vector<std::string>{"v", "--forget-recording-group", "x"},
                   std::vector<std::string>{"v", "--forget-recording-group", " 2"},
                   std::vector<std::string>{"v", "--forget-recording-group", "+2"},
                   std::vector<std::string>{"v", "--forget-recording-group"}})
    {
        std::vector<char*> badv;
        for(auto& a: bad) badv.push_back(a.data());
        badv.push_back(nullptr);
        int badc = static_cast<int>(bad.size());
        EXPECT_EQ(takeForgetRecordingGroups(badc, badv.data(), groups, error), CL_ERR_INVALID_ARG);
    }

    ASSERT_EQ(forgetRecordingGroups(*store, {2}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 0u);
    EXPECT_FALSE(groupStored(2));
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);
    // A group the catalog does not know is skipped.
    EXPECT_EQ(forgetRecordingGroups(*store, {7}), CL_SUCCESS);
}

// The destroy sent at registration is answered with an error. The row stays,
// and the grapher's next stats message sends it again while the grapher
// stays registered; once that send is answered, its report clears the row.
TEST_P(PendingDestroys, FailedResendIsSentAgainAfterTheNextStats)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    destroyReplies[peerOf(2)] = CL_ERR_SHUTDOWN_INCOMPLETE;
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 1u);
    destroyReplies[peerOf(2)] = CL_SUCCESS;
    ASSERT_TRUE(waitFor(
            [&]
            {
                stats(2, {});
                return storyDestroys[peerOf(2)].load() >= 2;
            }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(portal->AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
}

// The send at registration failed and no stats message came since. A second
// destroy of the story, which the now registered grapher confirms, counts as
// that grapher's send: its next report clears the row at once. A chronicle
// destroy does not: the grapher reports only the stories it still had a
// pipeline for, so after it the row is sent again as destroy_story.
TEST_P(PendingDestroys, SecondDestroyConfirmedByTheGrapherIsItsSend)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    destroyReplies[peerOf(2)] = CL_ERR_SHUTDOWN_INCOMPLETE;
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    std::this_thread::sleep_for(50ms);
    destroyReplies[peerOf(2)] = CL_SUCCESS;
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    EXPECT_EQ(storyDestroys[peerOf(2)].load(), 2);
    EXPECT_EQ(pendingRows(), 1u);
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 0u);
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);

    // A chronicle's rows. The story has no pipeline on the grapher, so the
    // grapher's report of the chronicle destroy does not list it.
    makeStory("chronicle", "story");
    unregisterGrapher(2);
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    destroyReplies[peerOf(2)] = CL_ERR_SHUTDOWN_INCOMPLETE;
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 3; }));
    std::this_thread::sleep_for(50ms);
    destroyReplies[peerOf(2)] = CL_SUCCESS;
    EXPECT_EQ(portal->DestroyChronicle(100, "chronicle"), CL_SUCCESS);
    EXPECT_EQ(chronicleDestroys[peerOf(2)].load(), 1);
    EXPECT_EQ(stats(2, {}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 1u);
    ASSERT_TRUE(waitFor(
            [&]
            {
                stats(2, {});
                return storyDestroys[peerOf(2)].load() >= 4;
            }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_TRUE(store->rows().chronicles.empty());
}

// A grapher can finish a destroy and report it before the visor has its
// answer, while the destroy still waits for a slower grapher. Here group 2's
// grapher is sent its row at registration and that send stays out; a second
// destroy of the story reaches it and is answered at once, and its report
// comes while group 1's grapher holds its answer. That report is taken with
// the row left, so the next stats message, with nothing listed, sends the
// destroy again, and the report of that send clears the row.
TEST_P(PendingDestroys, ReportDuringTheDestroyIsSentAgain)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    destroyDelays[peerOf(2)] = 1500;
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    destroyDelays[peerOf(2)] = 0;
    destroyDelays[peerOf(1)] = 600;

    int destroyed = CL_ERR_UNKNOWN;
    std::thread destroy([&] { destroyed = portal->DestroyStory(100, "chronicle", "story"); });
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 2; }));
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(stats(2, {story}), CL_SUCCESS);
    EXPECT_EQ(pendingRows(), 1u);
    destroy.join();
    EXPECT_EQ(destroyed, CL_SUCCESS);
    destroyDelays[peerOf(1)] = 0;

    ASSERT_TRUE(waitFor(
            [&]
            {
                stats(2, {});
                return storyDestroys[peerOf(2)].load() >= 3;
            }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
    EXPECT_EQ(findStory(store->rows(), "chronicle", "story"), nullptr);
}

// The grapher's group cannot be stored at its first registration; the
// worker tries again until it is, so a destroy after a visor restart still
// knows the group.
TEST_P(PendingDestroys, FailedGroupInsertIsRetried)
{
    load();
    registerGroupOne();
    ASSERT_TRUE(waitFor([&] { return groupStored(1); }));
    std::atomic<int> failures{0};
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "insertRecordingGroup 2" && failures.fetch_add(1) < 2)
            store->failNext = true;
    };
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return groupStored(2); }, 5000ms));
    store->onChange = nullptr;
    EXPECT_EQ(count(store->log(), "insertRecordingGroup 2"), 3u);
}

// Group 2's insert keeps failing, so its retries back off: 100, 200, 400,
// then 800 ms. Group 1's first insert succeeds meanwhile; group 2's delay
// goes on doubling (1600 ms after its fifth try), and does not start again at
// 100 ms.
TEST_P(PendingDestroys, AnotherGroupsInsertKeepsTheBackoff)
{
    load();
    std::mutex mutex;
    std::vector<std::chrono::steady_clock::time_point> tries;
    std::atomic<bool> failing{true};
    store->onChange = [&](std::string const& entry)
    {
        if(entry != "insertRecordingGroup 2")
            return;
        {
            std::lock_guard<std::mutex> lock(mutex);
            tries.push_back(std::chrono::steady_clock::now());
        }
        if(failing)
            store->failNext = true;
    };
    // The hook goes before the locals it uses, also when an assertion ends
    // the test early.
    struct Unhook
    {
        RecordingCatalogStore& store;
        ~Unhook() { store.onChange = nullptr; }
    } unhook{*store};
    auto triesSoFar = [&]
    {
        std::lock_guard<std::mutex> lock(mutex);
        return tries.size();
    };
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return triesSoFar() == 4; }, 3000ms));
    registerGrapher(1);
    ASSERT_TRUE(waitFor([&] { return groupStored(1); }));
    ASSERT_TRUE(waitFor([&] { return triesSoFar() == 6; }, 5000ms));
    failing = false;
    ASSERT_TRUE(waitFor([&] { return groupStored(2); }, 8000ms));
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_GT(std::chrono::duration_cast<std::chrono::milliseconds>(tries[5] - tries[4]).count(), 1200);
}

// The report's deletes wait only briefly for operationMutex: while a control
// action holds it, the stats message is answered CL_ERR_UNKNOWN well within
// the grapher's attempt_ms, and the row stays for the next message.
TEST_P(PendingDestroys, ReportDoesNotWaitLongForABusyPortal)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    registerGrapher(2);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    std::this_thread::sleep_for(50ms);
    {
        std::lock_guard<std::mutex> busy(portal->core()->operationMutex);
        auto begin = std::chrono::steady_clock::now();
        EXPECT_EQ(stats(2, {story}), CL_ERR_UNKNOWN);
        EXPECT_LT(std::chrono::steady_clock::now() - begin, 600ms);
        EXPECT_EQ(pendingRows(), 1u);
    }
    ASSERT_TRUE(reportUntilCleared(2, {story}));
}

// A grapher that registers while the destroy commits its rows is not among
// the graphers the destroy goes to, and its registration found no row to
// send: the destroy reaches it once the rows are kept, with no stats message.
TEST_P(PendingDestroys, GrapherRegisteringDuringTheCommitGetsTheDestroy)
{
    load();
    groupTwoAway();
    connect(100);
    ASSERT_EQ(portal->CreateChronicle(100, "chronicle"), CL_SUCCESS);
    makeStory("chronicle", "story");
    bool registered = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("destroyStoryPending", 0) == 0 && !registered)
            registered = registry->registerGrapherProcess(GrapherRegistrationMsg(grapher(2), service(3))) == CL_SUCCESS;
    };
    EXPECT_EQ(portal->DestroyStory(100, "chronicle", "story"), CL_SUCCESS);
    store->onChange = nullptr;
    ASSERT_TRUE(registered);
    EXPECT_EQ(pendingRows(), 1u);
    ASSERT_TRUE(waitFor([&] { return storyDestroys[peerOf(2)].load() == 1; }));
    ASSERT_TRUE(reportUntilCleared(2, {story}));
}

INSTANTIATE_TEST_SUITE_P(Native, PendingDestroys, ::testing::Values("ofi+sockets", "ofi+tcp"));
