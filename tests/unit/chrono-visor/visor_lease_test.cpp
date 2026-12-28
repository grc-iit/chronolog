// Acquisition leases: renewals extend in-memory
// deadlines only, and the lease timer releases an expired hold, or removes a
// client record with no holds, through the release or disconnect path. The
// graphers, keepers and player are the fake peers of admin_test_fixture.h,
// all in recording group 1. The lease table reads a clock the tests move.
#include "admin_test_fixture.h"

#include <algorithm>
#include <string>
#include <vector>

#include <ConnectResponseMsg.h>
#include <RenewAcquisitionsResponseMsg.h>
#include <chronolog_client.h>

#include "recording_catalog_store.h"

namespace
{
bool hasAcquisition(CatalogSnapshot const& rows, StoryId story, ClientId client)
{
    return std::any_of(rows.acquisitions.begin(),
                       rows.acquisitions.end(),
                       [&](CatalogAcquisition const& a) { return a.story == story && a.client == client; });
}

bool hasClient(CatalogSnapshot const& rows, ClientId client)
{
    return std::any_of(rows.clients.begin(),
                       rows.clients.end(),
                       [&](CatalogClient const& c) { return c.client == client; });
}

} // namespace

class VisorLeases: public AdminDeadline
{
protected:
    std::shared_ptr<RecordingCatalogStore> store = std::make_shared<RecordingCatalogStore>();
    StoryId const storyId = storyIdOf("chronicle", "story");
    uint32_t const lease = 30;
    // The lease table's clock: a fixed origin far from zero, moved by advance().
    VisorLeaseTable::Clock::time_point const origin = VisorLeaseTable::Clock::now() + std::chrono::hours(1000);
    std::atomic<int64_t> elapsedMs{0};

    RpcTimeoutPolicy fixturePolicy() const override
    {
        auto policy = AdminDeadline::fixturePolicy();
        auto name = std::string(::testing::UnitTest::GetInstance()->current_test_info()->name());
        if(name.find("SlowAcquire") != std::string::npos)
            policy.control_ms = 2000;
        return policy;
    }
    void SetUp() override
    {
        AdminDeadline::SetUp();
        delays[1] = delays[2] = 0;
    }
    void prepare(VisorClientPortal& portal)
    {
        portal.core()->leaseSecs = lease;
        portal.core()->leases.setClock([this] { return origin + std::chrono::milliseconds(elapsedMs.load()); });
        CatalogSnapshot loaded;
        ASSERT_EQ(portal.LoadCatalog(loaded), CL_SUCCESS);
        registry->restoreUnconfirmedDestructions(loaded);
    }
    void advance(std::chrono::milliseconds by) { elapsedMs += by.count(); }
    std::chrono::milliseconds secs(double s) { return std::chrono::milliseconds(static_cast<int64_t>(s * 1000)); }
    void connect(VisorClientPortal& portal, ClientId client)
    {
        uint64_t offset = 0;
        ASSERT_EQ(portal.ClientConnect(0, client, offset), CL_SUCCESS);
    }
    int stopCount()
    {
        int total = 0;
        for(auto const& s: stops) total += s.load();
        return total;
    }
    int startCount()
    {
        int total = 0;
        for(auto const& s: starts) total += s.load();
        return total;
    }
    bool held(StoryId story, ClientId client) { return hasAcquisition(store->rows(), story, client); }
    // The client renews its record but not its holds, as a client does that
    // is not sure it holds them; its holds still expire.
    void keepRecord(VisorClientPortal& portal, ClientId client)
    {
        ASSERT_EQ(portal.RenewAcquisitions(client, {}).getErrorCode(), CL_SUCCESS);
    }
};

// A renewal pushes the deadline a full lease past the renewal, not past the
// acquire.
TEST_P(VisorLeases, RenewExtendsDeadline)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    auto acquired = portal.AcquireStory(100, "chronicle", "story");
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(acquired.getLeaseSecs(), lease);

    advance(secs(lease * 2.0 / 3));
    auto renewed = portal.RenewAcquisitions(100, {storyId});
    EXPECT_EQ(renewed.getErrorCode(), CL_SUCCESS);
    EXPECT_TRUE(renewed.getNotHeld().empty());
    advance(secs(lease * 2.0 / 3));
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 0);

    advance(secs(lease / 3.0) + 10ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(storyId, 100));
}

// The last holder's lease runs out: its row goes, the stop is sent once, and
// the client's own release afterwards finds nothing to release.
TEST_P(VisorLeases, ExpiryReleasesAndStopsWhenLastHolder)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    advance(secs(lease) - 10ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 0);

    advance(20ms);
    keepRecord(portal, 100);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(storyId, 100));
    int const stopsAtExpiry = stopCount();
    EXPECT_GT(stopsAtExpiry, 0);
    for(int i = 0; i < 5; ++i) EXPECT_LE(stops[i].load(), 1) << i;
    EXPECT_EQ(count(store->log(), "deleteAcquisition"), 1u);

    portal.core()->ExpireLeases();
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);
    EXPECT_EQ(stopCount(), stopsAtExpiry);
    auto renewed = portal.RenewAcquisitions(100, {storyId});
    ASSERT_EQ(renewed.getNotHeld().size(), 1u);
    EXPECT_EQ(renewed.getNotHeld()[0], storyId);
}

// One holder's lease runs out while another client renews: only the first
// acquisition goes, and the story keeps recording.
TEST_P(VisorLeases, ExpiryKeepsRecordingWhenAnotherClientHolds)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    connect(portal, 200);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    advance(secs(lease / 2.0));
    EXPECT_EQ(portal.RenewAcquisitions(200, {storyId}).getErrorCode(), CL_SUCCESS);
    advance(secs(lease / 2.0) + 10ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(storyId, 100));
    EXPECT_TRUE(held(storyId, 200));
    EXPECT_EQ(stopCount(), 0);
    EXPECT_TRUE(portal.RenewAcquisitions(200, {storyId}).getNotHeld().empty());

    EXPECT_EQ(portal.ReleaseStory(200, "chronicle", "story"), CL_SUCCESS);
    EXPECT_GT(stopCount(), 0);
}

// The reply names the listed stories the client holds no acquisition of. A
// client the visor has no record of gets CL_ERR_NO_CONNECTION.
TEST_P(VisorLeases, RenewReportsNotHeld)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    StoryId const other = storyIdOf("chronicle", "other");
    auto renewed = portal.RenewAcquisitions(100, {storyId, other});
    EXPECT_EQ(renewed.getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(renewed.getNotHeld().size(), 1u);
    EXPECT_EQ(renewed.getNotHeld()[0], other);

    ASSERT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_SUCCESS);
    renewed = portal.RenewAcquisitions(100, {storyId});
    EXPECT_EQ(renewed.getErrorCode(), CL_SUCCESS);
    ASSERT_EQ(renewed.getNotHeld().size(), 1u);
    EXPECT_EQ(renewed.getNotHeld()[0], storyId);

    EXPECT_EQ(portal.RenewAcquisitions(100, {}).getErrorCode(), CL_SUCCESS);
    auto unknown = portal.RenewAcquisitions(999, {storyId});
    EXPECT_EQ(unknown.getErrorCode(), CL_ERR_NO_CONNECTION);
    ASSERT_EQ(unknown.getNotHeld().size(), 1u);
}

// A loaded acquisition expires one full lease after startup, whatever the
// clock read when it was stored, and its client's record goes with it.
TEST_P(VisorLeases, FullLeaseAfterRestart)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    StoryId const loaded = storyIdOf("old", "a");
    ASSERT_EQ(store->inner.insertStory(loaded, chronicleId("old"), "old", "a"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertClient(300), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({loaded, 300, 1, lease}), CL_SUCCESS);
    // The visor was down for many leases.
    advance(std::chrono::hours(24));
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(loaded, 300));

    advance(secs(lease) - 10ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(loaded, 300));
    EXPECT_TRUE(hasClient(store->rows(), 300));

    advance(20ms);
    keepRecord(portal, 100);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(loaded, 300));
    EXPECT_FALSE(hasClient(store->rows(), 300));
    EXPECT_EQ(portal.DestroyStory(100, "old", "a"), CL_SUCCESS);
}

// The client's release runs between the timer's scan and its
// claim, and in the other order: either way one of them releases, and the
// stop goes out once.
TEST_P(VisorLeases, ExpiryRacesRelease)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    int released = CL_ERR_UNKNOWN;
    portal.core()->afterLeaseScan = [&] { released = portal.ReleaseStory(100, "chronicle", "story"); };
    portal.core()->ExpireLeases();
    portal.core()->afterLeaseScan = nullptr;
    EXPECT_EQ(released, CL_SUCCESS);
    EXPECT_FALSE(held(storyId, 100));
    int const stopsOnce = stopCount();
    EXPECT_GT(stopsOnce, 0);
    EXPECT_EQ(count(store->log(), "deleteAcquisition"), 1u);

    // The expiry first, then the release.
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    portal.core()->ExpireLeases();
    EXPECT_EQ(portal.ReleaseStory(100, "chronicle", "story"), CL_ERR_NOT_ACQUIRED);
    EXPECT_FALSE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 2 * stopsOnce);
    EXPECT_EQ(count(store->log(), "deleteAcquisition"), 2u);
}

// The holder acquires the story again between the timer's
// scan and its claim: the repeated acquire renews the lease and the expiry
// does nothing. In the other order the expiry releases and stops the story,
// and the acquire is a new one that starts it again.
TEST_P(VisorLeases, ExpiryRacesReacquire)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    int const startsOnce = startCount();
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    int reacquired = CL_ERR_UNKNOWN;
    portal.core()->afterLeaseScan = [&] { reacquired = portal.AcquireStory(100, "chronicle", "story").getErrorCode(); };
    portal.core()->ExpireLeases();
    portal.core()->afterLeaseScan = nullptr;
    EXPECT_EQ(reacquired, CL_SUCCESS);
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 0);
    EXPECT_EQ(count(store->log(), "deleteAcquisition"), 0u);
    // The lease runs from the repeated acquire.
    advance(secs(lease) - 20ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(storyId, 100));

    // The expiry first, then the acquire.
    advance(30ms);
    keepRecord(portal, 100);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(storyId, 100));
    int const stopsOnce = stopCount();
    EXPECT_GT(stopsOnce, 0);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(startCount(), 2 * startsOnce);
    EXPECT_EQ(stopCount(), stopsOnce);
    EXPECT_EQ(count(store->log(), "insertAcquisition"), 2u);
}

// A renewal changes nothing in the store.
TEST_P(VisorLeases, RenewWritesNoRow)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    auto changesBefore = store->log().size();
    for(int i = 0; i < 10; ++i)
    {
        advance(secs(lease / 3.0));
        EXPECT_EQ(portal.RenewAcquisitions(100, {storyId}).getErrorCode(), CL_SUCCESS);
        portal.core()->ExpireLeases();
    }
    EXPECT_EQ(portal.RenewAcquisitions(100, {}).getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(portal.RenewAcquisitions(999, {storyId}).getErrorCode(), CL_ERR_NO_CONNECTION);
    EXPECT_EQ(store->log().size(), changesBefore);
    EXPECT_TRUE(held(storyId, 100));
}

TEST_P(VisorLeases, ConnectRefusesMismatchedProtocolVersions)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal, true);
    tl::engine client(protocol, THALLIUM_CLIENT_MODE);
    auto visor = client.lookup(portal.core()->engine->self());
    tl::provider_handle handle(visor, 40);
    auto connectRpc = client.define("Connect");
    ClientId const clientId = 200;

    for(auto version: {CLIENT_PROTOCOL_VERSION - 1, CLIENT_PROTOCOL_VERSION + 1})
    {
        SCOPED_TRACE(version);
        ConnectResponseMsg refused = connectRpc.on(handle)(uint32_t{0}, clientId, version);
        EXPECT_EQ(refused.getErrorCode(), CL_ERR_PROTOCOL_VERSION_MISMATCH);
        EXPECT_FALSE(hasClient(store->rows(), clientId));
        EXPECT_FALSE(portal.core()->clients.get_client_info(clientId));
        EXPECT_FALSE(portal.core()->leases.knows(clientId));
    }

    ConnectResponseMsg connected = connectRpc.on(handle)(uint32_t{0}, clientId, CLIENT_PROTOCOL_VERSION);
    ASSERT_EQ(connected.getErrorCode(), CL_SUCCESS);
    EXPECT_TRUE(hasClient(store->rows(), clientId));
    EXPECT_TRUE(portal.core()->clients.get_client_info(clientId));
    EXPECT_TRUE(portal.core()->leases.knows(clientId));
}

// An acquire holds operationMutex for control_ms and both handler streams
// hold a request behind it: a renewal sent over RPC still answers at once,
// and the replies of Connect and AcquireStory carry the lease length.
TEST_P(VisorLeases, RenewIsNotBlockedBySlowAcquire)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal, true);
    tl::engine client(protocol, THALLIUM_CLIENT_MODE);
    auto visor = client.lookup(portal.core()->engine->self());
    tl::provider_handle handle(visor, 40);
    auto connectRpc = client.define("Connect");
    auto acquireRpc = client.define("AcquireStory");
    auto renewRpc = client.define("RenewAcquisitions");
    ConnectResponseMsg connected =
            connectRpc.on(handle)(uint32_t{0}, ClientId{200}, static_cast<uint32_t>(CLIENT_PROTOCOL_VERSION));
    ASSERT_EQ(connected.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(connected.getLeaseSecs(), lease);
    AcquireStoryResponseMsg acquired =
            acquireRpc.on(handle)(ClientId{200}, std::string("chronicle"), std::string("story"));
    ASSERT_EQ(acquired.getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(acquired.getLeaseSecs(), lease);

    std::vector<tl::async_response> slow;
    {
        std::unique_lock<std::mutex> busy(portal.core()->operationMutex);
        for(auto name: {"a", "b"})
            slow.push_back(acquireRpc.on(handle).async(ClientId{200}, std::string("chronicle"), std::string(name)));
        std::this_thread::sleep_for(100ms);
        auto sent = std::chrono::steady_clock::now();
        RenewAcquisitionsResponseMsg renewed = renewRpc.on(handle)(ClientId{200}, std::vector<StoryId>{storyId});
        auto took = std::chrono::steady_clock::now() - sent;
        EXPECT_EQ(renewed.getErrorCode(), CL_SUCCESS);
        EXPECT_TRUE(renewed.getNotHeld().empty());
        EXPECT_LT(took, 500ms);
        for(auto& r: slow) EXPECT_FALSE(r.received());
    }
    for(auto& r: slow) r.wait();
    EXPECT_EQ(portal.ReleaseStory(200, "chronicle", "story"), CL_SUCCESS);
}

// A connected client that holds nothing and never renews loses its record
// after one lease: its row goes and its next acquire gets
// CL_ERR_NO_CONNECTION. Its Disconnect still gets CL_SUCCESS, and it can
// Connect again. One that renews with an empty list keeps the record.
TEST_P(VisorLeases, ClientWithoutHoldsExpiresAfterOneLeaseWithoutRenewal)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    connect(portal, 200);
    connect(portal, 201);
    advance(secs(lease * 2.0 / 3));
    EXPECT_EQ(portal.RenewAcquisitions(201, {}).getErrorCode(), CL_SUCCESS);
    advance(secs(lease / 3.0) + 10ms);
    portal.core()->ExpireLeases();
    auto rows = store->rows();
    EXPECT_FALSE(hasClient(rows, 200));
    EXPECT_TRUE(hasClient(rows, 201));
    EXPECT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_ERR_NO_CONNECTION);
    EXPECT_EQ(portal.RenewAcquisitions(200, {}).getErrorCode(), CL_ERR_NO_CONNECTION);
    EXPECT_EQ(portal.ClientDisconnect(200), CL_SUCCESS);
    connect(portal, 200);
    EXPECT_TRUE(hasClient(store->rows(), 200));
    EXPECT_EQ(portal.RenewAcquisitions(200, {}).getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(portal.ClientDisconnect(200), CL_SUCCESS);
    EXPECT_EQ(portal.AcquireStory(201, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    EXPECT_EQ(portal.ClientDisconnect(201), CL_SUCCESS);
}

// The timer thread expires a lease without being called, and stops with
// ShutdownServices.
TEST_P(VisorLeases, TimerExpiresLeases)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    portal.core()->StartLeaseTimer(20ms);
    std::this_thread::sleep_for(100ms);
    EXPECT_TRUE(held(storyId, 100));
    advance(secs(lease) + 10ms);
    auto until = std::chrono::steady_clock::now() + 5s;
    while(held(storyId, 100) && std::chrono::steady_clock::now() < until) std::this_thread::sleep_for(10ms);
    EXPECT_FALSE(held(storyId, 100));
    portal.ShutdownServices();
    EXPECT_FALSE(portal.core()->leaseTimer.joinable());
}

// The delete of an expired hold's row fails: the row and the hold stay and no
// stop is sent. A second later the expiry runs again, deletes the row and
// sends the stop once.
TEST_P(VisorLeases, FailedExpiryCommitIsRetried)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    ASSERT_EQ(portal.AcquireStory(100, "chronicle", "story").getErrorCode(), CL_SUCCESS);
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    bool failed = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("deleteAcquisition", 0) == 0 && !failed)
        {
            failed = true;
            store->failNext = true;
        }
    };
    portal.core()->ExpireLeases();
    EXPECT_TRUE(failed);
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 0);
    EXPECT_EQ(portal.DestroyStory(200, "chronicle", "story"), CL_ERR_ACQUIRED);

    advance(500ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(storyId, 100));
    EXPECT_EQ(stopCount(), 0);

    advance(510ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(storyId, 100));
    int const stopsOnce = stopCount();
    EXPECT_GT(stopsOnce, 0);
    for(int i = 0; i < 5; ++i) EXPECT_LE(stops[i].load(), 1) << i;
    portal.core()->ExpireLeases();
    EXPECT_EQ(stopCount(), stopsOnce);
}

// The same for the record of a client with no holds: its row and record stay
// after a failed delete, and go a second later.
TEST_P(VisorLeases, FailedClientExpiryCommitIsRetried)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    connect(portal, 200);
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    bool failed = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "deleteClient 200" && !failed)
        {
            failed = true;
            store->failNext = true;
        }
    };
    portal.core()->ExpireLeases();
    EXPECT_TRUE(failed);
    EXPECT_TRUE(hasClient(store->rows(), 200));
    EXPECT_TRUE(portal.core()->leases.knows(200));
    EXPECT_NE(portal.core()->clients.get_client_info(200), nullptr);

    advance(500ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(hasClient(store->rows(), 200));

    advance(510ms);
    keepRecord(portal, 100);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(hasClient(store->rows(), 200));
    EXPECT_FALSE(portal.core()->leases.knows(200));
    EXPECT_EQ(portal.AcquireStory(200, "chronicle", "story").getErrorCode(), CL_ERR_NO_CONNECTION);
}

// A loaded acquisition stored with a lease longer than the configured one
// keeps the stored length, at startup and after a renewal.
TEST_P(VisorLeases, LoadedAcquisitionKeepsItsLongerStoredLease)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    StoryId const loaded = storyIdOf("old", "a");
    ASSERT_EQ(store->inner.insertStory(loaded, chronicleId("old"), "old", "a"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertClient(300), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({loaded, 300, 1, 2 * lease}), CL_SUCCESS);
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    advance(secs(lease) + 10ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(loaded, 300));

    EXPECT_TRUE(portal.RenewAcquisitions(300, {loaded}).getNotHeld().empty());
    advance(secs(2 * lease) - 20ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(loaded, 300));
    advance(30ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(loaded, 300));
}

// A client connected with a longer lease than the restarted visor is
// configured with renews at a third of that longer lease. Its record, with no
// holds, keeps the stored length at startup and after a renewal; it would
// otherwise expire between two renewals and the client could not acquire.
TEST_P(VisorLeases, LoadedClientKeepsItsLongerStoredLease)
{
    ASSERT_EQ(store->inner.insertClient(300, 2 * lease), CL_SUCCESS);
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    advance(secs(lease) + 10ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(portal.core()->leases.knows(300));
    EXPECT_TRUE(hasClient(store->rows(), 300));

    keepRecord(portal, 300);
    advance(secs(2 * lease) - 20ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(portal.core()->leases.knows(300));
    advance(30ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(portal.core()->leases.knows(300));
    EXPECT_FALSE(hasClient(store->rows(), 300));
}

// The same for a client record with no hold: the expiry's deleteClient
// fails once, and a renewal during the retry delay extends the record by
// the stored lease, not the shorter configured one.
TEST_P(VisorLeases, RecordRenewedAfterFailedExpiryKeepsTheLongerStoredLease)
{
    ASSERT_EQ(store->inner.insertClient(300, 2 * lease), CL_SUCCESS);
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    advance(secs(2 * lease) + 10ms);
    bool failed = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry == "deleteClient 300" && !failed)
        {
            failed = true;
            store->failNext = true;
        }
    };
    portal.core()->ExpireLeases();
    ASSERT_TRUE(failed);
    ASSERT_TRUE(portal.core()->leases.knows(300));

    advance(500ms);
    keepRecord(portal, 300);
    advance(secs(2 * lease) - 20ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(portal.core()->leases.knows(300));
    EXPECT_TRUE(hasClient(store->rows(), 300));
    advance(30ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(portal.core()->leases.knows(300));
    EXPECT_FALSE(hasClient(store->rows(), 300));
}

// Connect stores the lease the client is answered with.
TEST_P(VisorLeases, ConnectStoresTheClientLease)
{
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    connect(portal, 300);
    auto const rows = store->rows();
    auto client = std::find_if(rows.clients.begin(),
                               rows.clients.end(),
                               [](CatalogClient const& c) { return c.client == 300; });
    ASSERT_NE(client, rows.clients.end());
    EXPECT_EQ(client->lease_secs, lease);
}

TEST_P(VisorLeases, RenewalAfterFailedExpiryKeepsTheLongerStoredLease)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    StoryId const loaded = storyIdOf("old", "a");
    ASSERT_EQ(store->inner.insertStory(loaded, chronicleId("old"), "old", "a"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertClient(300), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertAcquisition({loaded, 300, 1, 2 * lease}), CL_SUCCESS);
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    advance(secs(2 * lease) + 10ms);
    keepRecord(portal, 300);
    bool failed = false;
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("deleteAcquisition", 0) == 0 && !failed)
        {
            failed = true;
            store->failNext = true;
        }
    };
    portal.core()->ExpireLeases();
    ASSERT_TRUE(failed);
    ASSERT_TRUE(held(loaded, 300));

    advance(500ms);
    ASSERT_TRUE(portal.RenewAcquisitions(300, {loaded}).getNotHeld().empty());
    advance(secs(2 * lease) - 20ms);
    portal.core()->ExpireLeases();
    EXPECT_TRUE(held(loaded, 300));
    advance(30ms);
    portal.core()->ExpireLeases();
    EXPECT_FALSE(held(loaded, 300));
}

// After a full restart every loaded hold has the same deadline. While the
// timer works through them, each commit slowed down as an fsync would be, a
// client request waiting for operationMutex still runs within its control_ms
// (120 ms here), not after the whole pass.
TEST_P(VisorLeases, RequestRunsDuringALongExpiryPass)
{
    ASSERT_EQ(store->inner.insertChronicle(chronicleId("old"), "old"), CL_SUCCESS);
    ASSERT_EQ(store->inner.insertClient(300), CL_SUCCESS);
    int const holds = 150;
    for(int i = 0; i < holds; ++i)
    {
        auto name = "s" + std::to_string(i);
        StoryId id = storyIdOf("old", name);
        ASSERT_EQ(store->inner.insertStory(id, chronicleId("old"), "old", name), CL_SUCCESS);
        ASSERT_EQ(store->inner.insertAcquisition({id, 300, 1, lease}), CL_SUCCESS);
    }
    VisorClientPortal portal(store);
    prepare(portal);
    attach(portal);
    std::promise<void> passStarted;
    std::atomic<bool> signalled{false};
    store->onChange = [&](std::string const& entry)
    {
        if(entry.rfind("deleteAcquisition", 0) != 0)
            return;
        if(!signalled.exchange(true))
            passStarted.set_value();
        std::this_thread::sleep_for(5ms);
    };
    advance(secs(lease) + 10ms);
    keepRecord(portal, 100);
    std::thread pass([&] { portal.core()->ExpireLeases(); });
    passStarted.get_future().wait();
    std::vector<std::string> names;
    for(int i = 0; i < 5; ++i)
    {
        auto sent = std::chrono::steady_clock::now();
        EXPECT_EQ(portal.ShowChronicles(100, names), CL_SUCCESS) << i;
        EXPECT_LT(std::chrono::steady_clock::now() - sent, 120ms) << i;
    }
    auto deletedWhileRequests = count(store->log(), "deleteAcquisition");
    pass.join();
    store->onChange = nullptr;
    EXPECT_LT(deletedWhileRequests, static_cast<std::size_t>(holds));
    EXPECT_EQ(count(store->log(), "deleteAcquisition"), static_cast<std::size_t>(holds));
    EXPECT_TRUE(store->rows().acquisitions.empty());
}

INSTANTIATE_TEST_SUITE_P(Native, VisorLeases, ::testing::Values("ofi+sockets", "ofi+tcp"));
