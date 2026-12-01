#include "admin_test_fixture.h"
#include <KeeperRegClient.h>
#include <RegistrationBackoff.h>
#include <deque>
#include <optional>
#include <utility>
#include <vector>

using Monitor = chronolog::RegistrationMonitor;
using Clock = Monitor::Clock;

namespace
{
// A visor as a keeper, grapher or player sees it through its stats and
// registration calls.
struct FakeVisor
{
    enum State
    {
        Down,         // Killed: no call is answered.
        Knows,        // Running and the process is registered.
        DoesNotKnow,  // Running without the process, as after a relaunch.
        ShuttingDown, // The SIGTERM grace of --restart-visor: registrations refused.
    };
    State state = Knows;
    // What a visor in its managed stop answers a stats message.
    int shuttingDownStats = CL_ERR_UNKNOWN;
    std::vector<Clock::time_point> stats, registrations;
    std::pair<int, bool> answerStats(Clock::time_point now)
    {
        stats.push_back(now);
        switch(state)
        {
            case Down:
                return {CL_ERR_OUTCOME_UNCONFIRMED, false};
            case Knows:
                return {CL_SUCCESS, true};
            case DoesNotKnow:
                return {CL_ERR_NOT_REGISTERED, true};
            case ShuttingDown:
                return {shuttingDownStats, true};
        }
        return {CL_ERR_UNKNOWN, true};
    }
    std::pair<int, bool> answerRegistration(Clock::time_point now)
    {
        registrations.push_back(now);
        switch(state)
        {
            case Down:
                return {CL_ERR_OUTCOME_UNCONFIRMED, false};
            case Knows:
            case DoesNotKnow:
                state = Knows;
                return {CL_SUCCESS, true};
            case ShuttingDown:
                return {CL_ERR_UNKNOWN, true};
        }
        return {CL_ERR_UNKNOWN, true};
    }
};

// Drives a monitor on an injected clock in 10 ms steps. Each call takes
// `latency` to settle; a call to a visor that is down settles after the
// attempt deadline.
struct Driver
{
    Clock::time_point now{};
    Monitor monitor{now};
    FakeVisor visor;
    Clock::duration latency = std::chrono::milliseconds(2);
    Clock::duration attempt = std::chrono::milliseconds(50);
    std::optional<std::pair<Clock::time_point, std::pair<int, bool>>> pending;
    void step()
    {
        if(pending && now >= pending->first)
        {
            auto [status, answered] = pending->second;
            if(monitor.inFlight() == Monitor::SendStats)
                monitor.statsSettled(now, status, answered);
            else
                monitor.registrationSettled(now, status, answered);
            pending.reset();
        }
        auto due = monitor.due(now);
        if(due != Monitor::Wait)
        {
            auto reply = due == Monitor::SendStats ? visor.answerStats(now) : visor.answerRegistration(now);
            monitor.started(now, CL_SUCCESS);
            pending.emplace(now + (reply.second ? latency : attempt), reply);
        }
        now += std::chrono::milliseconds(10);
    }
    void runFor(Clock::duration d)
    {
        auto end = now + d;
        while(now < end) step();
    }
    // Runs until the process is registered with the visor, at most `limit`.
    bool runUntilKnown(Clock::duration limit)
    {
        auto end = now + limit;
        while(now < end && !(visor.state == FakeVisor::Knows && monitor.inFlight() == Monitor::Wait)) step();
        return visor.state == FakeVisor::Knows;
    }
};

std::vector<long> gaps(std::vector<Clock::time_point> const& times)
{
    std::vector<long> out;
    for(std::size_t i = 1; i < times.size(); ++i)
        out.push_back(std::chrono::duration_cast<std::chrono::milliseconds>(times[i] - times[i - 1]).count());
    return out;
}

// A fake registry client for pumpRegistration: each call settles on the next
// pass with the scripted answer.
struct FakeClient
{
    std::deque<chronolog::rpc::RegistrySession::Reply> statsReplies, registerReplies;
    std::optional<chronolog::rpc::RegistrySession::Reply> stats, registration;
    unsigned statsSent = 0, registrationsSent = 0;
    int start_stats_msg(int)
    {
        ++statsSent;
        stats = statsReplies.front();
        statsReplies.pop_front();
        return CL_SUCCESS;
    }
    int start_register_again_msg(int)
    {
        ++registrationsSent;
        registration = registerReplies.front();
        registerReplies.pop_front();
        return CL_SUCCESS;
    }
    std::optional<chronolog::rpc::RegistrySession::Reply> take_stats_reply() { return std::exchange(stats, {}); }
    std::optional<chronolog::rpc::RegistrySession::Reply> take_register_reply()
    {
        return std::exchange(registration, {});
    }
};

// A registry service on ofi+tcp loopback with a keeper, a grapher and a player
// of recording group 1 registered.
struct Visor
{
    std::string const protocol = "ofi+tcp";
    std::shared_ptr<KeeperRegistry> registry;
    ServiceId service(uint16_t provider) { return ServiceId(protocol, "127.0.0.1", 39000, provider); }
    KeeperIdCard keeper(RecordingGroupId group, uint16_t port)
    {
        return KeeperIdCard(group, ServiceId(protocol, "127.0.0.1", port, 10));
    }
    Visor()
    {
        chrono_monitor::initialize("console", "", LogLevel::critical, "B07", 1048576, 1, LogLevel::critical);
        RpcTimeoutPolicy policy;
        policy.control_ms = 120;
        policy.attempt_ms = 120;
        registry = KeeperRegistry::Create(policy, 8);
        RPCProviderConf conf;
        conf.PROTO_CONF = protocol;
        conf.IP = "127.0.0.1";
        conf.BASE_PORT = 0;
        conf.SERVICE_PROVIDER_ID = 30;
        EXPECT_EQ(registry->InitializeRegistryService(conf, 0), CL_SUCCESS);
        EXPECT_EQ(registry->registerGrapherProcess(GrapherRegistrationMsg(GrapherIdCard(1, service(1)), service(1))),
                  CL_SUCCESS);
        EXPECT_EQ(registry->registerPlayerProcess(PlayerRegistrationMsg(PlayerIdCard(1, service(5)), service(5))),
                  CL_SUCCESS);
        EXPECT_EQ(registry->registerKeeperProcess(KeeperRegistrationMsg(keeper(1, 30001), service(2))), CL_SUCCESS);
    }
    ~Visor()
    {
        std::this_thread::sleep_for(350ms);
        registry.reset();
    }
};
} // namespace

// A stats message from a process the visor knows is answered CL_SUCCESS; one
// from a keeper, grapher or player it does not know, in a group it knows or
// not, or that has unregistered, gets CL_ERR_NOT_REGISTERED.
TEST(Reregistration, UnknownProcessGetsNotRegistered)
{
    Visor visor;
    auto& registry = *visor.registry;
    EXPECT_EQ(registry.answerKeeperStats(KeeperStatsMsg(visor.keeper(1, 30001))), CL_SUCCESS);
    EXPECT_EQ(registry.answerKeeperStats(KeeperStatsMsg(visor.keeper(1, 30002))), CL_ERR_NOT_REGISTERED);
    EXPECT_EQ(registry.answerKeeperStats(KeeperStatsMsg(visor.keeper(2, 30001))), CL_ERR_NOT_REGISTERED);

    EXPECT_EQ(registry.answerGrapherStats(GrapherStatsMsg(GrapherIdCard(1, visor.service(1)))), CL_SUCCESS);
    EXPECT_EQ(registry.answerGrapherStats(GrapherStatsMsg(GrapherIdCard(1, visor.service(7)))), CL_ERR_NOT_REGISTERED);
    EXPECT_EQ(registry.answerGrapherStats(GrapherStatsMsg(GrapherIdCard(2, visor.service(1)))), CL_ERR_NOT_REGISTERED);

    EXPECT_EQ(registry.answerPlayerStats(PlayerStatsMsg(PlayerIdCard(1, visor.service(5)))), CL_SUCCESS);
    EXPECT_EQ(registry.answerPlayerStats(PlayerStatsMsg(PlayerIdCard(1, visor.service(8)))), CL_ERR_NOT_REGISTERED);
    EXPECT_EQ(registry.answerPlayerStats(PlayerStatsMsg(PlayerIdCard(2, visor.service(5)))), CL_ERR_NOT_REGISTERED);

    ASSERT_EQ(registry.unregisterKeeperProcess(visor.keeper(1, 30001)), CL_SUCCESS);
    EXPECT_EQ(registry.answerKeeperStats(KeeperStatsMsg(visor.keeper(1, 30001))), CL_ERR_NOT_REGISTERED);
    ASSERT_EQ(registry.unregisterGrapherProcess(GrapherIdCard(1, visor.service(1))), CL_SUCCESS);
    EXPECT_EQ(registry.answerGrapherStats(GrapherStatsMsg(GrapherIdCard(1, visor.service(1)))), CL_ERR_NOT_REGISTERED);
    ASSERT_EQ(registry.unregisterPlayerProcess(PlayerIdCard(1, visor.service(5))), CL_SUCCESS);
    EXPECT_EQ(registry.answerPlayerStats(PlayerStatsMsg(PlayerIdCard(1, visor.service(5)))), CL_ERR_NOT_REGISTERED);
}

// The stats RPC has a reply now: a keeper's registry client gets the visor's
// CL_SUCCESS and CL_ERR_NOT_REGISTERED as answers.
TEST(Reregistration, StatsReplyReachesTheKeeper)
{
    Visor visor;
    auto engine = std::make_shared<tl::engine>(visor.protocol + "://127.0.0.1:0", THALLIUM_SERVER_MODE, true, 1);
    auto runtime = std::make_shared<rpc::RpcRuntime>(2);
    RpcTimeoutPolicy policy;
    policy.attempt_ms = 2000;
    auto owner = rpc::RpcBulkOwner::Create(engine, runtime, policy, false);
    std::unique_ptr<KeeperRegistryClient> client(
            KeeperRegistryClient::CreateKeeperRegistryClient(owner,
                                                             KeeperRegistryTestAccess::address(*visor.registry),
                                                             30,
                                                             rpc::RpcDeadline::after(5s)));
    ASSERT_TRUE(client);
    auto ask = [&](KeeperIdCard const& keeper) -> std::optional<rpc::RegistrySession::Reply>
    {
        EXPECT_EQ(client->start_stats_msg(KeeperStatsMsg(keeper)), CL_SUCCESS);
        auto end = Clock::now() + 5s;
        while(Clock::now() < end)
        {
            if(auto reply = client->take_stats_reply())
                return reply;
            std::this_thread::sleep_for(1ms);
        }
        return std::nullopt;
    };
    auto known = ask(visor.keeper(1, 30001));
    ASSERT_TRUE(known);
    EXPECT_TRUE(known->answered);
    EXPECT_EQ(known->status, CL_SUCCESS);
    auto unknown = ask(visor.keeper(1, 30002));
    ASSERT_TRUE(unknown);
    EXPECT_TRUE(unknown->answered);
    EXPECT_EQ(unknown->status, CL_ERR_NOT_REGISTERED);
    // A registration again after the startup one is sent, not answered from
    // the earlier success: a relaunched visor would not know the keeper.
    EXPECT_EQ(client->send_register_msg(KeeperRegistrationMsg(visor.keeper(1, 30003), visor.service(2))), CL_SUCCESS);
    EXPECT_EQ(client->start_register_again_msg(KeeperRegistrationMsg(visor.keeper(1, 30004), visor.service(3))),
              CL_SUCCESS);
    std::optional<rpc::RegistrySession::Reply> again;
    for(auto end = Clock::now() + 5s; !again && Clock::now() < end; std::this_thread::sleep_for(1ms))
        again = client->take_register_reply();
    ASSERT_TRUE(again);
    EXPECT_TRUE(again->answered);
    EXPECT_EQ(again->status, CL_SUCCESS);
    auto registered = ask(visor.keeper(1, 30004));
    ASSERT_TRUE(registered);
    EXPECT_EQ(registered->status, CL_SUCCESS);
}

// In the SIGTERM grace of --restart-visor the visor refuses registrations; its
// stats answer is not CL_ERR_NOT_REGISTERED, since it still knows the process.
TEST(Reregistration, ShuttingDownVisorRefusesWithoutSayingNotRegistered)
{
    Visor visor;
    visor.registry->quiescePublic();
    EXPECT_EQ(visor.registry->answerKeeperStats(KeeperStatsMsg(visor.keeper(1, 30001))), CL_ERR_UNKNOWN);
    EXPECT_EQ(visor.registry->answerGrapherStats(GrapherStatsMsg(GrapherIdCard(1, visor.service(1)))), CL_ERR_UNKNOWN);
    EXPECT_EQ(visor.registry->answerPlayerStats(PlayerStatsMsg(PlayerIdCard(1, visor.service(5)))), CL_ERR_UNKNOWN);
    EXPECT_EQ(visor.registry->registerKeeperProcess(KeeperRegistrationMsg(visor.keeper(1, 30002), visor.service(3))),
              CL_ERR_UNKNOWN);
}

TEST(Reregistration, BackoffDelaysDoubleFrom100msTo5s)
{
    chronolog::RegistrationBackoff backoff;
    std::vector<long> delays;
    for(int i = 0; i < 10; ++i) delays.push_back(backoff.failed().count());
    EXPECT_EQ(delays, (std::vector<long>{100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000, 5000}));
}

// Review Focus 6: while the visor is down the process asks again at 100 ms
// doubling to 5 s, never faster and never slower, so a minute of outage costs
// about 16 calls; once a relaunched visor is up the process is registered
// with it within 5 s.
TEST(Reregistration, BackoffCapsAtFiveSeconds)
{
    Driver d;
    d.runFor(1s); // The first stats message, answered.
    ASSERT_EQ(d.visor.stats.size(), 1u);
    d.runFor(9s);
    d.visor.state = FakeVisor::Down;
    d.runFor(60s);
    auto down = std::vector<Clock::time_point>(d.visor.stats.begin() + 1, d.visor.stats.end());
    auto between = gaps(down);
    ASSERT_GE(between.size(), 8u);
    // Each gap is the attempt deadline (50 ms) plus the backoff delay.
    std::vector<long> expected{150, 250, 450, 850, 1650, 3250, 5050};
    for(std::size_t i = 0; i < between.size(); ++i)
        EXPECT_EQ(between[i], i < expected.size() ? expected[i] : 5050) << "gap " << i;
    EXPECT_LE(down.size(), 20u);
    EXPECT_TRUE(d.visor.registrations.empty()); // Nobody to register with.

    d.visor.state = FakeVisor::DoesNotKnow;
    auto relaunched = d.now;
    ASSERT_TRUE(d.runUntilKnown(10s));
    ASSERT_EQ(d.visor.registrations.size(), 1u);
    // The 5 s delay, the attempt deadline of the probe in flight, one step.
    EXPECT_LE(d.visor.registrations.back() - relaunched, 5060ms);
    // Stats resume every 10 s.
    auto statsBefore = d.visor.stats.size();
    d.runFor(35s);
    EXPECT_EQ(d.visor.stats.size() - statsBefore, 3u);
    EXPECT_EQ(d.visor.registrations.size(), 1u);
}

// A registration that succeeds resets the delay: a second outage starts again
// at 100 ms, not at 5 s.
TEST(Reregistration, SuccessResetsBackoff)
{
    Driver d;
    d.runFor(10s);
    d.visor.state = FakeVisor::Down;
    d.runFor(30s);
    d.visor.state = FakeVisor::DoesNotKnow;
    ASSERT_TRUE(d.runUntilKnown(10s));
    EXPECT_EQ(d.monitor.unanswered(), 0u);
    // Down again before the next stats message: no answered stats message
    // in between, so only the registration reset the delay.
    d.visor.state = FakeVisor::Down;
    auto first = d.visor.stats.size();
    d.runFor(15s);
    auto between =
            gaps(std::vector<Clock::time_point>(d.visor.stats.begin() + static_cast<long>(first), d.visor.stats.end()));
    ASSERT_GE(between.size(), 2u);
    EXPECT_EQ(between[0], 150); // 5050 had the backoff kept the first outage's delay.
    EXPECT_EQ(between[1], 250);
}

// A stats call that gets no answer from a visor that is still up is followed
// by another stats message, not a registration: that visor would take a
// second registration for a restarted process.
TEST(Reregistration, MissedStatsReplyOnALiveVisorSendsNoRegistration)
{
    Driver d;
    d.runFor(10s);
    d.visor.state = FakeVisor::Down; // The stats call at 10.01 s times out.
    d.runFor(20ms);
    d.visor.state = FakeVisor::Knows;
    d.runFor(30s);
    EXPECT_TRUE(d.visor.registrations.empty());
    EXPECT_EQ(d.monitor.unanswered(), 0u);
}

// The grace window of --restart-visor (SIGTERM, 3 s, SIGKILL, relaunch): no
// answer from the visor that is shutting down is final. Whether its stats
// answer was CL_ERR_UNKNOWN or CL_ERR_NOT_REGISTERED, and whether it refused a
// registration, the process registers with the relaunched visor.
TEST(Reregistration, AnswersInTheShutdownGraceAreNotFinal)
{
    for(int notRegistered = 0; notRegistered < 2; ++notRegistered)
    {
        Driver d;
        d.visor.shuttingDownStats = notRegistered ? CL_ERR_NOT_REGISTERED : CL_ERR_UNKNOWN;
        d.runFor(9990ms);
        d.visor.state = FakeVisor::ShuttingDown; // The stats at 10 s land in the grace.
        d.runFor(3s);
        EXPECT_EQ(d.visor.stats.size(), 2u);
        EXPECT_EQ(d.visor.registrations.size(), notRegistered ? 1u : 0u); // Refused, not retried.
        d.visor.state = FakeVisor::Down;
        d.runFor(1s);
        d.visor.state = FakeVisor::DoesNotKnow;
        auto relaunched = d.now;
        ASSERT_TRUE(d.runUntilKnown(15s)) << "shutting-down stats answer " << d.visor.shuttingDownStats;
        // At the next stats message, one interval after the grace answer.
        EXPECT_LE(d.visor.registrations.back() - relaunched, 10s);
    }
}

// The visor is killed while a stats call is in flight: the process asks with
// backoff until the relaunched visor answers, then registers with it.
TEST(Reregistration, VisorKilledDuringAStatsCallIsRegisteredWithAgain)
{
    Driver d;
    d.runFor(10s);
    d.visor.state = FakeVisor::Down;
    d.runFor(4s);
    d.visor.state = FakeVisor::DoesNotKnow;
    auto relaunched = d.now;
    ASSERT_TRUE(d.runUntilKnown(10s));
    EXPECT_LE(d.visor.registrations.back() - relaunched, 5060ms);
}

// The main loops' helper: a CL_ERR_NOT_REGISTERED stats answer is followed by
// a registration on the next pass, a refusal by nothing until the next stats.
TEST(Reregistration, PumpRegistersAgainOnNotRegistered)
{
    chrono_monitor::initialize("console", "", LogLevel::critical, "B07", 1048576, 1, LogLevel::critical);
    FakeClient client;
    client.statsReplies = {{CL_ERR_NOT_REGISTERED, true}};
    client.registerReplies = {{CL_ERR_UNKNOWN, true}};
    Monitor monitor(Clock::now());
    chronolog::pumpRegistration(monitor, client, 0, 0, "Test"); // Starts the stats.
    EXPECT_EQ(client.statsSent, 1u);
    chronolog::pumpRegistration(monitor, client, 0, 0, "Test"); // NOT_REGISTERED: registers.
    EXPECT_EQ(client.registrationsSent, 1u);
    chronolog::pumpRegistration(monitor, client, 0, 0, "Test"); // Refused.
    chronolog::pumpRegistration(monitor, client, 0, 0, "Test");
    EXPECT_EQ(client.registrationsSent, 1u);
    EXPECT_EQ(client.statsSent, 1u);
    EXPECT_FALSE(monitor.registering());
    EXPECT_GT(monitor.nextAt(), Clock::now() + 9s);
}
