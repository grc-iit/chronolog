#include <chrono_monitor.h>
#include <KeeperRegClient.h>
#include <private/RpcBulkOwner.h>
#include <private/ServiceLifecycle.h>
#include <chrono_monitor.h>
#include <gtest/gtest.h>
#include <future>
#include <optional>
#include <thread>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
using namespace std::chrono_literals;
namespace chl = chronolog;
namespace rpc = chronolog::rpc;
namespace
{
uint16_t portOf(std::string const& address) { return uint16_t(std::stoul(address.substr(address.rfind(':') + 1))); }
struct Peer
{
    struct Shared
    {
        std::atomic<bool> hold{true};
        std::atomic<unsigned> entries{0};
        std::atomic<unsigned> statsEntries{0};
        std::atomic<unsigned> unregisterEntries{0};
        std::atomic<bool> holdUnregister{false}, knowsUnregister{true};
        std::atomic<uint16_t> registerPort{0}, statsPort{0}, unregisterPort{0};
    };
    Shared* shared;
    pid_t pid;
    uint16_t port;
    explicit Peer(std::string const& protocol, bool knowsUnregister = true)
    {
        shared = new(mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0)) Shared;
        shared->knowsUnregister = knowsUnregister;
        int ready[2];
        if(pipe(ready) != 0)
            throw std::runtime_error("peer pipe");
        pid = fork();
        if(pid == 0)
        {
            prctl(PR_SET_PDEATHSIG, SIGTERM);
            if(getppid() == 1)
                _exit(2);
            close(ready[0]);
            thallium::engine server(protocol + "://127.0.0.1:0", THALLIUM_SERVER_MODE, true, 1);
            std::string address = server.self();
            auto servicePort = portOf(address);
            auto reg = server.define(
                    "register_keeper",
                    [this, &server](thallium::request const& request, chl::KeeperRegistrationMsg const&)
                    {
                        shared->registerPort = portOf(request.get_endpoint());
                        ++shared->entries;
                        while(shared->hold) margo_thread_sleep(server.get_margo_instance(), 1);
                        request.respond(int(chl::CL_SUCCESS));
                    },
                    uint16_t{25});
            auto stats = server.define(
                    "handle_stats_msg",
                    [this, &server](thallium::request const& request, chl::KeeperStatsMsg const&)
                    {
                        shared->statsPort = portOf(request.get_endpoint());
                        ++shared->statsEntries;
                        while(shared->hold) margo_thread_sleep(server.get_margo_instance(), 1);
                        request.respond(int(chl::CL_SUCCESS));
                    },
                    uint16_t{25});
            auto defineUnregister = [&]
            {
                server.define(
                        "unregister_keeper",
                        [this, &server](thallium::request const& request, chl::KeeperIdCard const&)
                        {
                            shared->unregisterPort = portOf(request.get_endpoint());
                            ++shared->unregisterEntries;
                            while(shared->holdUnregister) margo_thread_sleep(server.get_margo_instance(), 1);
                            request.respond(int(chl::CL_SUCCESS));
                        },
                        uint16_t{25});
            };
            if(knowsUnregister)
                defineUnregister();
            write(ready[1], &servicePort, sizeof(servicePort));
            close(ready[1]);
            while(!shared->knowsUnregister) std::this_thread::sleep_for(1ms);
            if(!knowsUnregister)
            {
                defineUnregister();
                shared->knowsUnregister = false; // Tells the test that it is there.
            }
            for(;;) std::this_thread::sleep_for(1s);
        }
        close(ready[1]);
        if(read(ready[0], &port, sizeof(port)) != sizeof(port))
            throw std::runtime_error("peer startup");
        close(ready[0]);
    }
    ~Peer()
    {
        shared->hold = false;
        // This exact unreaped fork child is a fixture, never a production daemon.
        kill(pid, SIGTERM);
        waitpid(pid, nullptr, 0);
        shared->~Shared();
        munmap(shared, sizeof(Shared));
    }
};
struct Construct: rpc::OwnedRpcWork<int>
{
    std::shared_ptr<rpc::RpcBulkOwner> owner;
    std::string protocol;
    Construct(std::shared_ptr<rpc::RpcBulkOwner> owner, std::string protocol)
        : owner(std::move(owner))
        , protocol(std::move(protocol))
    {}
    rpc::RpcResult<int> run(rpc::OperationContext&) override
    {
        return {chl::CL_SUCCESS, false, owner->initialize({protocol, MARGO_CLIENT_MODE, 1})};
    }
};
class RegistryLifecycle: public ::testing::TestWithParam<char const*>
{
};
TEST(RegistryReplyLimit, UsesLibfabricIntegerSyntaxAndWarnsAtRoundedFractions)
{
    EXPECT_EQ(rpc::ofiTcpSavedReplyLimit(nullptr), 64u);
    EXPECT_EQ(rpc::ofiTcpSavedReplyLimit("0x400"), 1024u);
    EXPECT_EQ(rpc::ofiTcpSavedReplyLimit("010"), 8u);
    EXPECT_EQ(rpc::ofiTcpSavedReplyLimit("  +7"), 7u);
    EXPECT_EQ(rpc::ofiTcpSavedReplyLimit("0"), 1u);
    EXPECT_FALSE(rpc::ofiSavedReplyWarningDue(1, 5));
    for(auto count: {2u, 3u, 4u, 5u}) EXPECT_TRUE(rpc::ofiSavedReplyWarningDue(count, 5));
    EXPECT_FALSE(rpc::ofiSavedReplyWarningDue(6, 5));
}
TEST_P(RegistryLifecycle, UsesAndRetiresTheSeparateSendingEngine)
{
    chl::chrono_monitor::initialize("console", "", chl::LogLevel::critical, "registry_lifecycle");
    Peer peer(GetParam());
    peer.shared->hold = false;
    auto runtime = std::make_shared<rpc::RpcRuntime>();
    auto process = std::make_shared<rpc::NativeProcessGeneration>(2);
    auto owner = rpc::RpcBulkOwner::Prepare(runtime, {}, false, std::make_unique<rpc::NativeMidRuntime>(process));
    auto sending = std::make_shared<rpc::NativeMidRuntime>(process);
    auto deadline = rpc::RpcDeadline::after(5s);
    auto made = runtime->invoke<int>(deadline, std::make_shared<Construct>(owner, GetParam()));
    ASSERT_EQ(made.reply, chl::CL_SUCCESS);
    std::shared_ptr<rpc::LifecycleStep> step;
    auto bind = std::string(GetParam()) + "://127.0.0.1";
    ASSERT_EQ(rpc::initializeRegistrySender(owner, *runtime, sending, bind, deadline, step, nullptr), chl::CL_SUCCESS);
    auto port = portOf(sending->engine()->self());
    ASSERT_NE(port, portOf(owner->engine->self()));
    auto address = bind + ":" + std::to_string(peer.port);
    auto session = rpc::RegistrySession::Create(owner, "keeper", address, 25, deadline, sending->engine());
    ASSERT_TRUE(session);
    chl::KeeperIdCard id(1, chl::ServiceId(GetParam(), "127.0.0.1", 6666, 66));
    auto message = chl::KeeperRegistrationMsg(id, chl::ServiceId(GetParam(), "127.0.0.1", 7777, 77));
    EXPECT_EQ(session->send(rpc::RegistrySession::Register, message, deadline), chl::CL_SUCCESS);
    EXPECT_EQ(session->send(rpc::RegistrySession::Stats, chl::KeeperStatsMsg(id), deadline), chl::CL_SUCCESS);
    EXPECT_EQ(session->send(rpc::RegistrySession::Unregister, id, deadline), chl::CL_SUCCESS);
    EXPECT_EQ(peer.shared->registerPort.load(), port);
    EXPECT_EQ(peer.shared->statsPort.load(), port);
    EXPECT_EQ(peer.shared->unregisterPort.load(), port);
    session.reset();
    owner->retirementReady = true;
    owner.reset();
    EXPECT_EQ(runtime->drain(rpc::RpcDeadline::after(5s)), chl::CL_SUCCESS);
    auto proof = process->snapshot();
    EXPECT_EQ(proof.initializedMids, 2);
    EXPECT_EQ(proof.finalizedMids, 2);
    EXPECT_EQ(proof.poolsCreated, proof.poolsRetired);
    EXPECT_EQ(proof.rpcStreamsCreated, proof.rpcStreamsRetired);
    EXPECT_TRUE(proof.abtUninitialized);
    EXPECT_TRUE(process->cleanupComplete());
}
TEST_P(RegistryLifecycle, RegisterExpiresWithoutReplacingTheOriginalLiveNativeCall)
{
    chl::chrono_monitor::initialize("console", "", chl::LogLevel::critical, "registry_lifecycle");
    Peer peer(GetParam()); // Fork before this process initializes its actual ABI owner.
    chl::RpcTimeoutPolicy policy;
    policy.attempt_ms = 50;
    auto runtime = std::make_shared<rpc::RpcRuntime>();
    auto process = std::make_shared<rpc::NativeProcessGeneration>();
    auto owner = rpc::RpcBulkOwner::Prepare(runtime, policy, false, std::make_unique<rpc::NativeMidRuntime>(process));
    auto made = runtime->invoke<int>(rpc::RpcDeadline::after(5s), std::make_shared<Construct>(owner, GetParam()));
    ASSERT_TRUE(made.reply);
    ASSERT_EQ(chl::CL_SUCCESS, *made.reply);
    std::string address = std::string(GetParam()) + "://127.0.0.1:" + std::to_string(peer.port);
    auto client = std::unique_ptr<chl::KeeperRegistryClient>(
            chl::KeeperRegistryClient::CreateKeeperRegistryClient(*owner->engine, address, 25));
    ASSERT_TRUE(client);
    chl::KeeperIdCard id(1, chl::ServiceId(GetParam(), "127.0.0.1", 6666, 66));
    auto message = chl::KeeperRegistrationMsg(id, chl::ServiceId(GetParam(), "127.0.0.1", 7777, 77));
    auto call = std::async(std::launch::async, [&] { return client->send_register_msg(message); });
    auto ready = call.wait_for(150ms);
    EXPECT_EQ(std::future_status::ready, ready);
    peer.shared->hold = false; // Release even if the old unbounded path failed.
    EXPECT_EQ(chl::CL_ERR_DEADLINE_EXCEEDED, call.get());
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(chl::CL_SUCCESS, client->send_register_msg(message));
    EXPECT_EQ(1u, peer.shared->entries.load());
    client.reset();
    owner->retirementReady = true;
    owner.reset();
    EXPECT_EQ(chl::CL_SUCCESS, runtime->drain(rpc::RpcDeadline::after(5s)));
    EXPECT_TRUE(process->cleanupComplete());
    EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
}
// A visor that never answers, as one killed in its SIGTERM grace may leave
// the forward: a stats message and a registration started without waiting
// settle as not answered within about attempt_ms, give their slot back, and
// the next stats message is sent as a new forward. The main loops then go on
// asking with backoff instead of waiting on the first call forever.
TEST_P(RegistryLifecycle, UnansweredStatsAndRegistrationAgainSettleAfterTheirAttempt)
{
    chl::chrono_monitor::initialize("console", "", chl::LogLevel::critical, "registry_lifecycle");
    Peer peer(GetParam());
    chl::RpcTimeoutPolicy policy;
    policy.attempt_ms = 50;
    auto runtime = std::make_shared<rpc::RpcRuntime>();
    auto process = std::make_shared<rpc::NativeProcessGeneration>();
    auto owner = rpc::RpcBulkOwner::Prepare(runtime, policy, false, std::make_unique<rpc::NativeMidRuntime>(process));
    auto made = runtime->invoke<int>(rpc::RpcDeadline::after(5s), std::make_shared<Construct>(owner, GetParam()));
    ASSERT_TRUE(made.reply);
    ASSERT_EQ(chl::CL_SUCCESS, *made.reply);
    std::string address = std::string(GetParam()) + "://127.0.0.1:" + std::to_string(peer.port);
    auto client = std::unique_ptr<chl::KeeperRegistryClient>(
            chl::KeeperRegistryClient::CreateKeeperRegistryClient(*owner->engine, address, 25));
    ASSERT_TRUE(client);
    // Releases the held handlers on every exit, so a failed assertion fails
    // the test instead of leaving the client's calls waiting on the peer.
    struct Release
    {
        Peer& peer;
        ~Release() { peer.shared->hold = false; }
    } release{peer};
    chl::KeeperIdCard id(1, chl::ServiceId(GetParam(), "127.0.0.1", 6666, 66));
    auto settle = [](auto take) -> std::optional<rpc::RegistrySession::Reply>
    {
        for(auto end = std::chrono::steady_clock::now() + 1s; std::chrono::steady_clock::now() < end;
            std::this_thread::sleep_for(1ms))
            if(auto reply = take())
                return reply;
        return std::nullopt;
    };
    ASSERT_EQ(chl::CL_SUCCESS, client->start_stats_msg(chl::KeeperStatsMsg(id)));
    auto first = settle([&] { return client->take_stats_reply(); });
    ASSERT_TRUE(first) << "an unanswered stats call never settled";
    EXPECT_FALSE(first->answered);
    ASSERT_EQ(chl::CL_SUCCESS, client->start_stats_msg(chl::KeeperStatsMsg(id)));
    auto second = settle([&] { return client->take_stats_reply(); });
    ASSERT_TRUE(second);
    EXPECT_FALSE(second->answered);
    for(auto end = std::chrono::steady_clock::now() + 1s;
        peer.shared->statsEntries.load() < 2 && std::chrono::steady_clock::now() < end;)
        std::this_thread::sleep_for(1ms);
    EXPECT_EQ(2u, peer.shared->statsEntries.load()); // Two forwards, not one call kept.

    auto message = chl::KeeperRegistrationMsg(id, chl::ServiceId(GetParam(), "127.0.0.1", 7777, 77));
    ASSERT_EQ(chl::CL_SUCCESS, client->start_register_again_msg(message));
    auto registration = settle([&] { return client->take_register_reply(); });
    ASSERT_TRUE(registration) << "an unanswered registration never settled";
    EXPECT_FALSE(registration->answered);
    peer.shared->hold = false;
    client.reset();
    owner->retirementReady = true;
    owner.reset();
    EXPECT_EQ(chl::CL_SUCCESS, runtime->drain(rpc::RpcDeadline::after(5s)));
}
// Each round of a stop asks for the unregister. One that ended without an
// answer is sent again; one still in flight, or answered, is not.
TEST_P(RegistryLifecycle, UnregisterIsSentAgainOnlyOnceTheLastOneEndedWithoutAnAnswer)
{
    chl::chrono_monitor::initialize("console", "", chl::LogLevel::critical, "registry_lifecycle");
    // A peer that does not know the procedure yet ends the forward with an error.
    Peer peer(GetParam(), false);
    peer.shared->holdUnregister = true;
    chl::RpcTimeoutPolicy policy;
    policy.attempt_ms = 200;
    auto runtime = std::make_shared<rpc::RpcRuntime>();
    auto process = std::make_shared<rpc::NativeProcessGeneration>();
    auto owner = rpc::RpcBulkOwner::Prepare(runtime, policy, false, std::make_unique<rpc::NativeMidRuntime>(process));
    auto made = runtime->invoke<int>(rpc::RpcDeadline::after(5s), std::make_shared<Construct>(owner, GetParam()));
    ASSERT_TRUE(made.reply);
    ASSERT_EQ(chl::CL_SUCCESS, *made.reply);
    std::string address = std::string(GetParam()) + "://127.0.0.1:" + std::to_string(peer.port);
    auto client = std::unique_ptr<chl::KeeperRegistryClient>(
            chl::KeeperRegistryClient::CreateKeeperRegistryClient(*owner->engine, address, 25));
    ASSERT_TRUE(client);
    // Releases the held handler on every exit.
    struct Release
    {
        Peer& peer;
        ~Release() { peer.shared->holdUnregister = false; }
    } release{peer};
    chl::KeeperIdCard id(1, chl::ServiceId(GetParam(), "127.0.0.1", 6666, 66));
    auto within = [](auto done)
    {
        // Ask nothing more after the first success: asking here sends a message.
        for(auto end = std::chrono::steady_clock::now() + 5s; std::chrono::steady_clock::now() < end;)
        {
            if(done())
                return true;
            std::this_thread::sleep_for(1ms);
        }
        return false;
    };
    ASSERT_TRUE(within([&] { return client->send_unregister_msg(id) == chl::CL_ERR_OUTCOME_UNCONFIRMED; }));
    peer.shared->knowsUnregister = true;
    ASSERT_TRUE(within([&] { return !peer.shared->knowsUnregister; }));
    for(int round = 0; round != 3; ++round) EXPECT_EQ(chl::CL_ERR_DEADLINE_EXCEEDED, client->send_unregister_msg(id));
    EXPECT_EQ(1u, peer.shared->unregisterEntries.load());
    peer.shared->holdUnregister = false;
    EXPECT_TRUE(within([&] { return client->send_unregister_msg(id) == chl::CL_SUCCESS; }));
    EXPECT_EQ(chl::CL_SUCCESS, client->send_unregister_msg(id));
    EXPECT_EQ(1u, peer.shared->unregisterEntries.load());
    client.reset();
    owner->retirementReady = true;
    owner.reset();
    EXPECT_EQ(chl::CL_SUCCESS, runtime->drain(rpc::RpcDeadline::after(5s)));
    EXPECT_TRUE(process->cleanupComplete());
}
INSTANTIATE_TEST_SUITE_P(Transports, RegistryLifecycle, ::testing::Values("ofi+sockets", "ofi+tcp"));
} // namespace
