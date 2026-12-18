// Unit tests for reader-mode query service port selection and bind failure (#719, M01):
//   - Config parsing accepts port 0 and the shipped client template sets query port 0.
//   - Two separate reader processes with query port 0 bind distinct non-zero ports,
//     report them in ClientIdentity, ClientRpcContext and ServiceId, and both complete
//     ReplayStory and TailStory against a fake Visor/Player (test::NativePeer).
//   - A reader process configured with a fixed free port binds and reports that port.
//   - A reader process configured with a fixed port already held by another process
//     returns CL_ERR_QUERY_SERVICE_UNAVAILABLE (-32) from Connect, ReplayStory (all
//     three overloads) and TailStory, logs the listen address and that
//     margo_init_ext returned null, and retires its native context cleanly
//     without crashing. The test does not require errno text.
//   - Writer-mode clients are unaffected.
//
// Separate child processes (posix_spawn of this executable) are used for the
// port cases. The child is selected by CHRONOLOG_READER_PORT_WORKER=1, which
// only that spawn sets. One in-process client covers a registration failure
// after margo_init. Never two live Clients in one process.
// For OFI TCP select its local interface explicitly: FI_TCP_IFACE=lo.
#include "ChronologClientImpl.h"
#include "ClientNativePeer.h"
#include "ClientQueryService.h"
#include <ClientConfiguration.h>
#include <chrono_monitor.h>
#include <chronolog_client.h>
#include <client_errcode.h>
#include <gtest/gtest.h>

#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <stdexcept>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

extern char** environ;

using namespace chronolog;

namespace chronolog
{
struct ClientRpcContextTestAccess
{
    static void failReaderRegistration(ClientRpcContext& owner)
    {
        owner.readerRegistrationObserver_ = [](ClientQueryService&, bool defined)
        {
            if(!defined)
                throw std::runtime_error("forced reader provider registration failure");
        };
    }
    static rpc::NativeRetirementSnapshot retirement(ClientRpcContext const& owner) { return owner.native_.snapshot(); }
};
} // namespace chronolog

namespace
{

uint16_t pickFreeLoopbackPort()
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if(fd < 0)
        return 0;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    uint16_t port = 0;
    if(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0)
    {
        socklen_t len = sizeof(addr);
        if(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0)
            port = ntohs(addr.sin_port);
    }
    ::close(fd);
    return port;
}

// True only when a fresh bind of 127.0.0.1:port fails with EADDRINUSE, so some
// other socket holds the port right now. A successful bind means the port is
// free; that socket is closed before returning false. socket() failure also
// returns false: the port was not confirmed held.
bool loopbackTcpPortHeld(uint16_t port)
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if(fd < 0)
        return false;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    int const bound = ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    int const bindErrno = errno;
    ::close(fd);
    return bound != 0 && bindErrno == EADDRINUSE;
}

std::string makeTempPath(char const* prefix)
{
    std::string pattern = std::string("/tmp/") + prefix + "-XXXXXX";
    std::vector<char> buf(pattern.begin(), pattern.end());
    buf.push_back('\0');
    int fd = ::mkstemp(buf.data());
    if(fd < 0)
        throw std::runtime_error("mkstemp failed");
    ::close(fd);
    return std::string(buf.data());
}

std::string readFile(std::string const& path)
{
    std::ifstream in(path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

std::map<std::string, std::string> parseKeyValues(std::string const& line)
{
    std::map<std::string, std::string> result;
    std::istringstream iss(line);
    std::string token;
    while(iss >> token)
    {
        auto eq = token.find('=');
        if(eq != std::string::npos)
            result.emplace(token.substr(0, eq), token.substr(eq + 1));
    }
    return result;
}

class WorkerProcess
{
public:
    WorkerProcess(std::string const& mode,
                  std::string const& protocol,
                  uint16_t visorPort,
                  uint16_t visorProvider,
                  uint16_t queryPort,
                  std::string const& logPath)
    {
        int toChild[2]{-1, -1};
        int fromChild[2]{-1, -1};
        if(::pipe2(toChild, O_CLOEXEC) != 0)
            throw std::runtime_error("pipe2(toChild) failed");
        if(::pipe2(fromChild, O_CLOEXEC) != 0)
        {
            ::close(toChild[0]);
            ::close(toChild[1]);
            throw std::runtime_error("pipe2(fromChild) failed");
        }

        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_adddup2(&actions, toChild[0], STDIN_FILENO);
        posix_spawn_file_actions_adddup2(&actions, fromChild[1], STDOUT_FILENO);

        std::string exe = "/proc/self/exe";
        std::string m = mode;
        std::string proto = protocol;
        std::string vPort = std::to_string(visorPort);
        std::string vProv = std::to_string(visorProvider);
        std::string qPort = std::to_string(queryPort);
        std::string log = logPath;
        char* argv[] =
                {exe.data(), m.data(), proto.data(), vPort.data(), vProv.data(), qPort.data(), log.data(), nullptr};

        // The variable is set only in the child's environment. gtest discovery
        // and this parent process do not see it, so main stays a GTest binary.
        std::string workerEnv = "CHRONOLOG_READER_PORT_WORKER=1";
        std::vector<char*> childEnv;
        childEnv.push_back(workerEnv.data());
        for(char** entry = environ; entry != nullptr && *entry != nullptr; ++entry)
        {
            if(std::strncmp(*entry, "CHRONOLOG_READER_PORT_WORKER=", 29) == 0)
                continue;
            childEnv.push_back(*entry);
        }
        childEnv.push_back(nullptr);

        int rc = ::posix_spawn(&pid_, exe.c_str(), &actions, nullptr, argv, childEnv.data());
        posix_spawn_file_actions_destroy(&actions);
        ::close(toChild[0]);
        ::close(fromChild[1]);
        if(rc != 0)
        {
            ::close(toChild[1]);
            ::close(fromChild[0]);
            throw std::runtime_error("posix_spawn failed");
        }
        stdinFd_ = toChild[1];
        stdoutFd_ = fromChild[0];
    }

    WorkerProcess(WorkerProcess const&) = delete;
    WorkerProcess& operator=(WorkerProcess const&) = delete;

    ~WorkerProcess()
    {
        if(stdinFd_ >= 0)
            ::close(stdinFd_);
        if(stdoutFd_ >= 0)
            ::close(stdoutFd_);
        if(pid_ > 0 && !waited_)
        {
            ::kill(pid_, SIGTERM);
            ::waitpid(pid_, nullptr, 0);
        }
    }

    bool sendLine(std::string const& line)
    {
        if(stdinFd_ < 0)
            return false;
        std::string payload = line + "\n";
        ssize_t n = ::write(stdinFd_, payload.data(), payload.size());
        return n == static_cast<ssize_t>(payload.size());
    }

    void closeStdin()
    {
        if(stdinFd_ >= 0)
        {
            ::close(stdinFd_);
            stdinFd_ = -1;
        }
    }

    bool readLine(std::string& out, int timeoutMs = 15000)
    {
        out.clear();
        auto const deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        while(true)
        {
            auto nl = buffer_.find('\n');
            if(nl != std::string::npos)
            {
                out = buffer_.substr(0, nl);
                buffer_.erase(0, nl + 1);
                return true;
            }
            auto remaining =
                    std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            if(remaining.count() <= 0)
                return false;
            pollfd pfd{stdoutFd_, POLLIN, 0};
            int pr = ::poll(&pfd, 1, static_cast<int>(remaining.count()));
            if(pr <= 0)
                return false;
            char chunk[512];
            ssize_t n = ::read(stdoutFd_, chunk, sizeof(chunk));
            if(n <= 0)
                return false;
            buffer_.append(chunk, static_cast<std::size_t>(n));
        }
    }

    int waitExit(int timeoutMs = 15000)
    {
        if(waited_)
            return exitStatus_;
        auto const deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        while(std::chrono::steady_clock::now() < deadline)
        {
            int status = 0;
            pid_t r = ::waitpid(pid_, &status, WNOHANG);
            if(r == pid_)
            {
                waited_ = true;
                exitStatus_ = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
                return exitStatus_;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        ::kill(pid_, SIGKILL);
        ::waitpid(pid_, nullptr, 0);
        waited_ = true;
        exitStatus_ = -2;
        return exitStatus_;
    }

private:
    pid_t pid_ = -1;
    int stdinFd_ = -1;
    int stdoutFd_ = -1;
    bool waited_ = false;
    int exitStatus_ = -1;
    std::string buffer_;
};

int runWorker(int argc, char** argv)
{
    ::prctl(PR_SET_PDEATHSIG, SIGTERM);
    if(::getppid() == 1)
        return 2;
    if(argc != 7)
        return 2;

    std::string const mode = argv[1];
    std::string const protocol = argv[2];
    uint16_t const visorPort = static_cast<uint16_t>(std::stoul(argv[3]));
    uint16_t const visorProvider = static_cast<uint16_t>(std::stoul(argv[4]));
    uint16_t const queryPort = static_cast<uint16_t>(std::stoul(argv[5]));
    std::string const logPath = argv[6];

    chrono_monitor::initialize("file", logPath, LogLevel::info, "reader_port_worker", 1024000, 1, LogLevel::warn);

    ClientPortalServiceConf portal;
    portal.PROTO_CONF = protocol;
    portal.IP = "127.0.0.1";
    portal.PORT = visorPort;
    portal.PROVIDER_ID = visorProvider;
    portal.RPC_POLICY.replay_ms = 5000;
    portal.RPC_POLICY.attempt_ms = 2000;

    if(mode == "writer")
    {
        auto facade = ChronologClientImpl::GetClientImplInstance(portal, WRITER_MODE, ClientQueryServiceConf{});
        auto context = facade->context();
        auto client = std::make_unique<Client>(portal);
        facade.reset();

        int connectRc = client->Connect();
        auto id = ClientIdentity::unpack(client->client_id());
        std::vector<Event> replayEvents;
        int replayRc = client->ReplayStory("chron", "a", 100, 1000, replayEvents);
        TailInfo tailInfo;
        std::vector<Event> tailEvents;
        int tailRc = client->TailStory("chron", "a", TailPosition::FromTime(100), 16, tailEvents, tailInfo);
        int disconnectRc = client->Disconnect();
        client.reset();
        bool cleaned = test::until([&] { return context->cleanupComplete.load(); });

        std::cout << "connect=" << connectRc << " id_port=" << id.port << " replay=" << replayRc << " tail=" << tailRc
                  << " tail_info_status=" << tailInfo.status << " disconnect=" << disconnectRc
                  << " cleanup=" << (cleaned ? 1 : 0) << std::endl;
        return 0;
    }

    ClientQueryServiceConf query{protocol, "127.0.0.1", queryPort, 75};
    auto facade = ChronologClientImpl::GetClientImplInstance(portal, READER_MODE, query);
    auto context = facade->context();
    auto client = std::make_unique<Client>(portal, query);
    facade.reset();

    if(mode == "reader-fail")
    {
        int connectRc = client->Connect();
        int connectRetryRc = client->Connect();

        std::vector<Event> vecEvents;
        int replayVecRc = client->ReplayStory("chron", "a", 100, 1000, vecEvents);

        std::vector<Event> infoEvents;
        ReplayInfo replayInfo;
        replayInfo.status = CL_SUCCESS;
        replayInfo.complete_through = 12345;
        replayInfo.holding_back.push_back(HoldingBack{"stale", HoldingBackReason::CLAIM});
        int replayInfoRc = client->ReplayStory("chron", "a", 100, 1000, infoEvents, replayInfo);

        int callbackCount = 0;
        int replayCbRc = client->ReplayStory("chron", "a", 100, 1000, [&](Event const&) { ++callbackCount; });

        auto const after = TailPosition::FromTime(100);
        std::vector<Event> tailEvents;
        TailInfo tailInfo;
        tailInfo.status = CL_SUCCESS;
        tailInfo.frontier = 9999;
        tailInfo.holding_back.push_back(HoldingBack{"stale", HoldingBackReason::CLAIM});
        int tailRc = client->TailStory("chron", "a", after, 16, tailEvents, tailInfo);

        client.reset();
        bool cleaned = test::until([&] { return context->cleanupComplete.load(); });

        std::cout << "connect=" << connectRc << " retry=" << connectRetryRc << " replay_vec=" << replayVecRc
                  << " replay_info=" << replayInfoRc << " replay_info_status=" << replayInfo.status
                  << " replay_info_ct=" << replayInfo.complete_through
                  << " replay_info_hb=" << replayInfo.holding_back.size() << " replay_cb=" << replayCbRc
                  << " cb_count=" << callbackCount << " tail=" << tailRc << " tail_status=" << tailInfo.status
                  << " tail_next_time=" << tailInfo.next.time << " tail_frontier=" << tailInfo.frontier
                  << " tail_hb=" << tailInfo.holding_back.size() << " cleanup=" << (cleaned ? 1 : 0) << std::endl;
        return 0;
    }

    if(mode == "reader-hold")
    {
        int connectRc = client->Connect();
        uint16_t idPort = 0;
        uint16_t ctxPort = 0;
        uint16_t svcPort = 0;
        std::string listenAddr = "none";
        int acquireRc = -999;
        int replayRc = -999;
        std::size_t replayCount = 0;
        int tailRc = -999;
        std::size_t tailCount = 0;
        if(connectRc == CL_SUCCESS)
        {
            idPort = ClientIdentity::unpack(client->client_id()).port;
            ctxPort = context->boundQueryPort;
            svcPort = context->reader ? context->reader->get_service_id().getPort() : 0;
            listenAddr = context->queryListenAddress;
            auto acquired = client->AcquireStory("chron", "a");
            acquireRc = acquired.first;
            if(acquireRc == CL_SUCCESS)
            {
                std::vector<Event> replayEvents;
                ReplayInfo rinfo;
                replayRc = client->ReplayStory("chron", "a", 100, 1000, replayEvents, rinfo);
                replayCount = replayEvents.size();

                std::vector<Event> tailEvents;
                TailInfo tinfo;
                tailRc = client->TailStory("chron", "a", TailPosition::FromTime(100), 16, tailEvents, tinfo);
                tailCount = tailEvents.size();
            }
        }
        std::cout << "connect=" << connectRc << " acquire=" << acquireRc << " replay=" << replayRc
                  << " replay_events=" << replayCount << " tail=" << tailRc << " tail_events=" << tailCount
                  << " id_port=" << idPort << " ctx_port=" << ctxPort << " svc_port=" << svcPort
                  << " listen=" << listenAddr << std::endl;

        std::string cmd;
        while(std::getline(std::cin, cmd))
        {
            if(cmd == "replay")
            {
                std::vector<Event> events;
                int rc2 = client->ReplayStory("chron", "a", 100, 1000, events);
                std::cout << "replay2=" << rc2 << " events2=" << events.size() << std::endl;
            }
            else if(cmd == "quit")
            {
                break;
            }
        }

        int disconnectRc = connectRc == CL_SUCCESS ? client->Disconnect() : CL_SUCCESS;
        client.reset();
        bool cleaned = test::until([&] { return context->cleanupComplete.load(); });
        std::cout << "disconnect=" << disconnectRc << " cleanup=" << (cleaned ? 1 : 0) << std::endl;
        return 0;
    }

    return 2;
}

class ReaderPortTest: public ::testing::TestWithParam<char const*>
{
protected:
    void SetUp() override
    {
        peer = std::make_unique<test::NativePeer>(GetParam(), true);
        peer->state().keeperCount = 1;
        peer->state().replayEnabled = true;
        peer->state().replayComplete = true;
        peer->state().replayCompleteThrough = 800;
        peer->state().replayEventCount = 2;
        peer->state().tailStatus = CL_SUCCESS;
        peer->state().tailEventCount = 2;
        peer->state().tailFrontier = 9000;
        peer->state().tailNextTime = 152;
        peer->state().tailNextHasId = false;
    }

    void TearDown() override { peer.reset(); }

    std::unique_ptr<test::NativePeer> peer;
};

TEST(ReaderPortConfigTest, ConfigParsingAcceptsPortZeroAndShippedTemplateUsesPortZero)
{
    ClientQueryServiceConf defaultConf;
    EXPECT_EQ(defaultConf.PORT, 0u);

    std::string const zeroPath = makeTempPath("chronolog-reader-port-zero");
    {
        std::ofstream out(zeroPath);
        out << R"({
  "chrono_client": {
    "VisorClientPortalService": {
      "rpc": {
        "protocol_conf": "ofi+tcp",
        "service_ip": "127.0.0.1",
        "service_base_port": 5555,
        "service_provider_id": 55
      }
    },
    "ClientQueryService": {
      "rpc": {
        "protocol_conf": "ofi+tcp",
        "service_ip": "127.0.0.1",
        "service_base_port": 0,
        "service_provider_id": 57
      }
    }
  }
})";
    }
    ClientConfiguration zeroConfig;
    zeroConfig.QUERY_CONF.PORT = 5557;
    EXPECT_TRUE(zeroConfig.load_from_file(zeroPath));
    EXPECT_EQ(zeroConfig.QUERY_CONF.PORT, 0u);
    ::unlink(zeroPath.c_str());

    std::string const fixedPath = makeTempPath("chronolog-reader-port-fixed");
    {
        std::ofstream out(fixedPath);
        out << R"({
  "chrono_client": {
    "ClientQueryService": {
      "rpc": {
        "protocol_conf": "ofi+tcp",
        "service_ip": "127.0.0.1",
        "service_base_port": 15557,
        "service_provider_id": 57
      }
    }
  }
})";
    }
    ClientConfiguration fixedConfig;
    EXPECT_TRUE(fixedConfig.load_from_file(fixedPath));
    EXPECT_EQ(fixedConfig.QUERY_CONF.PORT, 15557u);
    ::unlink(fixedPath.c_str());

    ClientConfiguration templateConfig;
    templateConfig.QUERY_CONF.PORT = 5557;
    ASSERT_TRUE(templateConfig.load_from_file(CHRONOLOG_DEFAULT_CLIENT_CONF_TEMPLATE));
    EXPECT_EQ(templateConfig.QUERY_CONF.PORT, 0u);
}

TEST_P(ReaderPortTest, TwoProcessesWithPortZeroBindDistinctPortsAndBothReplayAndTail)
{
    std::string const log1 = makeTempPath("chronolog-reader-port-p1");
    std::string const log2 = makeTempPath("chronolog-reader-port-p2");

    WorkerProcess w1("reader-hold", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, 0, log1);
    std::string line1;
    ASSERT_TRUE(w1.readLine(line1));
    auto kv1 = parseKeyValues(line1);
    ASSERT_EQ(std::stoi(kv1["connect"]), CL_SUCCESS) << line1;
    ASSERT_EQ(std::stoi(kv1["acquire"]), CL_SUCCESS) << line1;
    EXPECT_EQ(std::stoi(kv1["replay"]), CL_SUCCESS) << line1;
    EXPECT_EQ(std::stoul(kv1["replay_events"]), 2u) << line1;
    EXPECT_EQ(std::stoi(kv1["tail"]), CL_SUCCESS) << line1;
    EXPECT_EQ(std::stoul(kv1["tail_events"]), 2u) << line1;

    // Start the second reader process with port 0 while the first still holds its bound port.
    WorkerProcess w2("reader-hold", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, 0, log2);
    std::string line2;
    ASSERT_TRUE(w2.readLine(line2));
    auto kv2 = parseKeyValues(line2);
    ASSERT_EQ(std::stoi(kv2["connect"]), CL_SUCCESS) << line2;
    ASSERT_EQ(std::stoi(kv2["acquire"]), CL_SUCCESS) << line2;
    EXPECT_EQ(std::stoi(kv2["replay"]), CL_SUCCESS) << line2;
    EXPECT_EQ(std::stoul(kv2["replay_events"]), 2u) << line2;
    EXPECT_EQ(std::stoi(kv2["tail"]), CL_SUCCESS) << line2;
    EXPECT_EQ(std::stoul(kv2["tail_events"]), 2u) << line2;

    uint16_t const idPort1 = static_cast<uint16_t>(std::stoul(kv1["id_port"]));
    uint16_t const ctxPort1 = static_cast<uint16_t>(std::stoul(kv1["ctx_port"]));
    uint16_t const svcPort1 = static_cast<uint16_t>(std::stoul(kv1["svc_port"]));
    uint16_t const idPort2 = static_cast<uint16_t>(std::stoul(kv2["id_port"]));
    uint16_t const ctxPort2 = static_cast<uint16_t>(std::stoul(kv2["ctx_port"]));
    uint16_t const svcPort2 = static_cast<uint16_t>(std::stoul(kv2["svc_port"]));

    EXPECT_NE(idPort1, 0u);
    EXPECT_EQ(idPort1, ctxPort1);
    EXPECT_EQ(idPort1, svcPort1);
    EXPECT_EQ(kv1["listen"], std::string(GetParam()) + "://127.0.0.1:" + std::to_string(idPort1));

    EXPECT_NE(idPort2, 0u);
    EXPECT_EQ(idPort2, ctxPort2);
    EXPECT_EQ(idPort2, svcPort2);
    EXPECT_EQ(kv2["listen"], std::string(GetParam()) + "://127.0.0.1:" + std::to_string(idPort2));

    EXPECT_NE(idPort1, idPort2);

    EXPECT_EQ(peer->state().connects.load(), 2u);
    EXPECT_EQ(peer->state().replayCalls.load(), 2u);
    EXPECT_EQ(peer->state().tailCalls.load(), 2u);

    ASSERT_TRUE(w2.sendLine("quit"));
    std::string done2;
    ASSERT_TRUE(w2.readLine(done2));
    auto kvDone2 = parseKeyValues(done2);
    EXPECT_EQ(std::stoi(kvDone2["disconnect"]), CL_SUCCESS);
    EXPECT_EQ(std::stoi(kvDone2["cleanup"]), 1);
    EXPECT_EQ(w2.waitExit(), 0);

    ASSERT_TRUE(w1.sendLine("quit"));
    std::string done1;
    ASSERT_TRUE(w1.readLine(done1));
    auto kvDone1 = parseKeyValues(done1);
    EXPECT_EQ(std::stoi(kvDone1["disconnect"]), CL_SUCCESS);
    EXPECT_EQ(std::stoi(kvDone1["cleanup"]), 1);
    EXPECT_EQ(w1.waitExit(), 0);

    ::unlink(log1.c_str());
    ::unlink(log2.c_str());
}

TEST_P(ReaderPortTest, FixedFreePortWorksAndReportsConfiguredPort)
{
    std::string const log = makeTempPath("chronolog-reader-port-fixed-ok");
    // pickFreeLoopbackPort closes its socket before the reader binds, so another
    // process can take that fixed port in the gap. On -32, quit the reader and
    // wait until it has exited before probing. Its sockets are closed by then,
    // so EADDRINUSE means another process holds the port. Retry that case only,
    // on a new port, at most 8 times. Any other -32 fails this test at once.
    constexpr int kMaxAttempts = 8;
    bool bound = false;
    for(int attempt = 0; attempt < kMaxAttempts; ++attempt)
    {
        uint16_t const fixedPort = pickFreeLoopbackPort();
        ASSERT_NE(fixedPort, 0u);

        WorkerProcess w("reader-hold", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, fixedPort, log);
        std::string line;
        ASSERT_TRUE(w.readLine(line));
        auto kv = parseKeyValues(line);
        int const connectRc = std::stoi(kv["connect"]);
        if(connectRc == CL_ERR_QUERY_SERVICE_UNAVAILABLE)
        {
            ASSERT_TRUE(w.sendLine("quit"));
            std::string done;
            ASSERT_TRUE(w.readLine(done));
            ASSERT_EQ(w.waitExit(), 0) << done;
            if(loopbackTcpPortHeld(fixedPort))
                continue;
            FAIL() << "reader returned CL_ERR_QUERY_SERVICE_UNAVAILABLE for port " << fixedPort
                   << " and the port was free after the reader exited. line=" << line << " done=" << done << " log:\n"
                   << readFile(log);
        }
        ASSERT_EQ(connectRc, CL_SUCCESS) << line;
        ASSERT_EQ(std::stoi(kv["acquire"]), CL_SUCCESS) << line;
        EXPECT_EQ(std::stoi(kv["replay"]), CL_SUCCESS) << line;
        EXPECT_EQ(std::stoul(kv["replay_events"]), 2u) << line;
        EXPECT_EQ(std::stoi(kv["tail"]), CL_SUCCESS) << line;
        EXPECT_EQ(std::stoul(kv["tail_events"]), 2u) << line;
        EXPECT_EQ(static_cast<uint16_t>(std::stoul(kv["id_port"])), fixedPort);
        EXPECT_EQ(static_cast<uint16_t>(std::stoul(kv["ctx_port"])), fixedPort);
        EXPECT_EQ(static_cast<uint16_t>(std::stoul(kv["svc_port"])), fixedPort);
        EXPECT_EQ(kv["listen"], std::string(GetParam()) + "://127.0.0.1:" + std::to_string(fixedPort));

        ASSERT_TRUE(w.sendLine("quit"));
        std::string done;
        ASSERT_TRUE(w.readLine(done));
        auto kvDone = parseKeyValues(done);
        EXPECT_EQ(std::stoi(kvDone["disconnect"]), CL_SUCCESS);
        EXPECT_EQ(std::stoi(kvDone["cleanup"]), 1);
        EXPECT_EQ(w.waitExit(), 0);
        bound = true;
        break;
    }
    EXPECT_TRUE(bound) << "failed to bind a free fixed port after " << kMaxAttempts << " attempts";

    ::unlink(log.c_str());
}

TEST_P(ReaderPortTest, FixedPortHeldByAnotherProcessReturnsQueryServiceUnavailable)
{
    std::string const log1 = makeTempPath("chronolog-reader-port-holder");
    std::string const log2 = makeTempPath("chronolog-reader-port-busy");

    // Process 1 binds port 0 and holds its OS-assigned port without any close-then-reuse gap.
    WorkerProcess holder("reader-hold", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, 0, log1);
    std::string line1;
    ASSERT_TRUE(holder.readLine(line1));
    auto kv1 = parseKeyValues(line1);
    ASSERT_EQ(std::stoi(kv1["connect"]), CL_SUCCESS) << line1;
    uint16_t const busyPort = static_cast<uint16_t>(std::stoul(kv1["id_port"]));
    ASSERT_NE(busyPort, 0u);

    // Process 2 tries the port currently held by Process 1 and must get
    // CL_ERR_QUERY_SERVICE_UNAVAILABLE (-32) from Connect, ReplayStory (all overloads)
    // and TailStory. The log names the address and the confirmed null return.
    // errno text is not part of the check: Margo does not preserve the bind errno.
    WorkerProcess contender("reader-fail", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, busyPort, log2);
    std::string line2;
    ASSERT_TRUE(contender.readLine(line2));
    EXPECT_EQ(contender.waitExit(), 0);
    auto kv2 = parseKeyValues(line2);
    EXPECT_EQ(std::stoi(kv2["connect"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["retry"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["replay_vec"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["replay_info"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["replay_info_status"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoull(kv2["replay_info_ct"]), 0u) << line2;
    EXPECT_EQ(std::stoul(kv2["replay_info_hb"]), 0u) << line2;
    EXPECT_EQ(std::stoi(kv2["replay_cb"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["cb_count"]), 0) << line2;
    EXPECT_EQ(std::stoi(kv2["tail"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoi(kv2["tail_status"]), CL_ERR_QUERY_SERVICE_UNAVAILABLE) << line2;
    EXPECT_EQ(std::stoull(kv2["tail_next_time"]), 100u) << line2;
    EXPECT_EQ(std::stoull(kv2["tail_frontier"]), 0u) << line2;
    EXPECT_EQ(std::stoul(kv2["tail_hb"]), 0u) << line2;
    EXPECT_EQ(std::stoi(kv2["cleanup"]), 1) << line2;

    std::string const expectedAddress = std::string(GetParam()) + "://127.0.0.1:" + std::to_string(busyPort);
    std::string const contenderLog = readFile(log2);
    EXPECT_NE(contenderLog.find(expectedAddress), std::string::npos) << contenderLog;
    EXPECT_NE(contenderLog.find("margo_init_ext returned MARGO_INSTANCE_NULL"), std::string::npos) << contenderLog;

    // Holder process is unaffected and still completes another ReplayStory and clean Disconnect.
    ASSERT_TRUE(holder.sendLine("replay"));
    std::string replay2Line;
    ASSERT_TRUE(holder.readLine(replay2Line));
    auto kvReplay2 = parseKeyValues(replay2Line);
    EXPECT_EQ(std::stoi(kvReplay2["replay2"]), CL_SUCCESS) << replay2Line;
    EXPECT_EQ(std::stoul(kvReplay2["events2"]), 2u) << replay2Line;

    ASSERT_TRUE(holder.sendLine("quit"));
    std::string done1;
    ASSERT_TRUE(holder.readLine(done1));
    auto kvDone1 = parseKeyValues(done1);
    EXPECT_EQ(std::stoi(kvDone1["disconnect"]), CL_SUCCESS);
    EXPECT_EQ(std::stoi(kvDone1["cleanup"]), 1);
    EXPECT_EQ(holder.waitExit(), 0);

    ::unlink(log1.c_str());
    ::unlink(log2.c_str());
}

TEST_P(ReaderPortTest, WriterModeIsUnaffected)
{
    std::string const log = makeTempPath("chronolog-reader-port-writer");

    WorkerProcess writer("writer", GetParam(), peer->portal.PORT, peer->portal.PROVIDER_ID, 0, log);
    std::string line;
    ASSERT_TRUE(writer.readLine(line));
    EXPECT_EQ(writer.waitExit(), 0);
    auto kv = parseKeyValues(line);
    EXPECT_EQ(std::stoi(kv["connect"]), CL_SUCCESS) << line;
    EXPECT_EQ(std::stoul(kv["id_port"]), 0u) << line;
    EXPECT_EQ(std::stoi(kv["replay"]), CL_ERR_NOT_READER_MODE) << line;
    EXPECT_EQ(std::stoi(kv["tail"]), CL_ERR_NOT_READER_MODE) << line;
    EXPECT_EQ(std::stoi(kv["tail_info_status"]), CL_ERR_NOT_READER_MODE) << line;
    EXPECT_EQ(std::stoi(kv["disconnect"]), CL_SUCCESS) << line;
    EXPECT_EQ(std::stoi(kv["cleanup"]), 1) << line;

    ::unlink(log.c_str());
}

// CreateClientQueryService assigns the provider, then registerProcedures throws
// before define(). Connect must return -32 with the engine already finalized
// and the handler stream and pool retired. A second Connect on this context
// returns that same stored error and does not start another MID. The process
// generation stays until the facade owner runs cleanup(), as it does after
// margo_init returns null. One created MID, one finalize, and one created and
// retired stream and pool is the whole native lifetime of this context.
TEST(ReaderPortRetirement, RegistrationFailureFinalizesEngineAndRejectsTheNextConnect)
{
    ASSERT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());

    ClientPortalServiceConf portal;
    portal.PROTO_CONF = "ofi+tcp";
    portal.IP = "127.0.0.1";
    portal.PORT = 5555;
    portal.PROVIDER_ID = 55;
    ClientQueryServiceConf query{"ofi+tcp", "127.0.0.1", 0, 75};

    auto facade = ChronologClientImpl::GetClientImplInstance(portal, READER_MODE, query);
    auto context = facade->context();
    struct Finish
    {
        std::shared_ptr<ChronologClientImpl>& facade;
        std::shared_ptr<ClientRpcContext>& context;
        ~Finish()
        {
            facade.reset();
            if(context)
                test::until([&] { return context->cleanupComplete.load(); });
        }
    } finish{facade, context};

    ClientRpcContextTestAccess::failReaderRegistration(*context);
    int const connectRc = facade->Connect();
    // Fatal: a deadline return means the worker may still be initializing or
    // retiring the engine. Reading boundQueryPort, engine, or reader after
    // that races the worker.
    ASSERT_EQ(connectRc, CL_ERR_QUERY_SERVICE_UNAVAILABLE);
    ASSERT_NE(context->boundQueryPort, 0u) << "reader setup failed before a live MID bound a port";
    EXPECT_EQ(context->engine, nullptr);
    EXPECT_EQ(context->reader, nullptr);

    auto proof = ClientRpcContextTestAccess::retirement(*context);
    EXPECT_EQ(1u, proof.initializedMids);
    EXPECT_EQ(1u, proof.finalizedMids);
    EXPECT_EQ(1u, proof.finalizeCalls);
    EXPECT_EQ(1u, proof.finalizeReturns);
    EXPECT_EQ(1u, proof.rpcStreamsCreated);
    EXPECT_EQ(proof.rpcStreamsCreated, proof.rpcStreamsRetired);
    EXPECT_EQ(1u, proof.poolsCreated);
    EXPECT_EQ(proof.poolsCreated, proof.poolsRetired);
    EXPECT_EQ(0u, proof.primaryReleases);
    EXPECT_FALSE(proof.complete);
    EXPECT_EQ(ABT_SUCCESS, ABT_initialized());

    ASSERT_EQ(CL_ERR_QUERY_SERVICE_UNAVAILABLE, facade->Connect());
    auto retried = ClientRpcContextTestAccess::retirement(*context);
    // A second Connect that starts and retires another MID, and still returns
    // -32, moves these counts off one. Equality of created and retired is not
    // enough: both would be two.
    EXPECT_EQ(1u, retried.initializedMids);
    EXPECT_EQ(1u, retried.finalizedMids);
    EXPECT_EQ(1u, retried.finalizeCalls);
    EXPECT_EQ(1u, retried.rpcStreamsCreated);
    EXPECT_EQ(1u, retried.rpcStreamsRetired);
    EXPECT_EQ(1u, retried.poolsCreated);
    EXPECT_EQ(1u, retried.poolsRetired);

    facade.reset();
    ASSERT_TRUE(test::until([&] { return context->cleanupComplete.load(); }));
    EXPECT_EQ(ABT_ERR_UNINITIALIZED, ABT_initialized());
    auto after = ClientRpcContextTestAccess::retirement(*context);
    EXPECT_EQ(1u, after.initializedMids);
    EXPECT_EQ(1u, after.finalizedMids);
    EXPECT_EQ(1u, after.finalizeCalls);
    EXPECT_EQ(1u, after.rpcStreamsCreated);
    EXPECT_EQ(1u, after.rpcStreamsRetired);
    EXPECT_EQ(1u, after.poolsCreated);
    EXPECT_EQ(1u, after.poolsRetired);
    EXPECT_EQ(1u, after.primaryReleases);
    EXPECT_TRUE(after.abtUninitialized);
    EXPECT_TRUE(after.complete);
}

INSTANTIATE_TEST_SUITE_P(Transports, ReaderPortTest, ::testing::Values("ofi+tcp", "ofi+sockets"));

} // namespace

int main(int argc, char** argv)
{
    char const* worker = std::getenv("CHRONOLOG_READER_PORT_WORKER");
    if(worker != nullptr && std::strcmp(worker, "1") == 0)
        return runWorker(argc, argv);
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
