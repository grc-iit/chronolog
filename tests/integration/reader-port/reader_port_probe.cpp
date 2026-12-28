// Probe for tests/integration/reader_port_test.sh (#719).
//
//   write <chronicle> <story> <count>
//       Writer-mode client. Creates the chronicle, acquires the story, logs
//       <count> records, releases the story, and does not destroy either.
//       Prints WROTE and one EVENT line per record.
//
//   read <chronicle> <story> <start> <end> <expect>
//       Reader-mode client on the conf's query port (0 binds a free port).
//       Replays [start, end) until it has <expect> records or 60 s elapse.
//       A short success is retried: the keepers may not have sealed the chunk
//       yet. Used to wait out a seal before the concurrent checks. A short
//       success there is not a pass of those checks.
//
//   read-capacity <chronicle> <story> <start> <end> <expect>
//       One story, already sealed. Retries only CL_ERR_RPC_CAPACITY, after
//       200-500 ms of jitter, and prints CAPACITY_RETRIES. Any other result
//       is final: seven events and then eight is a failure, because the
//       second call is never issued. CL_ERR_QUERY_TIMED_OUT is not retried.
//       REPLAY_ELAPSED_MS is how long that one call waited.
//
//   read-once <chronicle> <story> <start> <end>
//       One ReplayStory, no retry. Used after a reader was killed, so a second
//       call cannot hide a reply that belonged to the dead process. When
//       READER_PORT_REPLAY_GO names a file, it binds its query port, acquires
//       the story, prints BOUND, and waits for that file before calling
//       ReplayStory; while ReplayStory is in flight for 200 ms, it prints
//       REPLAY_IN_FLIGHT.
//
//   hold <chronicle> <story> <start> <end>
//       Connects and acquires, prints HOLD_READY, and waits until the file
//       named by READER_PORT_HOLD_GO exists. Then calls ReplayStory.
//       REPLAY_IN_FLIGHT is printed only after that call has already been in
//       progress for 200 ms, so the process is killed during the query and
//       not before it is submitted.
//
//   acquire-hold <chronicle> <story>
//       Writer-mode client. Connects, acquires the story, prints ACQUIRED, and
//       waits until the file named by READER_PORT_RELEASE_GO exists, then
//       releases and disconnects cleanly. Keeps a story active on the visor so
//       a second reader can acquire it while a keeper is SIGSTOP'd.
//
// The Client is constructed from the parsed portal and query configuration,
// including RpcPolicy. RPC_REPLAY_MS is that policy's replay_ms (the template
// default is 180000; the test conf sets 15000). QUERY_PORT is the configured
// query port.
//
// A failed query-service bind prints
// "status=-32 CL_ERR_QUERY_SERVICE_UNAVAILABLE" and returns -32 from main.
// On Linux the process status is 224, the low 8 bits of -32.
//
// When READER_PORT_DIR is set, the same lines are written to
// $READER_PORT_DIR/rank-$RANK or pid-$pid, so mpiexec ranks stay separable.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include <ClientConfiguration.h>
#include <chrono_monitor.h>
#include <chronolog_client.h>
#include <client_errcode.h>
#include <cmd_arg_parse.h>

namespace
{

constexpr int kBudgetSecs = 60;
constexpr int kInFlightMarkMs = 200;

std::string local_wall_timestamp()
{
    auto now = std::chrono::system_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;
    if(ms.count() < 0)
        ms += std::chrono::milliseconds(1000);
    std::time_t secs = std::chrono::system_clock::to_time_t(now);
    std::tm tm_local{};
    ::localtime_r(&secs, &tm_local);
    char buf[32];
    std::snprintf(buf,
                  sizeof(buf),
                  "%04d-%02d-%02d %02d:%02d:%02d.%03lld",
                  tm_local.tm_year + 1900,
                  tm_local.tm_mon + 1,
                  tm_local.tm_mday,
                  tm_local.tm_hour,
                  tm_local.tm_min,
                  tm_local.tm_sec,
                  static_cast<long long>(ms.count()));
    return buf;
}

class Lines
{
    std::mutex mutex_;
    std::ofstream file_;

public:
    Lines()
    {
        char const* dir = std::getenv("READER_PORT_DIR");
        if(dir == nullptr || *dir == '\0')
            return;
        char const* rank = std::getenv("OMPI_COMM_WORLD_RANK");
        if(rank == nullptr || *rank == '\0')
            rank = std::getenv("PMI_RANK");
        if(rank == nullptr || *rank == '\0')
            rank = std::getenv("PMIX_RANK");
        std::string name =
                (rank != nullptr && *rank != '\0') ? std::string("rank-") + rank : "pid-" + std::to_string(::getpid());
        file_.open(std::string(dir) + "/" + name);
    }

    void operator()(std::string const& line)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::cout << line << std::endl;
        if(file_)
            file_ << line << '\n' << std::flush;
    }
};

bool load_conf(std::string const& path, chronolog::ClientConfiguration& conf)
{
    if(path.empty() || !conf.load_from_file(path))
    {
        std::cerr << "[reader-port] failed to load configuration '" << path << "'" << std::endl;
        return false;
    }
    int result = chronolog::chrono_monitor::initialize(conf.LOG_CONF.LOGTYPE,
                                                       conf.LOG_CONF.LOGFILE,
                                                       conf.LOG_CONF.LOGLEVEL,
                                                       conf.LOG_CONF.LOGNAME,
                                                       conf.LOG_CONF.LOGFILESIZE,
                                                       conf.LOG_CONF.LOGFILENUM,
                                                       conf.LOG_CONF.FLUSHLEVEL);
    return result != 1;
}

// Returns -32 when the query service could not bind, 1 on any other failure,
// 0 when connected.
int connect_reader(chronolog::Client& client, Lines& out)
{
    int ret = client.Connect();
    if(ret == chronolog::CL_SUCCESS)
        return 0;
    if(ret == chronolog::CL_ERR_QUERY_SERVICE_UNAVAILABLE)
    {
        out("status=-32 CL_ERR_QUERY_SERVICE_UNAVAILABLE");
        client.Disconnect();
        return chronolog::CL_ERR_QUERY_SERVICE_UNAVAILABLE;
    }
    out(std::string("REPLAY_STATUS ") + chronolog::to_string_client(ret));
    out("REPLAY_STATUS_CODE " + std::to_string(ret));
    client.Disconnect();
    return 1;
}

bool retriable(int status)
{
    return status == chronolog::CL_ERR_RPC_CAPACITY || status == chronolog::CL_ERR_NO_PLAYERS ||
           status == chronolog::CL_ERR_PARTIAL_RESULT || status == chronolog::CL_ERR_OUTCOME_UNCONFIRMED ||
           status == chronolog::CL_ERR_NOT_ACQUIRED;
}

// A refused playback is answered at once. Spread the retries so the two
// that were admitted can finish and release their permits.
int capacity_backoff_ms()
{
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int> dist(200, 500);
    return dist(rng);
}

void note_timeout(Lines& out, int status, std::chrono::steady_clock::time_point began)
{
    if(status != chronolog::CL_ERR_QUERY_TIMED_OUT)
        return;
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - began).count();
    out("REPLAY_ELAPSED_MS " + std::to_string(ms));
}

void print_events(Lines& out,
                  std::vector<chronolog::Event> const& events,
                  int attempts,
                  int capacityRetries,
                  int status)
{
    out("ATTEMPTS " + std::to_string(attempts));
    out("CAPACITY_RETRIES " + std::to_string(capacityRetries));
    out(std::string("REPLAY_STATUS ") + chronolog::to_string_client(status));
    out("REPLAY_STATUS_CODE " + std::to_string(status));
    for(auto const& event: events) out("EVENT " + event.log_record());
    out("REPLAY_COUNT " + std::to_string(events.size()));
}

int write_story(chronolog::ClientConfiguration const& conf,
                std::string const& chronicle,
                std::string const& story,
                int count,
                Lines& out)
{
    chronolog::Client client(conf.PORTAL_CONF);
    int ret = client.Connect();
    if(ret != chronolog::CL_SUCCESS)
    {
        out(std::string("WRITE_STATUS ") + chronolog::to_string_client(ret));
        return 1;
    }
    ret = client.CreateChronicle(chronicle);
    if(ret != chronolog::CL_SUCCESS && ret != chronolog::CL_ERR_CHRONICLE_EXISTS)
    {
        out(std::string("WRITE_STATUS ") + chronolog::to_string_client(ret));
        client.Disconnect();
        return 1;
    }
    auto acquired = client.AcquireStory(chronicle, story);
    if(acquired.first != chronolog::CL_SUCCESS || acquired.second == nullptr)
    {
        out(std::string("WRITE_STATUS ") + chronolog::to_string_client(acquired.first));
        client.Disconnect();
        return 1;
    }
    uint64_t first = 0;
    uint64_t last = 0;
    for(int i = 0; i < count; ++i)
    {
        std::string record = story + "#" + std::to_string(i);
        uint64_t ts = acquired.second->log_event(record);
        if(ts == 0)
        {
            out("WRITE_STATUS CL_ERR_OUTCOME_UNCONFIRMED");
            client.ReleaseStory(chronicle, story);
            client.Disconnect();
            return 1;
        }
        if(i == 0)
            first = ts;
        last = ts;
        out("EVENT " + record);
    }
    client.ReleaseStory(chronicle, story);
    client.Disconnect();
    out("WROTE " + std::to_string(count) + " " + std::to_string(first) + " " + std::to_string(last));
    return 0;
}

int read_retry(chronolog::Client& client,
               std::string const& chronicle,
               std::string const& story,
               uint64_t start,
               uint64_t end,
               int expect,
               Lines& out)
{
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(kBudgetSecs);
    int attempts = 0;
    int capacityRetries = 0;
    int status = chronolog::CL_ERR_UNKNOWN;
    bool holding = false;
    std::vector<chronolog::Event> events;
    auto call_began = std::chrono::steady_clock::now();
    while(std::chrono::steady_clock::now() < deadline)
    {
        ++attempts;
        if(!holding)
        {
            auto acquired = client.AcquireStory(chronicle, story);
            status = acquired.first;
            if(status != chronolog::CL_SUCCESS)
            {
                if(!retriable(status))
                    break;
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                continue;
            }
            holding = true;
        }
        events.clear();
        call_began = std::chrono::steady_clock::now();
        status = client.ReplayStory(chronicle, story, start, end, events);
        bool const count_met = static_cast<int>(events.size()) == expect &&
                               (status == chronolog::CL_SUCCESS || status == chronolog::CL_ERR_PARTIAL_RESULT);
        bool const too_many = static_cast<int>(events.size()) > expect &&
                              (status == chronolog::CL_SUCCESS || status == chronolog::CL_ERR_PARTIAL_RESULT);
        if(count_met || too_many)
        {
            print_events(out, events, attempts, capacityRetries, status);
            client.ReleaseStory(chronicle, story);
            client.Disconnect();
            return 0;
        }
        // One call consumed the replay deadline. Retrying it would hide that.
        if(status == chronolog::CL_ERR_QUERY_TIMED_OUT)
            break;
        if(status == chronolog::CL_ERR_RPC_CAPACITY)
        {
            ++capacityRetries;
            std::this_thread::sleep_for(std::chrono::milliseconds(capacity_backoff_ms()));
            continue;
        }
        if(status == chronolog::CL_ERR_NOT_ACQUIRED)
            holding = false;
        else if(status != chronolog::CL_SUCCESS && status != chronolog::CL_ERR_PARTIAL_RESULT && !retriable(status))
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(status == chronolog::CL_SUCCESS ? 500 : 200));
    }
    note_timeout(out, status, call_began);
    print_events(out, events, attempts, capacityRetries, status);
    if(holding)
        client.ReleaseStory(chronicle, story);
    client.Disconnect();
    return 1;
}

// Concurrent checks. A short or partial reply is the result of this process;
// it is not polled again. Only a capacity refusal is retried.
int read_capacity(chronolog::Client& client,
                  std::string const& chronicle,
                  std::string const& story,
                  uint64_t start,
                  uint64_t end,
                  int expect,
                  Lines& out)
{
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(kBudgetSecs);
    int attempts = 0;
    int capacityRetries = 0;
    int status = chronolog::CL_ERR_UNKNOWN;
    std::vector<chronolog::Event> events;
    auto acquired = client.AcquireStory(chronicle, story);
    status = acquired.first;
    if(status != chronolog::CL_SUCCESS || acquired.second == nullptr)
    {
        print_events(out, events, 1, 0, status);
        client.Disconnect();
        return 1;
    }
    auto call_began = std::chrono::steady_clock::now();
    while(std::chrono::steady_clock::now() < deadline)
    {
        ++attempts;
        events.clear();
        call_began = std::chrono::steady_clock::now();
        status = client.ReplayStory(chronicle, story, start, end, events);
        if(status == chronolog::CL_ERR_RPC_CAPACITY)
        {
            ++capacityRetries;
            std::this_thread::sleep_for(std::chrono::milliseconds(capacity_backoff_ms()));
            continue;
        }
        note_timeout(out, status, call_began);
        print_events(out, events, attempts, capacityRetries, status);
        client.ReleaseStory(chronicle, story);
        client.Disconnect();
        bool const count_met = static_cast<int>(events.size()) == expect &&
                               (status == chronolog::CL_SUCCESS || status == chronolog::CL_ERR_PARTIAL_RESULT);
        return count_met ? 0 : 1;
    }
    note_timeout(out, status, call_began);
    print_events(out, events, attempts, capacityRetries, status);
    client.ReleaseStory(chronicle, story);
    client.Disconnect();
    return 1;
}

// READER_PORT_HOLD_GO / READER_PORT_REPLAY_GO / READER_PORT_RELEASE_GO name
// trigger files the test creates once the rest of the setup is done. Unset
// means do not wait.
bool wait_for_go(char const* env_name, int secs)
{
    char const* path = std::getenv(env_name);
    if(path == nullptr || *path == '\0')
        return true;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(secs);
    while(std::chrono::steady_clock::now() < deadline)
    {
        std::ifstream go(path);
        if(go.good())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

int acquire_hold(chronolog::ClientConfiguration const& conf,
                 std::string const& chronicle,
                 std::string const& story,
                 Lines& out)
{
    chronolog::Client client(conf.PORTAL_CONF);
    int ret = client.Connect();
    if(ret != chronolog::CL_SUCCESS)
    {
        out(std::string("HOLD_STATUS ") + chronolog::to_string_client(ret));
        return 1;
    }
    auto acquired = client.AcquireStory(chronicle, story);
    if(acquired.first != chronolog::CL_SUCCESS || acquired.second == nullptr)
    {
        out(std::string("HOLD_STATUS ") + chronolog::to_string_client(acquired.first));
        client.Disconnect();
        return 1;
    }
    out("ACQUIRED");
    bool ok = wait_for_go("READER_PORT_RELEASE_GO", 120);
    client.ReleaseStory(chronicle, story);
    client.Disconnect();
    out(ok ? "RELEASED" : "RELEASE_TIMEOUT");
    return ok ? 0 : 1;
}

int read_once(chronolog::Client& client,
              std::string const& chronicle,
              std::string const& story,
              uint64_t start,
              uint64_t end,
              Lines& out)
{
    auto acquired = client.AcquireStory(chronicle, story);
    if(acquired.first != chronolog::CL_SUCCESS)
    {
        print_events(out, {}, 1, 0, acquired.first);
        client.Disconnect();
        return 1;
    }
    bool const coordinated = std::getenv("READER_PORT_REPLAY_GO") != nullptr;
    if(coordinated)
    {
        out("BOUND");
        if(!wait_for_go("READER_PORT_REPLAY_GO", 30))
        {
            out("REPLAY_STATUS CL_ERR_UNKNOWN");
            client.ReleaseStory(chronicle, story);
            client.Disconnect();
            return 1;
        }
    }
    std::atomic<int> phase{0};
    std::thread watcher;
    if(coordinated)
    {
        watcher = std::thread(
                [&]
                {
                    while(phase.load(std::memory_order_acquire) == 0)
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    std::this_thread::sleep_for(std::chrono::milliseconds(kInFlightMarkMs));
                    if(phase.load(std::memory_order_acquire) == 1)
                        out("REPLAY_IN_FLIGHT " + local_wall_timestamp());
                });
    }
    struct Join
    {
        std::thread& thread;
        ~Join()
        {
            if(thread.joinable())
                thread.join();
        }
    } join{watcher};
    std::vector<chronolog::Event> events;
    auto call_began = std::chrono::steady_clock::now();
    phase.store(1, std::memory_order_release);
    int status = client.ReplayStory(chronicle, story, start, end, events);
    phase.store(2, std::memory_order_release);
    note_timeout(out, status, call_began);
    print_events(out, events, 1, 0, status);
    client.ReleaseStory(chronicle, story);
    client.Disconnect();
    return status == chronolog::CL_SUCCESS ? 0 : 1;
}

int hold(chronolog::Client& client,
         std::string const& chronicle,
         std::string const& story,
         uint64_t start,
         uint64_t end,
         Lines& out)
{
    auto acquired = client.AcquireStory(chronicle, story);
    if(acquired.first != chronolog::CL_SUCCESS)
    {
        out(std::string("REPLAY_STATUS ") + chronolog::to_string_client(acquired.first));
        client.Disconnect();
        return 1;
    }
    out("HOLD_READY");
    if(!wait_for_go("READER_PORT_HOLD_GO", 30))
    {
        out("REPLAY_STATUS CL_ERR_UNKNOWN");
        client.ReleaseStory(chronicle, story);
        client.Disconnect();
        return 1;
    }
    std::atomic<int> phase{0};
    std::thread watcher(
            [&]
            {
                while(phase.load(std::memory_order_acquire) == 0)
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                std::this_thread::sleep_for(std::chrono::milliseconds(kInFlightMarkMs));
                if(phase.load(std::memory_order_acquire) == 1)
                    out("REPLAY_IN_FLIGHT " + local_wall_timestamp());
            });
    struct Join
    {
        std::thread& thread;
        ~Join()
        {
            if(thread.joinable())
                thread.join();
        }
    } join{watcher};
    phase.store(1, std::memory_order_release);
    std::vector<chronolog::Event> events;
    int status = client.ReplayStory(chronicle, story, start, end, events);
    phase.store(2, std::memory_order_release);
    out(std::string("REPLAY_STATUS ") + chronolog::to_string_client(status));
    out("REPLAY_STATUS_CODE " + std::to_string(status));
    // The script kills this process while ReplayStory is outstanding. Staying
    // up if that call returns keeps a late signal from looking like a clean exit.
    for(;;) ::pause();
    return 0;
}

void usage()
{
    std::cerr << "usage: chronolog-test-reader-port -c conf write <chronicle> <story> <count>\n"
                 "       chronolog-test-reader-port -c conf read <chronicle> <story> <start> <end> <expect>\n"
                 "       chronolog-test-reader-port -c conf read-capacity <chronicle> <story> <start> <end> "
                 "<expect>\n"
                 "       chronolog-test-reader-port -c conf read-once <chronicle> <story> <start> <end>\n"
                 "       chronolog-test-reader-port -c conf hold <chronicle> <story> <start> <end>\n"
                 "       chronolog-test-reader-port -c conf acquire-hold <chronicle> <story>\n";
}

} // namespace

int main(int argc, char** argv)
{
    std::string conf_path = parse_conf_path_arg(argc, argv);
    std::vector<std::string> args;
    for(int i = 1; i < argc; ++i)
    {
        std::string arg(argv[i]);
        if(arg == "--config" || arg == "-c")
        {
            ++i;
            continue;
        }
        args.push_back(arg);
    }
    if(args.empty())
    {
        usage();
        return 2;
    }

    chronolog::ClientConfiguration conf;
    if(!load_conf(conf_path, conf))
        return 2;

    Lines out;
    try
    {
        std::string const& mode = args[0];
        if(mode == "write")
        {
            if(args.size() != 4)
            {
                usage();
                return 2;
            }
            int count = std::stoi(args[3]);
            if(count <= 0)
                return 2;
            return write_story(conf, args[1], args[2], count, out);
        }
        if(mode == "acquire-hold")
        {
            if(args.size() != 3)
            {
                usage();
                return 2;
            }
            return acquire_hold(conf, args[1], args[2], out);
        }

        if(args.size() < 5)
        {
            usage();
            return 2;
        }
        uint64_t start = std::stoull(args[3]);
        uint64_t end = std::stoull(args[4]);
        // The parsed portal carries RpcPolicy. A rebuilt portal without that
        // field would keep the 180 s default and ignore the conf's replay_ms.
        chronolog::Client client(conf.PORTAL_CONF, conf.QUERY_CONF);
        out("RPC_REPLAY_MS " + std::to_string(conf.PORTAL_CONF.RPC_POLICY.replay_ms));
        out("QUERY_PORT " + std::to_string(conf.QUERY_CONF.PORT));
        int connected = connect_reader(client, out);
        if(connected != 0)
            return connected;

        if(mode == "read")
        {
            if(args.size() != 6)
            {
                usage();
                client.Disconnect();
                return 2;
            }
            int expect = std::stoi(args[5]);
            if(expect <= 0)
            {
                client.Disconnect();
                return 2;
            }
            return read_retry(client, args[1], args[2], start, end, expect, out);
        }
        if(mode == "read-capacity")
        {
            if(args.size() != 6)
            {
                usage();
                client.Disconnect();
                return 2;
            }
            int expect = std::stoi(args[5]);
            if(expect <= 0)
            {
                client.Disconnect();
                return 2;
            }
            return read_capacity(client, args[1], args[2], start, end, expect, out);
        }
        if(mode == "read-once")
            return read_once(client, args[1], args[2], start, end, out);
        if(mode == "hold")
            return hold(client, args[1], args[2], start, end, out);

        usage();
        client.Disconnect();
        return 2;
    }
    catch(std::exception const& error)
    {
        std::cerr << "[reader-port] " << error.what() << std::endl;
        return 2;
    }
}
