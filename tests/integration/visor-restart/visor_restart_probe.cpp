// Client side of tests/integration/visor_restart_test.sh: one chronolog::Client
// driven by commands on stdin, so one process can connect before a visor
// restart and hold, write, release or disconnect after it.
//
// Each input line is "<tag> <command> [args]"; every line printed for it
// starts with the same tag, and the last one is "<tag> <COMMAND> ...", so a
// script can wait for it. The commands:
//
//   connect                      -> <tag> CONNECT <CL_...> <client id>
//   disconnect                   -> <tag> DISCONNECT <CL_...>
//   create <chronicle>           -> <tag> CREATE <CL_...>
//   acquire <chronicle> <story>  -> <tag> ACQUIRE <CL_...> <story id> <keeper ports, comma separated, or ->
//   release <chronicle> <story>  -> <tag> RELEASE <CL_...>
//   destroy <chronicle> <story>  -> <tag> DESTROY <CL_...>
//   write <chronicle> <story> <n>
//       n accepted events, one EVENT line each, then <tag> WRITE <acked> <n>
//   loop <interval ms> <chronicle>/<story>...
//       starts a thread that writes one accepted event to each named story in
//       turn, every <interval ms>, printing one EVENT line per call, and
//       prints <tag> LOOP_STARTED; the stories must be acquired
//   stop                         -> <tag> LOOP_STOPPED <calls>
//   replay <chronicle> <story>
//       one "<tag> REPLAYED <time> <client id> <index>" line per returned
//       event, then <tag> REPLAY <CL_...> <count>; the story must be acquired
//   quit                         -> <tag> QUIT, and the probe exits without a Disconnect
//
// An EVENT line is "<tag> EVENT <chronicle>/<story> <CL_...> <time> <client id>
// <index> <wall ns>", the identity append_event returned and the clock before
// the call. A command that cannot run (a story not acquired, a bad line)
// prints <tag> <COMMAND> BAD_COMMAND.
//
// Usage: visor_restart_probe --config <client conf>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <getopt.h>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <ClientConfiguration.h>
#include <StoryIdOf.h>
#include <chrono_monitor.h>
#include <chronolog_client.h>

#include "KeeperRecordingClient.h"
#include "StorytellerClient.h"

namespace chronolog
{
// The keepers the visor gave a story's handle; the public API does not show them.
struct StoryHandleTestAccess
{
    static std::string keeperPorts(StoryHandle* raw)
    {
        auto& handle = *static_cast<StoryHandleImpl<RoundRobinKeeperChoice>*>(raw);
        std::string ports;
        for(auto* keeper: handle.storyKeepers)
        {
            ports += (ports.empty() ? "" : ",") + std::to_string(keeper->getRecordingServiceId().getPort());
        }
        return ports.empty() ? "-" : ports;
    }
};
} // namespace chronolog

namespace
{

std::mutex outputMutex;

void say(std::string const& line)
{
    std::lock_guard<std::mutex> lock(outputMutex);
    std::cout << line << std::endl;
}

uint64_t wall_clock_ns()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
}

using StoryKey = std::pair<std::string, std::string>;

// One accepted event to the story, and its EVENT line.
bool write_one(std::string const& tag,
               StoryKey const& key,
               chronolog::StoryHandle* handle,
               chronolog::ClientId client_id,
               long call)
{
    uint64_t const wall_ns = wall_clock_ns();
    chronolog::AppendResult const result = handle->append_event("visor restart event " + std::to_string(call));
    std::ostringstream line;
    line << tag << " EVENT " << key.first << "/" << key.second << " " << chronolog::to_string_client(result.status)
         << " " << result.timestamp << " " << client_id << " " << result.event_index << " " << wall_ns;
    say(line.str());
    return result.status == chronolog::CL_SUCCESS;
}

class WriteLoop
{
public:
    void start(std::string const& tag,
               std::vector<std::pair<StoryKey, chronolog::StoryHandle*>> stories,
               chronolog::ClientId client_id,
               long interval_ms)
    {
        stopRequested = false;
        calls = 0;
        worker = std::thread(
                [this, tag, stories, client_id, interval_ms]()
                {
                    while(!stopRequested.load())
                    {
                        for(auto const& [key, handle]: stories)
                        {
                            if(stopRequested.load())
                                break;
                            long const call = ++calls;
                            write_one(tag, key, handle, client_id, call);
                        }
                        std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
                    }
                });
    }
    bool running() const { return worker.joinable(); }
    long stop()
    {
        stopRequested = true;
        if(worker.joinable())
            worker.join();
        return calls.load();
    }

private:
    std::thread worker;
    std::atomic<bool> stopRequested{false};
    std::atomic<long> calls{0};
};

} // namespace

int main(int argc, char** argv)
{
    std::string conf_file_path;
    struct option long_options[] = {{"config", required_argument, nullptr, 'c'}, {nullptr, 0, nullptr, 0}};
    int opt;
    while((opt = getopt_long(argc, argv, "c:", long_options, nullptr)) != -1)
    {
        if(opt != 'c')
        {
            std::cerr << "Usage: " << argv[0] << " --config <client conf>" << std::endl;
            return EXIT_FAILURE;
        }
        conf_file_path = optarg;
    }
    chronolog::ClientConfiguration confManager;
    if(conf_file_path.empty() || !confManager.load_from_file(conf_file_path))
    {
        std::cerr << "[VisorRestartProbe] Cannot load the client configuration '" << conf_file_path << "'" << std::endl;
        return EXIT_FAILURE;
    }
    if(chronolog::chrono_monitor::initialize(confManager.LOG_CONF.LOGTYPE,
                                             confManager.LOG_CONF.LOGFILE,
                                             confManager.LOG_CONF.LOGLEVEL,
                                             confManager.LOG_CONF.LOGNAME,
                                             confManager.LOG_CONF.LOGFILESIZE,
                                             confManager.LOG_CONF.LOGFILENUM,
                                             confManager.LOG_CONF.FLUSHLEVEL) == 1)
    {
        return EXIT_FAILURE;
    }

    chronolog::Client client(confManager.PORTAL_CONF, confManager.QUERY_CONF);
    std::map<StoryKey, chronolog::StoryHandle*> handles;
    WriteLoop loop;
    long writes = 0;

    std::string input;
    while(std::getline(std::cin, input))
    {
        std::istringstream words(input);
        std::string tag;
        std::string command;
        if(!(words >> tag >> command))
            continue;
        std::string const prefix = tag + " ";
        auto code = [](int status) { return chronolog::to_string_client(status); };

        if(command == "connect")
        {
            int const status = client.Connect();
            say(prefix + "CONNECT " + code(status) + " " + std::to_string(client.client_id()));
        }
        else if(command == "disconnect")
        {
            loop.stop();
            int const status = client.Disconnect();
            if(status == chronolog::CL_SUCCESS)
                handles.clear();
            say(prefix + "DISCONNECT " + code(status));
        }
        else if(command == "create")
        {
            std::string chronicle;
            if(!(words >> chronicle))
            {
                say(prefix + "CREATE BAD_COMMAND");
                continue;
            }
            say(prefix + "CREATE " + code(client.CreateChronicle(chronicle)));
        }
        else if(command == "acquire")
        {
            StoryKey key;
            if(!(words >> key.first >> key.second))
            {
                say(prefix + "ACQUIRE BAD_COMMAND");
                continue;
            }
            auto result = client.AcquireStory(key.first, key.second);
            std::string ports = "-";
            if(result.first == chronolog::CL_SUCCESS && result.second != nullptr)
            {
                handles[key] = result.second;
                ports = chronolog::StoryHandleTestAccess::keeperPorts(result.second);
            }
            say(prefix + "ACQUIRE " + code(result.first) + " " +
                std::to_string(chronolog::storyIdOf(key.first, key.second)) + " " + ports);
        }
        else if(command == "release")
        {
            StoryKey key;
            if(!(words >> key.first >> key.second))
            {
                say(prefix + "RELEASE BAD_COMMAND");
                continue;
            }
            int const status = client.ReleaseStory(key.first, key.second);
            if(status == chronolog::CL_SUCCESS)
                handles.erase(key);
            say(prefix + "RELEASE " + code(status));
        }
        else if(command == "destroy")
        {
            StoryKey key;
            if(!(words >> key.first >> key.second))
            {
                say(prefix + "DESTROY BAD_COMMAND");
                continue;
            }
            say(prefix + "DESTROY " + code(client.DestroyStory(key.first, key.second)));
        }
        else if(command == "write")
        {
            StoryKey key;
            long n = 0;
            if(!(words >> key.first >> key.second >> n) || handles.count(key) == 0 || n < 0)
            {
                say(prefix + "WRITE BAD_COMMAND");
                continue;
            }
            long acked = 0;
            for(long i = 0; i < n; ++i)
            {
                if(write_one(tag, key, handles[key], client.client_id(), ++writes))
                    ++acked;
            }
            say(prefix + "WRITE " + std::to_string(acked) + " " + std::to_string(n));
        }
        else if(command == "loop")
        {
            long interval_ms = -1;
            words >> interval_ms;
            std::vector<std::pair<StoryKey, chronolog::StoryHandle*>> stories;
            std::string name;
            bool known = true;
            while(words >> name)
            {
                auto const slash = name.find('/');
                StoryKey key{name.substr(0, slash), slash == std::string::npos ? "" : name.substr(slash + 1)};
                auto found = handles.find(key);
                if(found == handles.end())
                {
                    known = false;
                    break;
                }
                stories.emplace_back(key, found->second);
            }
            if(interval_ms < 0 || stories.empty() || !known || loop.running())
            {
                say(prefix + "LOOP_STARTED BAD_COMMAND");
                continue;
            }
            loop.start(tag, stories, client.client_id(), interval_ms);
            say(prefix + "LOOP_STARTED");
        }
        else if(command == "stop")
        {
            say(prefix + "LOOP_STOPPED " + std::to_string(loop.stop()));
        }
        else if(command == "replay")
        {
            StoryKey key;
            if(!(words >> key.first >> key.second))
            {
                say(prefix + "REPLAY BAD_COMMAND");
                continue;
            }
            std::vector<chronolog::Event> events;
            int const status = client.ReplayStory(key.first, key.second, 1, 2000000000000000000ULL, events);
            {
                std::lock_guard<std::mutex> lock(outputMutex);
                for(auto const& event: events)
                {
                    std::cout << tag << " REPLAYED " << event.time() << " " << event.client_id() << " " << event.index()
                              << "\n";
                }
                std::cout << tag << " REPLAY " << code(status) << " " << events.size() << std::endl;
            }
        }
        else if(command == "quit")
        {
            loop.stop();
            say(prefix + "QUIT");
            std::_Exit(EXIT_SUCCESS);
        }
        else
        {
            say(prefix + command + " BAD_COMMAND");
        }
    }
    loop.stop();
    return EXIT_SUCCESS;
}
