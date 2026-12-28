// Client side of tests/integration/keeper_wal_crash_test.sh,
// keeper_restart_held_test.sh, ingest_window_test.sh,
// ingest_frontier_test.sh and tail_gapfree_test.sh: writes events
// durable or accepted and prints the identity of each one the keeper
// acknowledged, or replays or tails a story and prints the identity of every
// event it returns, so the script can compare the two.
//
//   --write <n> --mode durable|accepted [--bytes <n>]
//       acquires the story, logs <n> events through
//       log_event(record, options, event_time) and prints
//       "<time> <client id> <index>" for each one answered CL_SUCCESS. After
//       the last call it prints LAST_ACK_NS <wall clock ns>, then releases the
//       story and prints WRITE_ACKED <acked> <n> and one
//       WRITE_CODE <CL_...> <count> per return code. A call answered with
//       anything else prints "NOT_ACKED <CL_...> <client id> <index>": the
//       client does not return the timestamp of an event it was refused, so a
//       script looks for that client id and index in a replay. A call that
//       may have reached a keeper without an answer that settles it (durable:
//       the client returned the event's time with the error; accepted:
//       append_event's outcome is Unconfirmed) also prints
//       "UNCERTAIN <CL_...> <time> <client id> <event index>" with the index
//       the client gave the event (accepted: AppendResult.event_index;
//       durable: counted from 1 over the calls that took one, and "-" once an
//       earlier failure leaves unknown whether it took one); a call that
//       never left the client prints no UNCERTAIN line. Without --bytes the
//       record is "<mode> event <index>". With --bytes it is that many 'x'
//       bytes.
//       --timeout-ms and --attempts override LogEventOptions for a durable
//       write; omitted, the defaults (10000 ms, 3 attempts) stay.
//   --replay
//       acquires the story, replays its whole range, releases it, and prints
//       "<time> <client id> <index>" per returned event, then
//       REPLAY_STATUS <CL_...> and REPLAY_COUNT <n>.
//   --replay-info [--range-start <ns>] [--range-end <ns>]
//       acquires the story, calls ReplayStory(..., events, info) and then the
//       old vector overload ReplayStory(..., old_events) for the same range
//       (default [1, 2000000000000000000)), releases it, and prints one JSON
//       line with status, info_status, complete_through, holding_back (keeper
//       and reason name), events, info_returned_ns (the wall clock right after
//       the first call returned; 0 when it was not made), old_status and
//       old_events (each event as [time, client_id, index]).
//   --loop --stop-file <path> --release-file <path>
//       acquires the story and prints ACQUIRED <CL_...>, then logs an event
//       every --interval-ms (default 200) until <stop file> exists, odd calls
//       accepted and even calls durable, and prints one line per call:
//       "EVENT accepted|durable <CL_...> <time> <client id> <index> <wall ns>"
//       (time is 0 when the call failed; wall ns is the clock before the
//       call). Then it prints LOOP_STOPPED <calls>, holds the story until
//       <release file> exists, releases it and prints RELEASED. --timeout-ms
//       (default 1000) and --attempts (default 1) go into the durable calls'
//       LogEventOptions, so a durable call to a keeper that is down returns
//       after about timeout_ms.
//   --retry-file <path> --keeper-protocol <p> --keeper-ip <ip>
//       --keeper-port <port> --keeper-provider <id>
//       sends each "<time> <client id> <index>" line in the file again as
//       record_event_durable, with the same record the --write path used
//       ("durable event <index>") and the story id of the chronicle and story
//       names. Prints one "RETRY <CL_...> <time> <client id> <index>" line and
//       then RETRY_OK <ok> <total>. This is the client's retry of an event the
//       keeper already has: the public log_event API would assign a new index.
//   --direct-write --keeper-protocol <p> --keeper-ip <ip>
//       --keeper-port <port> --keeper-provider <id>
//       sends one record_event_durable with client id 1 and index 1 straight
//       to the keeper, without AcquireStory, and prints
//       "DIRECT <CL_...> <time> 1 1" and then DIRECT_MS <ms the RPC took>.
//   --send <n> --mode durable|accepted --client-id <id>
//       [--first-index <i>] [--event-time-offset <ms>] [--timeout-ms <ms>]
//       [--interval-ms <ms>] [--until-ns <wall ns>] [--delay-max-ms <ms>]
//       --keeper-protocol <p> --keeper-ip <ip> --keeper-port <port>
//       --keeper-provider <id>
//       sends <n> crafted events straight to one keeper, as record_event or
//       record_event_durable, without AcquireStory: client id <id>, indexes
//       from <i> (default 1), each stamped with the wall clock plus the signed
//       offset in milliseconds (default 0), the record "<mode> event <index>"
//       the --write path uses (so --retry-file can resend a durable one). The
//       client library cannot choose an event time, so this is how a test
//       sends a late or early event. Prints "SENT <CL_...> <time> <client id>
//       <index> <story id> <sent ns>" per event (sent ns is the wall clock
//       just before the RPC), then one SEND_CODE <CL_...> <count> per code.
//       No answer within --timeout-ms (default 5000, at most 600000) prints
//       NO_ANSWER for an accepted event and CL_ERR_DURABILITY_UNKNOWN for a
//       durable one. The offset is at most a day either way, and the indexes
//       stay in uint32. --interval-ms (0 to 60000, default 0) pauses after
//       each event; --until-ns (at most a day ahead) stops before the next
//       event once the wall clock reaches it, so <n> is then an upper bound;
//       --delay-max-ms (0 to 60000, default 0) waits a uniformly random time
//       up to that long between stamping an event and sending it, as a client
//       whose network or queue holds an event back would. --same-time <k>
//       (1 to 1000, default 1) stamps each run of <k> consecutive events with
//       the time taken for the first of them. --client-cycle <n> (1 to 1000,
//       default 1) gives event i the client id <id> + (i mod n), so with
//       --same-time a run of equal-time events spans several clients.
//   --tail --position-file <path> --max-events <n> [--stop-after <n>]
//       [--idle-secs <s>] [--stop-file <path>] [--poll-ms <ms>]
//       [--pause-before-save <k>] [--pause-after-save <k>]
//       acquires the story and calls TailStory(after, <n>) in a loop from the
//       position in <path> ("<time> <has id> <client id> <index>"; FromStart
//       when the file does not exist), with StoryTail's rules: it calls again
//       at once after a reply with events, or one whose next moved past the
//       position and is below frontier, and otherwise waits --poll-ms
//       (default 1000). It prints START <position> first and one line per
//       call: "CALL <wall ns> <returned ns> <CL_...> <events> <after> <next>
//       <frontier> <holding back>" (the wall clock before and after the call;
//       positions as <time>:<client id>:<index>, or
//       <time>:- with no identity; holding back as <keeper>|<reason> joined
//       by commas, or -). A successful reply that has events or moves the
//       position is a batch: "BATCH <seq> <events> <after> <next>" and one
//       "E <time> <client id> <index>" per event are written and flushed, then
//       next is saved to <path> (written beside it and renamed over it), then
//       "SAVED <seq> <next>" is printed; when stdout fails, the reader prints
//       OUTPUT_FAILED <seq> to stderr and exits without saving. A batch with
//       no SAVED line was not saved, or was saved and the process died before printing it: the
//       restarted reader's START tells which. --pause-before-save <k> sleeps
//       600 s between printing batch <k> and saving it, after printing
//       PAUSED <k>, so a script can kill the reader there; --pause-after-save
//       <k> does the same after SAVED <k>, before the next call, printing
//       PAUSED_SAVED <k>. The loop stops when <stop file> exists, after
//       <stop after> events (0: no limit), or after <idle secs> with no event
//       delivered (0: no limit), and prints END <reason> <events> <calls>
//       <errors>. A status other than
//       CL_SUCCESS or CL_ERR_RPC_CAPACITY counts as an error; the reader waits
//       one poll and calls again from the same position.
//   --fetch-watch --range-start <ns> --range-end <ns> --until-ns <wall ns>
//       [--interval-ms <ms>] --keeper-protocol <p> --keeper-ip <ip>
//       --keeper-port <port> --keeper-provider <id>
//       calls story_range_fetch for the story's [start, end) on one keeper
//       every --interval-ms (default 200, at most 60000; the last sleep ends
//       at <until>) until the wall clock reaches
//       <until> (at most a day ahead), and prints
//       "FETCH <sent ns> <answered ns> <events> <ids> <final_below> <known_W>
//       <frontier_state> <truncated>" per call: events counts confirmed and
//       unconfirmed ones (-1 when the keeper did not answer within 2 s), ids
//       lists them as "<time>:<client id>:<index>" joined by commas in byte
//       order ("-" for none), final_below and known_W are the reply's
//       fields, frontier_state is its name (none, claim, mode_off,
//       restart_gate), and truncated is 1 when the reply was cut at the
//       probe's cap of 1,000,000 events, else 0 (all four -1 when the keeper
//       did not answer). Then FETCH_DONE <calls>.
//
// Usage: durable_probe --config <client conf> --chronicle <name> --story <name>
//                      (--write <n> --mode durable|accepted [--bytes <n>] |
//                       --replay |
//                       --replay-info [--range-start <ns>] [--range-end <ns>] |
//                       --tail --position-file <path> --max-events <n> [--stop-after <n>]
//                       [--idle-secs <s>] [--stop-file <path>] [--poll-ms <ms>]
//                       [--pause-before-save <k>] [--pause-after-save <k>] |
//                       --loop --stop-file <path> --release-file <path>
//                       [--interval-ms <ms>] [--timeout-ms <ms>] [--attempts <n>] |
//                       (--retry-file <path> | --direct-write) --keeper-protocol <p>
//                       --keeper-ip <ip> --keeper-port <port> --keeper-provider <id>)
//        durable_probe --chronicle <name> --story <name>
//                      (--send <n> --mode durable|accepted --client-id <id> [--first-index <i>]
//                       [--event-time-offset <ms>] [--timeout-ms <ms>] [--interval-ms <ms>]
//                       [--until-ns <ns>] [--delay-max-ms <ms>] [--same-time <k>]
//                       [--client-cycle <n>] |
//                       --fetch-watch --range-start <ns> --range-end <ns> --until-ns <ns>
//                       [--interval-ms <ms>])
//                      --keeper-protocol <p> --keeper-ip <ip> --keeper-port <port> --keeper-provider <id>
//
// The client API does not return an event's index. This client is new and logs
// nothing else, and every call that returns CL_SUCCESS or a keeper's error took
// the next index, so the i-th call (from 1) carries index i. CL_ERR_INVALID_ARG
// returns before the index is taken, and CL_ERR_NO_KEEPERS before or after it,
// so the probe stops at the first call that returns either.

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <getopt.h>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include <thallium.hpp>

#include <ClientConfiguration.h>
#include <HotRangeResponse.h>
#include <EventPredicate.h>
#include <thallium/serialization/stl/tuple.hpp>
#include <TailPosition.h>
#include <chronolog_types.h>
#include <thallium/serialization/stl/string.hpp>
#include <ServiceId.h>
#include <StoryIdOf.h>
#include <chronolog_client.h>
#include <chrono_monitor.h>

namespace tl = thallium;

namespace
{

void usage(char const* name)
{
    std::cerr << "Usage: " << name
              << " --chronicle <name> --story <name>"
                 " (--config <client conf> --write <n> --mode durable|accepted [--bytes <n>]"
                 " [--timeout-ms <ms>] [--attempts <n>] |"
                 " --config <client conf> --replay |"
                 " --config <client conf> --replay-info [--range-start <ns>] [--range-end <ns>] |"
                 " --config <client conf> --tail --position-file <path> --max-events <n> [--stop-after <n>]"
                 " [--idle-secs <s>] [--stop-file <path>] [--poll-ms <ms>] [--pause-before-save <k>] "
                 "[--pause-after-save <k>] |"
                 " --config <client conf> --loop --stop-file <path> --release-file <path>"
                 " [--interval-ms <ms>] [--timeout-ms <ms>] [--attempts <n>] |"
                 " --retry-file <path> --keeper-protocol <p> --keeper-ip <ip>"
                 " --keeper-port <port> --keeper-provider <id>)\n       "
              << name
              << " --chronicle <name> --story <name>"
                 " (--send <n> --mode durable|accepted --client-id <id> [--first-index <i>]"
                 " [--event-time-offset <ms>] [--timeout-ms <ms>] [--interval-ms <ms>] [--until-ns <ns>]"
                 " [--delay-max-ms <ms>] [--same-time <k>] [--client-cycle <n>] |"
                 " --fetch-watch --range-start <ns> --range-end <ns> --until-ns <ns> [--interval-ms <ms>])"
                 " --keeper-protocol <p> --keeper-ip <ip> --keeper-port <port> --keeper-provider <id>"
              << std::endl;
}

uint64_t wall_clock_ns()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
}

// Whole-string decimal parses for the --send and --fetch-watch options: an
// empty value, trailing characters, a value out of [min, max] or one that
// does not fit the type is refused, so a typo cannot become another time.
bool parse_signed(char const* text, long long min, long long max, long long& out)
{
    if(text == nullptr || (*text != '-' && *text != '+' && (*text < '0' || *text > '9')))
    {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    long long const value = std::strtoll(text, &end, 10);
    if(errno != 0 || end == text || *end != '\0' || value < min || value > max)
    {
        return false;
    }
    out = value;
    return true;
}

// As parse_signed, with no sign accepted: strtoull would wrap "-1" to the
// largest value.
bool parse_unsigned(char const* text, unsigned long long max, unsigned long long& out)
{
    if(text == nullptr || *text < '0' || *text > '9')
    {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    unsigned long long const value = std::strtoull(text, &end, 10);
    if(errno != 0 || end == text || *end != '\0' || value > max)
    {
        return false;
    }
    out = value;
    return true;
}

// --event-time-offset and --until-ns stay within a day of the wall clock
constexpr long long kMaxOffsetMs = 24LL * 3600 * 1000;
constexpr unsigned long long kMaxAheadNs = 24ULL * 3600 * 1000000000ULL;

// --loop: logs events until stop_file exists, odd calls accepted and even
// calls durable, then holds the story until release_file exists. Returns the
// probe's exit code.
int write_loop(chronolog::StoryHandle& story_handle,
               chronolog::ClientId const& client_id,
               std::string const& stop_file,
               std::string const& release_file,
               long interval_ms,
               chronolog::LogEventOptions const& durable_options)
{
    chronolog::LogEventOptions accepted_options = durable_options;
    accepted_options.durability = chronolog::Durability::Accepted;
    long calls = 0;
    int exit_code = EXIT_SUCCESS;
    while(!std::filesystem::exists(stop_file))
    {
        ++calls;
        bool const durable = (calls % 2 == 0);
        std::string const mode = durable ? "durable" : "accepted";
        uint64_t const wall_ns = wall_clock_ns();
        uint64_t event_time = 0;
        int const code = story_handle.log_event(mode + " loop event " + std::to_string(calls),
                                                durable ? durable_options : accepted_options,
                                                event_time);
        std::cout << "EVENT " << mode << " " << chronolog::to_string_client(code) << " " << event_time << " "
                  << client_id << " " << calls << " " << wall_ns << std::endl;
        if(code == chronolog::CL_ERR_NO_KEEPERS || code == chronolog::CL_ERR_INVALID_ARG)
        {
            // later indexes would be unknown, as in the --write loop
            exit_code = EXIT_FAILURE;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
    }
    std::cout << "LOOP_STOPPED " << calls << std::endl;
    while(!std::filesystem::exists(release_file)) { std::this_thread::sleep_for(std::chrono::milliseconds(100)); }
    return exit_code;
}

// One record_event_durable to the keeper with a deadline of timeout_ms,
// through a plain thallium engine: these modes test the keeper, not the
// client library. No answer is CL_ERR_DURABILITY_UNKNOWN.
int send_durable(tl::remote_procedure& rpc,
                 tl::provider_handle const& keeper,
                 std::string const& chronicle,
                 std::string const& story,
                 chronolog::LogEvent const& event,
                 long timeout_ms)
{
    try
    {
        int code = rpc.on(keeper).timed(std::chrono::milliseconds(timeout_ms), chronicle, story, event);
        return code;
    }
    // tl::timeout does not derive from tl::exception
    catch(tl::timeout const&)
    {
        return chronolog::CL_ERR_DURABILITY_UNKNOWN;
    }
    catch(tl::exception const&)
    {
        return chronolog::CL_ERR_DURABILITY_UNKNOWN;
    }
}

// Resend the identities in `path` to one keeper. Each line is
// "<time> <client id> <index>". The record matches a --write durable event
// with that index, and the story id is the one the keeper checks the names
// against, so a keeper that still has the event answers CL_SUCCESS and does
// not store another copy.
int retry_identities(std::string const& path,
                     std::string const& chronicle,
                     std::string const& story,
                     std::string const& protocol,
                     std::string const& ip,
                     uint16_t port,
                     uint16_t provider)
{
    if(chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_probe_retry") == 1)
    {
        return EXIT_FAILURE;
    }

    std::ifstream in(path);
    if(!in)
    {
        std::cerr << "[DurableProbe] Cannot read identities in '" << path << "'" << std::endl;
        return EXIT_FAILURE;
    }

    tl::engine engine(protocol + "://" + ip, THALLIUM_CLIENT_MODE, true, 1);
    tl::remote_procedure rpc = engine.define("record_event_durable");
    tl::provider_handle keeper(engine.lookup(protocol + "://" + ip + ":" + std::to_string(port)), provider);

    chronolog::StoryId const story_id = chronolog::storyIdOf(chronicle, story);
    long ok = 0;
    long total = 0;
    std::string line;
    while(std::getline(in, line))
    {
        if(line.empty())
        {
            continue;
        }
        unsigned long long time = 0;
        unsigned long long client = 0;
        unsigned long index = 0;
        if(std::sscanf(line.c_str(), "%llu %llu %lu", &time, &client, &index) != 3)
        {
            std::cerr << "[DurableProbe] Bad identity line: " << line << std::endl;
            std::cout << "RETRY_OK " << ok << " " << total << std::endl;
            return EXIT_FAILURE;
        }
        ++total;
        chronolog::LogEvent event(story_id,
                                  static_cast<uint64_t>(time),
                                  static_cast<chronolog::ClientId>(client),
                                  static_cast<uint32_t>(index),
                                  "durable event " + std::to_string(index));
        int const keeper_code = send_durable(rpc, keeper, chronicle, story, event, 10000);
        if(keeper_code == chronolog::CL_SUCCESS)
        {
            ++ok;
        }
        std::cout << "RETRY " << chronolog::to_string_client(keeper_code) << " " << time << " " << client << " "
                  << index << std::endl;
    }
    std::cout << "RETRY_OK " << ok << " " << total << std::endl;
    return (total > 0 && ok == total) ? EXIT_SUCCESS : EXIT_FAILURE;
}

// One record_event_durable sent straight to a keeper, not through AcquireStory.
// Shutdown unregisters the keeper before it refuses new writes, so a client
// that asks the visor for the story no longer reaches the RPC that answers
// CL_ERR_DURABILITY_UNAVAILABLE.
int direct_write(std::string const& chronicle,
                 std::string const& story,
                 std::string const& protocol,
                 std::string const& ip,
                 uint16_t port,
                 uint16_t provider)
{
    if(chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_probe_direct") == 1)
    {
        return EXIT_FAILURE;
    }
    tl::engine engine(protocol + "://" + ip, THALLIUM_CLIENT_MODE, true, 1);
    tl::remote_procedure rpc = engine.define("record_event_durable");
    tl::provider_handle keeper(engine.lookup(protocol + "://" + ip + ":" + std::to_string(port)), provider);
    uint64_t const time = wall_clock_ns();
    chronolog::LogEvent event(chronolog::storyIdOf(chronicle, story), time, 1, 1, "direct event");
    auto const start = std::chrono::steady_clock::now();
    int const keeper_code = send_durable(rpc, keeper, chronicle, story, event, 2000);
    auto const took =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    std::cout << "DIRECT " << chronolog::to_string_client(keeper_code) << " " << time << " 1 1" << std::endl;
    std::cout << "DIRECT_MS " << took << std::endl;
    return EXIT_SUCCESS;
}

// --send: <count> crafted events straight to one keeper, each stamped with the
// wall clock plus offset_ms, the way a client whose clock or network is that
// far off would stamp it. The keeper's admission window judges the time. Each
// event waits a random 0 to delay_max_ms between its stamp and its send, and
// interval_ms after it; sending stops early once the wall clock reaches
// until_ns (0: no limit). Each run of same_time events shares the stamp of
// its first event, and event i goes out as client client_id + (i mod
// client_cycle).
int send_crafted(std::string const& chronicle,
                 std::string const& story,
                 std::string const& mode,
                 long count,
                 chronolog::ClientId client_id,
                 long first_index,
                 long offset_ms,
                 long timeout_ms,
                 long interval_ms,
                 uint64_t until_ns,
                 long delay_max_ms,
                 long same_time,
                 long client_cycle,
                 std::string const& protocol,
                 std::string const& ip,
                 uint16_t port,
                 uint16_t provider)
{
    if(chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_probe_send") == 1)
    {
        return EXIT_FAILURE;
    }
    tl::engine engine(protocol + "://" + ip, THALLIUM_CLIENT_MODE, true, 1);
    bool const durable = (mode == "durable");
    tl::remote_procedure rpc = engine.define(durable ? "record_event_durable" : "record_event");
    tl::provider_handle keeper(engine.lookup(protocol + "://" + ip + ":" + std::to_string(port)), provider);

    chronolog::StoryId const story_id = chronolog::storyIdOf(chronicle, story);
    int64_t const offset_ns = static_cast<int64_t>(offset_ms) * 1000000;
    std::map<std::string, long> codes;
    std::mt19937_64 random(std::random_device{}());
    std::uniform_int_distribution<long> delay(0, delay_max_ms);
    uint64_t time = 0;
    for(long i = 0; i < count; ++i)
    {
        if(until_ns != 0 && wall_clock_ns() >= until_ns)
        {
            break;
        }
        uint32_t const index = static_cast<uint32_t>(first_index + i);
        if(i % same_time == 0)
        {
            time = static_cast<uint64_t>(static_cast<int64_t>(wall_clock_ns()) + offset_ns);
        }
        chronolog::ClientId const sender = client_id + static_cast<chronolog::ClientId>(i % client_cycle);
        chronolog::LogEvent event(story_id, time, sender, index, mode + " event " + std::to_string(index));
        if(delay_max_ms > 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay(random)));
        }
        uint64_t const sent = wall_clock_ns();
        std::string code_name;
        if(durable)
        {
            int const code = send_durable(rpc, keeper, chronicle, story, event, timeout_ms);
            code_name = chronolog::to_string_client(code);
        }
        else
        {
            try
            {
                int const code = rpc.on(keeper).timed(std::chrono::milliseconds(timeout_ms), event);
                code_name = chronolog::to_string_client(code);
            }
            catch(tl::timeout const&)
            {
                code_name = "NO_ANSWER";
            }
            catch(tl::exception const&)
            {
                code_name = "NO_ANSWER";
            }
        }
        ++codes[code_name];
        std::cout << "SENT " << code_name << " " << time << " " << sender << " " << index << " " << story_id << " "
                  << sent << std::endl;
        if(interval_ms > 0 && i + 1 < count)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
        }
    }
    for(auto const& [code_name, n]: codes) { std::cout << "SEND_CODE " << code_name << " " << n << std::endl; }
    return EXIT_SUCCESS;
}

// --fetch-watch: polls one keeper's story_range_fetch for [range_start,
// range_end) until the wall clock reaches until_ns, so a script can tell when
// the keeper sealed the chunk holding the range. Request sealed chunks only.
int fetch_watch(std::string const& chronicle,
                std::string const& story,
                uint64_t range_start,
                uint64_t range_end,
                uint64_t until_ns,
                long interval_ms,
                std::string const& protocol,
                std::string const& ip,
                uint16_t port,
                uint16_t provider)
{
    if(chronolog::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_probe_fetch") == 1)
    {
        return EXIT_FAILURE;
    }
    tl::engine engine(protocol + "://" + ip, THALLIUM_CLIENT_MODE, true, 1);
    tl::remote_procedure rpc = engine.define("story_range_fetch");
    tl::provider_handle keeper(engine.lookup(protocol + "://" + ip + ":" + std::to_string(port)), provider);

    chronolog::StoryId const story_id = chronolog::storyIdOf(chronicle, story);
    uint64_t const max_events = 1000000;
    long calls = 0;
    while(wall_clock_ns() < until_ns)
    {
        ++calls;
        uint64_t const sent = wall_clock_ns();
        long events = -1;
        long long final_below = -1;
        long long known_w = -1;
        std::string frontier_state = "-1";
        int truncated = -1;
        std::vector<std::string> identities;
        try
        {
            chronolog::HotRangeResponse response = rpc.on(keeper).timed(std::chrono::milliseconds(2000),
                                                                        story_id,
                                                                        range_start,
                                                                        range_end,
                                                                        max_events,
                                                                        chronolog::TailPosition{},
                                                                        false,
                                                                        chronolog::EventPredicate{},
                                                                        uint64_t{2000});
            for(auto const* part: {&response.events, &response.unconfirmed_events})
            {
                for(auto const& event: *part)
                {
                    identities.push_back(std::to_string(event.time()) + ":" + std::to_string(event.getClientId()) +
                                         ":" + std::to_string(event.index()));
                }
            }
            events = static_cast<long>(identities.size());
            final_below = static_cast<long long>(response.final_below);
            known_w = static_cast<long long>(response.known_W);
            frontier_state = chronolog::frontierStateName(response.frontier_state);
            truncated = response.truncated ? 1 : 0;
        }
        catch(tl::timeout const&)
        {
            identities.clear();
        }
        catch(tl::exception const&)
        {
            identities.clear();
        }
        uint64_t const answered = wall_clock_ns();
        // the reply's identities in byte order, so a script can compare one
        // reply with the set it expects as a single string
        std::sort(identities.begin(), identities.end());
        std::string joined;
        for(auto const& identity: identities) { joined += (joined.empty() ? "" : ",") + identity; }
        std::cout << "FETCH " << sent << " " << answered << " " << events << " " << (joined.empty() ? "-" : joined)
                  << " " << final_below << " " << known_w << " " << frontier_state << " " << truncated << std::endl;
        // never sleep past until_ns
        uint64_t const now = wall_clock_ns();
        if(now >= until_ns)
        {
            break;
        }
        uint64_t const pause_ns = std::min<uint64_t>(static_cast<uint64_t>(interval_ms) * 1000000, until_ns - now);
        std::this_thread::sleep_for(std::chrono::nanoseconds(pause_ns));
    }
    std::cout << "FETCH_DONE " << calls << std::endl;
    return EXIT_SUCCESS;
}

std::string position_text(chronolog::TailPosition const& position)
{
    if(!position.has_id)
    {
        return std::to_string(position.time) + ":-";
    }
    return std::to_string(position.time) + ":" + std::to_string(position.client_id) + ":" +
           std::to_string(position.index);
}

// The saved position: "<time> <has id> <client id> <index>", four decimal
// fields and nothing else, each in its type's range. A missing file is
// FromStart; anything else that does not parse is an error.
bool load_position(std::string const& path, chronolog::TailPosition& position, bool& found)
{
    position = chronolog::TailPosition::FromStart();
    found = false;
    std::ifstream in(path);
    if(!in)
    {
        return !std::filesystem::exists(path);
    }
    std::vector<std::string> fields;
    std::string field;
    while(in >> field)
    {
        // parse_unsigned reads up to a NUL, so a field holding one would
        // parse as its prefix
        if(field.find('\0') != std::string::npos)
        {
            return false;
        }
        fields.push_back(field);
    }
    unsigned long long time = 0;
    unsigned long long has_id = 0;
    unsigned long long client = 0;
    unsigned long long index = 0;
    if(fields.size() != 4 || !parse_unsigned(fields[0].c_str(), UINT64_MAX, time) ||
       !parse_unsigned(fields[1].c_str(), 1, has_id) || !parse_unsigned(fields[2].c_str(), UINT64_MAX, client) ||
       !parse_unsigned(fields[3].c_str(), UINT32_MAX, index))
    {
        return false;
    }
    position.time = time;
    position.has_id = (has_id == 1);
    position.client_id = static_cast<chronolog::ClientId>(client);
    position.index = static_cast<chronolog::chrono_index>(index);
    found = true;
    return true;
}

// Write the position beside the file and rename it over the file, so a reader
// killed at any point leaves either the old position or the new one.
bool save_position(std::string const& path, chronolog::TailPosition const& position)
{
    std::string const temporary = path + ".tmp";
    {
        std::ofstream out(temporary, std::ios::trunc);
        out << position.time << " " << (position.has_id ? 1 : 0) << " " << position.client_id << " " << position.index
            << "\n";
        out.flush();
        if(!out)
        {
            return false;
        }
    }
    std::error_code error;
    std::filesystem::rename(temporary, path, error);
    return !error;
}

// --tail: TailStory in a loop from the saved position, with StoryTail's rules
// for when to call again, printing every call and every batch. TailStory is
// called directly rather than through StoryTail so each call's frontier and
// holding_back can be printed. A batch is printed and flushed before its
// position is saved, so a reader killed in between repeats it from the old
// position, and the script can see that it did.
int tail_reader(chronolog::Client& client,
                std::string const& chronicle,
                std::string const& story,
                std::string const& position_file,
                std::size_t max_events,
                long stop_after,
                long idle_secs,
                std::string const& stop_file,
                long poll_ms,
                long pause_before_save,
                long pause_after_save)
{
    chronolog::TailPosition position;
    bool found = false;
    if(!load_position(position_file, position, found))
    {
        std::cout << "START BAD_POSITION_FILE" << std::endl;
        return EXIT_FAILURE;
    }
    std::cout << "START " << position_text(position) << " " << (found ? "file" : "from_start") << std::endl;

    auto const poll = std::chrono::milliseconds(poll_ms);
    auto last_progress = std::chrono::steady_clock::now();
    long delivered = 0;
    long calls = 0;
    long errors = 0;
    long batches = 0;
    std::string reason;
    for(;;)
    {
        if(!stop_file.empty() && std::filesystem::exists(stop_file))
        {
            reason = "stop_file";
            break;
        }
        if(stop_after > 0 && delivered >= stop_after)
        {
            reason = "count";
            break;
        }
        if(idle_secs > 0 && std::chrono::steady_clock::now() - last_progress >= std::chrono::seconds(idle_secs))
        {
            reason = "idle";
            break;
        }

        std::vector<chronolog::Event> batch;
        chronolog::TailInfo info;
        uint64_t const wall_ns = wall_clock_ns();
        int const status = client.TailStory(chronicle, story, position, max_events, batch, info);
        uint64_t const returned_ns = wall_clock_ns();
        ++calls;
        std::string holding_back;
        for(auto const& held: info.holding_back)
        {
            holding_back += (holding_back.empty() ? "" : ",") + held.keeper + "|" +
                            chronolog::holdingBackReasonName(held.reason);
        }
        std::cout << "CALL " << wall_ns << " " << returned_ns << " " << chronolog::to_string_client(status) << " "
                  << batch.size() << " " << position_text(position) << " " << position_text(info.next) << " "
                  << info.frontier << " " << (holding_back.empty() ? "-" : holding_back) << std::endl;
        if(status != chronolog::CL_SUCCESS)
        {
            if(status != chronolog::CL_ERR_RPC_CAPACITY)
            {
                ++errors;
            }
            std::this_thread::sleep_for(poll);
            continue;
        }

        bool const moved = chronolog::compareEventOrder(chronolog::eventOrderPoint(info.next),
                                                        chronolog::eventOrderPoint(position)) > 0;
        if(!batch.empty() || moved)
        {
            ++batches;
            std::string out = "BATCH " + std::to_string(batches) + " " + std::to_string(batch.size()) + " " +
                              position_text(position) + " " + position_text(info.next) + "\n";
            for(auto const& event: batch)
            {
                out += "E " + std::to_string(event.time()) + " " + std::to_string(event.client_id()) + " " +
                       std::to_string(event.index()) + "\n";
            }
            std::cout << out << std::flush;
            if(!std::cout)
            {
                // the batch may not have reached the script: saving its next
                // would skip it on a restart
                std::cerr << "OUTPUT_FAILED " << batches << std::endl;
                return EXIT_FAILURE;
            }
            if(batches == pause_before_save)
            {
                std::cout << "PAUSED " << batches << std::endl;
                std::this_thread::sleep_for(std::chrono::seconds(600));
            }
            if(!save_position(position_file, info.next))
            {
                std::cout << "SAVE_FAILED " << batches << std::endl;
                return EXIT_FAILURE;
            }
            std::cout << "SAVED " << batches << " " << position_text(info.next) << std::endl;
            if(batches == pause_after_save)
            {
                std::cout << "PAUSED_SAVED " << batches << std::endl;
                std::this_thread::sleep_for(std::chrono::seconds(600));
            }
            position = info.next;
            delivered += static_cast<long>(batch.size());
            if(!batch.empty())
            {
                last_progress = std::chrono::steady_clock::now();
                continue;
            }
        }
        if(moved && info.next.time < info.frontier)
        {
            continue;
        }
        std::this_thread::sleep_for(poll);
    }
    std::cout << "END " << reason << " " << delivered << " " << calls << " " << errors << std::endl;
    return EXIT_SUCCESS;
}

std::string json_escape(std::string const& text)
{
    std::string out;
    out.reserve(text.size());
    for(unsigned char const ch: text)
    {
        switch(ch)
        {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\b':
                out += "\\b";
                break;
            case '\f':
                out += "\\f";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if(ch < 0x20)
                {
                    char buf[7];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(ch));
                    out += buf;
                }
                else
                {
                    out.push_back(static_cast<char>(ch));
                }
                break;
        }
    }
    return out;
}

void append_event_identities_json(std::string& out, std::vector<chronolog::Event> const& events)
{
    out.push_back('[');
    for(std::size_t i = 0; i < events.size(); ++i)
    {
        if(i > 0)
        {
            out.push_back(',');
        }
        out.push_back('[');
        out += std::to_string(events[i].time());
        out.push_back(',');
        out += std::to_string(events[i].client_id());
        out.push_back(',');
        out += std::to_string(events[i].index());
        out.push_back(']');
    }
    out.push_back(']');
}

void print_replay_info_json(int status,
                            chronolog::ReplayInfo const& info,
                            std::vector<chronolog::Event> const& info_events,
                            uint64_t info_returned_ns,
                            int old_status,
                            std::vector<chronolog::Event> const& old_events)
{
    std::string out;
    out.reserve(256 + (info_events.size() + old_events.size()) * 32);
    out += "{\"status\":\"";
    out += json_escape(chronolog::to_string_client(status));
    out += "\",\"info_status\":\"";
    out += json_escape(chronolog::to_string_client(info.status));
    out += "\",\"complete_through\":";
    out += std::to_string(info.complete_through);
    out += ",\"holding_back\":[";
    for(std::size_t i = 0; i < info.holding_back.size(); ++i)
    {
        if(i > 0)
        {
            out.push_back(',');
        }
        out += "{\"keeper\":\"";
        out += json_escape(info.holding_back[i].keeper);
        out += "\",\"reason\":\"";
        out += json_escape(chronolog::holdingBackReasonName(info.holding_back[i].reason));
        out += "\"}";
    }
    out += "],\"events\":";
    append_event_identities_json(out, info_events);
    out += ",\"info_returned_ns\":";
    out += std::to_string(info_returned_ns);
    out += ",\"old_status\":\"";
    out += json_escape(chronolog::to_string_client(old_status));
    out += "\",\"old_events\":";
    append_event_identities_json(out, old_events);
    out += "}\n";
    std::cout << out << std::flush;
}

} // namespace

int main(int argc, char** argv)
{
    std::string conf_file_path;
    std::string chronicle_name;
    std::string story_name;
    std::string mode;
    std::string stop_file;
    std::string release_file;
    std::string retry_file;
    std::string keeper_protocol;
    std::string keeper_ip;
    long write_count = -1;
    long payload_bytes = 0;
    long interval_ms = 200;
    long timeout_ms = 1000;
    long attempts = 1;
    long keeper_port = -1;
    long keeper_provider = -1;
    bool replay = false;
    bool replay_info = false;
    bool loop = false;
    bool direct = false;
    bool timeout_given = false;
    bool attempts_given = false;
    bool interval_given = false;
    long send_count = -1;
    long long send_client_id = -1;
    long first_index = 1;
    long offset_ms = 0;
    bool bad_number = false;
    // --interval-ms and --timeout-ms parsed whole; only --send and
    // --fetch-watch refuse a malformed value, the older modes keep strtol's
    bool bad_interval = false;
    bool bad_timeout = false;
    long long parsed = 0;
    unsigned long long parsed_u = 0;
    bool watch = false;
    unsigned long long range_start = 0;
    unsigned long long range_end = 0;
    bool range_start_given = false;
    bool range_end_given = false;
    unsigned long long until_ns = 0;
    bool until_given = false;
    long delay_max_ms = 0;
    bool delay_given = false;
    long same_time = 1;
    bool same_time_given = false;
    long client_cycle = 1;
    bool client_cycle_given = false;
    bool tail = false;
    std::string position_file;
    long tail_max_events = 0;
    long stop_after = 0;
    long idle_secs = 0;
    long poll_ms = 1000;
    long pause_before_save = 0;
    long pause_after_save = 0;
    bool tail_option_given = false;

    struct option long_options[] = {{"config", required_argument, nullptr, 'c'},
                                    {"chronicle", required_argument, nullptr, 'r'},
                                    {"story", required_argument, nullptr, 's'},
                                    {"write", required_argument, nullptr, 'w'},
                                    {"mode", required_argument, nullptr, 'm'},
                                    {"replay", no_argument, nullptr, 'p'},
                                    {"loop", no_argument, nullptr, 'l'},
                                    {"stop-file", required_argument, nullptr, 'S'},
                                    {"release-file", required_argument, nullptr, 'R'},
                                    {"interval-ms", required_argument, nullptr, 'i'},
                                    {"timeout-ms", required_argument, nullptr, 't'},
                                    {"attempts", required_argument, nullptr, 'a'},
                                    {"bytes", required_argument, nullptr, 'b'},
                                    {"retry-file", required_argument, nullptr, 'f'},
                                    {"keeper-protocol", required_argument, nullptr, 'P'},
                                    {"keeper-ip", required_argument, nullptr, 'I'},
                                    {"keeper-port", required_argument, nullptr, 'K'},
                                    {"keeper-provider", required_argument, nullptr, 'V'},
                                    {"direct-write", no_argument, nullptr, 'd'},
                                    {"send", required_argument, nullptr, 1001},
                                    {"client-id", required_argument, nullptr, 1002},
                                    {"first-index", required_argument, nullptr, 1003},
                                    {"event-time-offset", required_argument, nullptr, 1004},
                                    {"fetch-watch", no_argument, nullptr, 1005},
                                    {"range-start", required_argument, nullptr, 1006},
                                    {"range-end", required_argument, nullptr, 1007},
                                    {"until-ns", required_argument, nullptr, 1008},
                                    {"delay-max-ms", required_argument, nullptr, 1009},
                                    {"replay-info", no_argument, nullptr, 1010},
                                    {"tail", no_argument, nullptr, 1011},
                                    {"position-file", required_argument, nullptr, 1012},
                                    {"max-events", required_argument, nullptr, 1013},
                                    {"stop-after", required_argument, nullptr, 1014},
                                    {"idle-secs", required_argument, nullptr, 1015},
                                    {"poll-ms", required_argument, nullptr, 1016},
                                    {"pause-before-save", required_argument, nullptr, 1017},
                                    {"same-time", required_argument, nullptr, 1018},
                                    {"pause-after-save", required_argument, nullptr, 1019},
                                    {"client-cycle", required_argument, nullptr, 1020},
                                    {nullptr, 0, nullptr, 0}};
    int opt;
    while((opt = getopt_long(argc, argv, "c:", long_options, nullptr)) != -1)
    {
        switch(opt)
        {
            case 'c':
                conf_file_path = optarg;
                break;
            case 'r':
                chronicle_name = optarg;
                break;
            case 's':
                story_name = optarg;
                break;
            case 'w':
                write_count = std::strtol(optarg, nullptr, 10);
                break;
            case 'm':
                mode = optarg;
                break;
            case 'p':
                replay = true;
                break;
            case 'l':
                loop = true;
                break;
            case 'S':
                stop_file = optarg;
                break;
            case 'R':
                release_file = optarg;
                break;
            case 'i':
                interval_ms = std::strtol(optarg, nullptr, 10);
                bad_interval = !parse_signed(optarg, 0, 60000, parsed);
                interval_given = true;
                break;
            case 't':
                timeout_ms = std::strtol(optarg, nullptr, 10);
                bad_timeout = !parse_signed(optarg, 1, 600000, parsed);
                timeout_given = true;
                break;
            case 'a':
                attempts = std::strtol(optarg, nullptr, 10);
                attempts_given = true;
                break;
            case 'b':
                payload_bytes = std::strtol(optarg, nullptr, 10);
                break;
            case 'f':
                retry_file = optarg;
                break;
            case 'P':
                keeper_protocol = optarg;
                break;
            case 'I':
                keeper_ip = optarg;
                break;
            case 'K':
                keeper_port = std::strtol(optarg, nullptr, 10);
                break;
            case 'V':
                keeper_provider = std::strtol(optarg, nullptr, 10);
                break;
            case 'd':
                direct = true;
                break;
            case 1001:
                bad_number |= !parse_signed(optarg, 0, 1000000, parsed);
                send_count = static_cast<long>(parsed);
                break;
            case 1002:
                bad_number |= !parse_signed(optarg, 0, INT64_MAX, parsed);
                send_client_id = parsed;
                break;
            case 1003:
                bad_number |= !parse_signed(optarg, 0, UINT32_MAX, parsed);
                first_index = static_cast<long>(parsed);
                break;
            case 1004:
                bad_number |= !parse_signed(optarg, -kMaxOffsetMs, kMaxOffsetMs, parsed);
                offset_ms = static_cast<long>(parsed);
                break;
            case 1005:
                watch = true;
                break;
            case 1006:
                bad_number |= !parse_unsigned(optarg, UINT64_MAX, parsed_u);
                range_start = parsed_u;
                range_start_given = true;
                break;
            case 1007:
                bad_number |= !parse_unsigned(optarg, UINT64_MAX, parsed_u);
                range_end = parsed_u;
                range_end_given = true;
                break;
            case 1008:
                bad_number |= !parse_unsigned(optarg, UINT64_MAX, parsed_u);
                until_ns = parsed_u;
                until_given = true;
                break;
            case 1009:
                bad_number |= !parse_signed(optarg, 0, 60000, parsed);
                delay_max_ms = static_cast<long>(parsed);
                delay_given = true;
                break;
            case 1010:
                replay_info = true;
                break;
            case 1011:
                tail = true;
                break;
            case 1012:
                position_file = optarg;
                tail_option_given = true;
                break;
            case 1013:
                bad_number |= !parse_signed(optarg, 1, 262144, parsed);
                tail_max_events = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1014:
                bad_number |= !parse_signed(optarg, 0, 100000000, parsed);
                stop_after = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1015:
                bad_number |= !parse_signed(optarg, 0, 86400, parsed);
                idle_secs = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1016:
                bad_number |= !parse_signed(optarg, 1, 60000, parsed);
                poll_ms = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1017:
                bad_number |= !parse_signed(optarg, 1, 1000000, parsed);
                pause_before_save = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1019:
                bad_number |= !parse_signed(optarg, 1, 1000000, parsed);
                pause_after_save = static_cast<long>(parsed);
                tail_option_given = true;
                break;
            case 1020:
                bad_number |= !parse_signed(optarg, 1, 1000, parsed);
                client_cycle = static_cast<long>(parsed);
                client_cycle_given = true;
                break;
            case 1018:
                bad_number |= !parse_signed(optarg, 1, 1000, parsed);
                same_time = static_cast<long>(parsed);
                same_time_given = true;
                break;
            default:
                usage(argv[0]);
                return EXIT_FAILURE;
        }
    }
    bool const write = (write_count >= 0);
    bool const retry = !retry_file.empty();
    bool const send = (send_count >= 0);
    bool const keeper_given = !keeper_protocol.empty() && !keeper_ip.empty() && keeper_port > 0 &&
                              keeper_port <= 65535 && keeper_provider >= 0 && keeper_provider <= 65535;
    unsigned long long const replay_info_start = range_start_given ? range_start : 1ULL;
    unsigned long long const replay_info_end = range_end_given ? range_end : 2000000000000000000ULL;
    if(chronicle_name.empty() || story_name.empty() ||
       (int(write) + int(replay) + int(replay_info) + int(loop) + int(retry) + int(direct) + int(send) + int(watch) +
        int(tail)) != 1 ||
       (write && ((mode != "durable" && mode != "accepted") || payload_bytes < 0)) ||
       (loop && (stop_file.empty() || release_file.empty() || interval_ms < 0 || timeout_ms <= 0 || attempts <= 0)) ||
       bad_number ||
       (send && ((mode != "durable" && mode != "accepted") || send_client_id < 0 || bad_timeout || bad_interval ||
                 (until_given && (until_ns == 0 || until_ns > wall_clock_ns() + kMaxAheadNs)) ||
                 static_cast<unsigned long long>(first_index) + static_cast<unsigned long long>(send_count) >
                         static_cast<unsigned long long>(UINT32_MAX) + 1)) ||
       (delay_given && !send) || (same_time_given && !send) || (client_cycle_given && !send) ||
       (tail && (position_file.empty() || tail_max_events <= 0 || conf_file_path.empty())) ||
       (tail_option_given && !tail) || (replay_info && replay_info_end <= replay_info_start) ||
       (watch &&
        (range_end <= range_start || until_ns == 0 || until_ns > wall_clock_ns() + kMaxAheadNs || bad_interval)) ||
       ((retry || direct || send || watch) && !keeper_given))
    {
        usage(argv[0]);
        return EXIT_FAILURE;
    }
    if(send)
    {
        return send_crafted(chronicle_name,
                            story_name,
                            mode,
                            send_count,
                            static_cast<chronolog::ClientId>(send_client_id),
                            first_index,
                            offset_ms,
                            timeout_given ? timeout_ms : 5000,
                            interval_given ? interval_ms : 0,
                            until_given ? until_ns : 0,
                            delay_max_ms,
                            same_time,
                            client_cycle,
                            keeper_protocol,
                            keeper_ip,
                            static_cast<uint16_t>(keeper_port),
                            static_cast<uint16_t>(keeper_provider));
    }
    if(watch)
    {
        return fetch_watch(chronicle_name,
                           story_name,
                           range_start,
                           range_end,
                           until_ns,
                           interval_given ? interval_ms : 200,
                           keeper_protocol,
                           keeper_ip,
                           static_cast<uint16_t>(keeper_port),
                           static_cast<uint16_t>(keeper_provider));
    }
    if(retry || direct)
    {
        if(retry)
        {
            return retry_identities(retry_file,
                                    chronicle_name,
                                    story_name,
                                    keeper_protocol,
                                    keeper_ip,
                                    static_cast<uint16_t>(keeper_port),
                                    static_cast<uint16_t>(keeper_provider));
        }
        return direct_write(chronicle_name,
                            story_name,
                            keeper_protocol,
                            keeper_ip,
                            static_cast<uint16_t>(keeper_port),
                            static_cast<uint16_t>(keeper_provider));
    }

    chronolog::ClientConfiguration confManager;
    if(!conf_file_path.empty() && !confManager.load_from_file(conf_file_path))
    {
        std::cerr << "[DurableProbe] Failed to load configuration file '" << conf_file_path << "'" << std::endl;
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

    chronolog::ClientPortalServiceConf portalConf;
    portalConf.PROTO_CONF = confManager.PORTAL_CONF.PROTO_CONF;
    portalConf.IP = confManager.PORTAL_CONF.IP;
    portalConf.PORT = confManager.PORTAL_CONF.PORT;
    portalConf.PROVIDER_ID = confManager.PORTAL_CONF.PROVIDER_ID;

    chronolog::ClientQueryServiceConf queryConf;
    queryConf.PROTO_CONF = confManager.QUERY_CONF.PROTO_CONF;
    queryConf.IP = confManager.QUERY_CONF.IP;
    queryConf.PORT = confManager.QUERY_CONF.PORT;
    queryConf.PROVIDER_ID = confManager.QUERY_CONF.PROVIDER_ID;

    std::string const status_key = replay ? "REPLAY_STATUS " : "WRITE_STATUS ";
    chronolog::Client client(portalConf, queryConf);
    int ret = client.Connect();
    if(ret != chronolog::CL_SUCCESS)
    {
        if(replay_info)
        {
            chronolog::ReplayInfo failed_info;
            failed_info.status = ret;
            print_replay_info_json(ret, failed_info, {}, 0, ret, {});
        }
        else
        {
            std::cout << status_key << chronolog::to_string_client(ret) << std::endl;
        }
        return EXIT_FAILURE;
    }

    // the chronicle may exist from an earlier run; a replay of a story that
    // arrived from a WAL still needs the chronicle to exist
    client.CreateChronicle(chronicle_name);
    auto acquire_result = client.AcquireStory(chronicle_name, story_name);
    if(loop)
    {
        std::cout << "ACQUIRED " << chronolog::to_string_client(acquire_result.first) << std::endl;
    }
    if(acquire_result.first != chronolog::CL_SUCCESS)
    {
        if(replay_info)
        {
            chronolog::ReplayInfo failed_info;
            failed_info.status = acquire_result.first;
            print_replay_info_json(acquire_result.first, failed_info, {}, 0, acquire_result.first, {});
        }
        else
        {
            std::cout << status_key << chronolog::to_string_client(acquire_result.first) << std::endl;
        }
        client.Disconnect();
        return EXIT_FAILURE;
    }

    if(loop)
    {
        chronolog::LogEventOptions durable_options;
        durable_options.durability = chronolog::Durability::Durable;
        durable_options.timeout_ms = static_cast<uint32_t>(timeout_ms);
        durable_options.attempts = static_cast<uint32_t>(attempts);
        int const exit_code = write_loop(*acquire_result.second,
                                         client.client_id(),
                                         stop_file,
                                         release_file,
                                         interval_ms,
                                         durable_options);
        client.ReleaseStory(chronicle_name, story_name);
        client.Disconnect();
        std::cout << "RELEASED" << std::endl;
        return exit_code;
    }

    if(replay)
    {
        std::vector<chronolog::Event> events;
        ret = client.ReplayStory(chronicle_name, story_name, 1, 2000000000000000000ULL, events);
        for(auto const& event: events)
        {
            std::cout << event.time() << " " << event.client_id() << " " << event.index() << std::endl;
        }
        std::cout << "REPLAY_STATUS " << chronolog::to_string_client(ret) << std::endl;
        std::cout << "REPLAY_COUNT " << events.size() << std::endl;
        client.ReleaseStory(chronicle_name, story_name);
        client.Disconnect();
        return (ret == chronolog::CL_SUCCESS) ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    if(tail)
    {
        int const exit_code = tail_reader(client,
                                          chronicle_name,
                                          story_name,
                                          position_file,
                                          static_cast<std::size_t>(tail_max_events),
                                          stop_after,
                                          idle_secs,
                                          stop_file,
                                          poll_ms,
                                          pause_before_save,
                                          pause_after_save);
        client.ReleaseStory(chronicle_name, story_name);
        client.Disconnect();
        return exit_code;
    }

    if(replay_info)
    {
        std::vector<chronolog::Event> info_events;
        chronolog::ReplayInfo info;
        ret = client.ReplayStory(chronicle_name, story_name, replay_info_start, replay_info_end, info_events, info);
        uint64_t const info_returned_ns = wall_clock_ns();
        std::vector<chronolog::Event> old_events;
        int const old_ret =
                client.ReplayStory(chronicle_name, story_name, replay_info_start, replay_info_end, old_events);
        print_replay_info_json(ret, info, info_events, info_returned_ns, old_ret, old_events);
        client.ReleaseStory(chronicle_name, story_name);
        client.Disconnect();
        return (ret == chronolog::CL_SUCCESS && old_ret == chronolog::CL_SUCCESS) ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    chronolog::LogEventOptions options;
    options.durability = (mode == "durable") ? chronolog::Durability::Durable : chronolog::Durability::Accepted;
    if(timeout_given)
    {
        options.timeout_ms = static_cast<uint32_t>(timeout_ms);
    }
    if(attempts_given)
    {
        options.attempts = static_cast<uint32_t>(attempts);
    }
    chronolog::ClientId const client_id = client.client_id();
    std::map<int, long> codes;
    long acked = 0;
    bool stopped_early = false;
    std::string const wide(static_cast<std::size_t>(payload_bytes), 'x');
    // The client's event index, which an UNCERTAIN line names. A durable
    // log_event does not return it, so it is counted: the client takes the
    // next index (from 1) for each call that got a timestamp. A failure that
    // does not tell whether the call got one makes the count unknown.
    uint64_t next_index = 1;
    bool index_known = true;
    for(long i = 1; i <= write_count; ++i)
    {
        uint64_t event_time = 0;
        std::string const record = (payload_bytes > 0) ? wide : mode + " event " + std::to_string(i);
        int code = chronolog::CL_ERR_UNKNOWN;
        bool uncertain = false;
        bool event_index_known = false;
        uint64_t event_index = 0;
        if(options.durability == chronolog::Durability::Durable)
        {
            // the client returns the time with an error only when the event
            // may have reached a keeper (CL_ERR_DURABILITY_UNKNOWN)
            code = acquire_result.second->log_event(record, options, event_time);
            uncertain = (code != chronolog::CL_SUCCESS && event_time != 0);
            if(event_time != 0 || code == chronolog::CL_ERR_EVENT_TOO_LATE || code == chronolog::CL_ERR_EVENT_TOO_EARLY)
            {
                // the event was stamped: sent, or refused by the keeper
                event_index_known = index_known;
                event_index = next_index++;
            }
            else if(code != chronolog::CL_ERR_NOT_ACQUIRED)
            {
                // CL_ERR_NOT_ACQUIRED returns before the timestamp; other
                // codes (deadline, capacity, ...) come before or after it
                index_known = false;
            }
        }
        else
        {
            // the same path as log_event(record, options, event_time) for
            // Accepted, with the outcome that tells a write that never left
            // the client from one that may be stored
            chronolog::AppendResult const result = acquire_result.second->append_event(record);
            code = result.status;
            event_time = result.timestamp;
            uncertain = (result.outcome == chronolog::AppendOutcome::Unconfirmed);
            // every result after the timestamp carries it and the index
            event_index_known = (result.timestamp != 0);
            event_index = result.event_index;
        }
        ++codes[code];
        if(code == chronolog::CL_SUCCESS)
        {
            ++acked;
            std::cout << event_time << " " << client_id << " " << i << std::endl;
        }
        else if(code == chronolog::CL_ERR_NO_KEEPERS || code == chronolog::CL_ERR_INVALID_ARG)
        {
            // CL_ERR_INVALID_ARG returns before the client takes an index, and
            // CL_ERR_NO_KEEPERS before it (no keepers for the story) or after it
            // (no keeper chosen): later indexes would be unknown
            stopped_early = true;
            break;
        }
        else
        {
            std::cout << "NOT_ACKED " << chronolog::to_string_client(code) << " " << client_id << " " << i << std::endl;
            if(uncertain)
            {
                std::cout << "UNCERTAIN " << chronolog::to_string_client(code) << " " << event_time << " " << client_id
                          << " " << (event_index_known ? std::to_string(event_index) : std::string("-")) << std::endl;
            }
        }
    }
    std::cout << "LAST_ACK_NS " << wall_clock_ns() << std::endl;

    client.ReleaseStory(chronicle_name, story_name);
    client.Disconnect();
    std::cout << "WRITE_ACKED " << acked << " " << write_count << std::endl;
    for(auto const& [code, count]: codes)
    {
        std::cout << "WRITE_CODE " << chronolog::to_string_client(code) << " " << count << std::endl;
    }
    std::cout << status_key << (stopped_early ? "STOPPED_EARLY" : "DONE") << std::endl;
    return (!stopped_early && acked == write_count) ? EXIT_SUCCESS : EXIT_FAILURE;
}
