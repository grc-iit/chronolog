#include "ClaimCommand.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <map>
#include <thread>

#include <fcntl.h>
#include <json-c/json.h>
#include <margo.h>
#include <poll.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cereal/types/string.hpp>
#include <private/RpcBulkSerialization.h>

#include "ClientLoginName.h"
#include "chrono_monitor.h"

namespace chronolog
{
template <typename Archive>
void serialize(Archive& ar, TaskResult& result)
{
    ar(result.answer, result.status, result.task, result.request_id, result.reason, result.now, result.record_missing);
    for(auto* claim: {&result.claim, &result.previous})
        if(task_claim_detail::serializePresence(ar, *claim))
            ar(**claim);
    task_claim_detail::serializeResult(ar, result.outcome_record);
}
} // namespace chronolog

namespace chronolog::claim_cli
{
namespace
{
using namespace std::chrono_literals;
using Json = std::unique_ptr<json_object, decltype(&json_object_put)>;
using Values = std::map<std::string_view, std::string_view>;

constexpr uint64_t nsPerSecond = 1000000000;
constexpr auto confirmMargin = 30s;
constexpr auto confirmFirst = 30s;
constexpr auto confirmLongest = 300s;
constexpr auto connectLongest = 60s;
constexpr auto connectPause = 1s;
constexpr char hex[] = "0123456789abcdef";
constexpr char help[] =
        "Usage: chronolog-claim COMMAND [options]\n"
        "Manage task claims.\n"
        "\n"
        "Common options\n"
        "  --config FILE          Client configuration (or CHRONOLOG_CLIENT_CONF)\n"
        "  --chronicle NAME       Chronicle (or CHRONOLOG_CHRONICLE)\n"
        "  --task NAME            Task name, or use --type and optional --param K=V and --step K=S\n"
        "  --json                 Print one JSON object\n"
        "  Use --OPTION=VALUE for values beginning with --.\n"
        "\n"
        "Commands\n"
        "  start     [--seconds S] [--holder NAME] [--note TEXT] [--request-id ID]\n"
        "            [--after N] [--no-lookup]\n"
        "  confirm   --number N --until NS [--seconds S]\n"
        "  extend    --number N [--seconds S] [--note TEXT]\n"
        "  finish    --number N --outcome done|failed [--result CHRONICLE/STORY/TIME/CLIENT/INDEX]\n"
        "            [--text TEXT] [--error-type TYPE]\n"
        "  release   --number N\n"
        "  take-over --number N [--seconds S] [--holder NAME] [--note TEXT] [--request-id ID]\n"
        "  free      --number N [--holder NAME] [--note TEXT] [--request-id ID]\n"
        "  list      [--prefix PREFIX] [--state STATE] [--after NAME] [--limit N]\n"
        "  run       --number N --until NS [--seconds S] [--check-every S] [--kill-after S]\n"
        "            [--text TEXT] -- COMMAND [ARGUMENT...]\n"
        "            Confirms the task claim, runs the command and finishes the task: done for\n"
        "            exit code 0, failed otherwise. Asks every --check-every seconds (60) whether\n"
        "            the task claim was lost. Then the command gets SIGTERM and, after\n"
        "            --kill-after seconds (30), SIGKILL. A task that someone finishes with this\n"
        "            number meanwhile is not lost: the outcome of the command replaces that one.\n"
        "            --check-every and --kill-after can be at most 86400 seconds (24 hours).\n"
        "            --json cannot be used.\n"
        "\n"
        "Times for --until are nanoseconds since the epoch. Percent-encode slashes and percent signs\n"
        "inside result parts. The default duration is 600 seconds and the default holder is login@host.\n"
        "extend, finish, release and free print ok when they were carried out, list only with --json.\n"
        "With --json, number is there only with the answer start; other task claims are in claim.\n"
        "Exit codes: 0 proceed or success, 1 wrong use or refused, 3 held, done, failed before or lost,\n"
        "            4 unknown.\n"
        "run returns the exit code of the command, or 128 plus its signal, or 115 wrong use, 116 not\n"
        "started because refused, 117 not started because unknown, 118 stopped because the task claim\n"
        "was lost, 119 stopped because its time ended without an answer.\n";

std::string environment(char const* name)
{
    auto value = std::getenv(name);
    return value ? value : "";
}

[[noreturn]] void invalid(std::string_view option) { throw UsageError("Invalid value for " + std::string(option)); }

template <typename Number>
Number decimal(std::string_view value, std::string_view option, Number minimum = 0)
{
    Number number = 0;
    auto const end = value.data() + value.size();
    auto const parsed = std::from_chars(value.data(), end, number);
    if(parsed.ec != std::errc{} || parsed.ptr != end || number < minimum)
        invalid(option);
    return number;
}

std::string_view takePart(std::string_view& input, char separator, std::string_view option)
{
    auto const pos = input.find(separator);
    if(pos == input.npos)
        invalid(option);
    auto const part = input.substr(0, pos);
    input.remove_prefix(pos + 1);
    return part;
}

std::string decodeResultPart(std::string_view input)
{
    std::string decoded;
    for(size_t i = 0; i < input.size(); ++i)
    {
        if(input[i] != '%')
        {
            decoded += input[i];
            continue;
        }
        unsigned byte = 0;
        auto const bytes = input.substr(i + 1, 2);
        auto const end = bytes.data() + bytes.size();
        if(bytes.size() != 2)
            invalid("--result");
        auto const parsed = std::from_chars(bytes.data(), end, byte, 16);
        if(parsed.ec != std::errc{} || parsed.ptr != end)
            invalid("--result");
        decoded += static_cast<char>(byte);
        i += 2;
    }
    return decoded;
}

EventId parseResult(std::string_view input)
{
    constexpr std::string_view option = "--result";
    EventId result;
    result.chronicle = decodeResultPart(takePart(input, '/', option));
    result.story = decodeResultPart(takePart(input, '/', option));
    result.time = decimal<uint64_t>(decodeResultPart(takePart(input, '/', option)), option, 1);
    result.client_id = decimal<uint64_t>(decodeResultPart(takePart(input, '/', option)), option);
    result.index = decimal<uint32_t>(decodeResultPart(input), option);
    EventFields fields;
    fields.links.push_back({"result", result});
    if(checkEventFields(fields) != CL_SUCCESS)
        invalid(option);
    return result;
}

TaskClaimState parseState(std::string_view value)
{
    for(auto state: {TaskClaimState::Held,
                     TaskClaimState::Done,
                     TaskClaimState::Failed,
                     TaskClaimState::Released,
                     TaskClaimState::Replaced,
                     TaskClaimState::Expired})
    {
        if(value == to_string(state))
            return state;
    }
    invalid("--state");
}

void markJsonBeforeDoubleDash(int argc, char** argv, Options& options)
{
    if(options.json)
        return;
    // Option values beginning with -- must use --OPT=VALUE, so a standalone
    // --json before -- is always the flag, even when a wrong use precedes it.
    for(int j = 1; j < argc; ++j)
    {
        std::string_view const arg = argv[j];
        if(arg == "--")
            break;
        if(arg == "--json")
        {
            options.json = true;
            return;
        }
    }
}

uint64_t leftSeconds(TaskClaim const& claim, uint64_t now)
{
    return claim.state == TaskClaimState::Held && claim.until > now ? (claim.until - now) / nsPerSecond : 0;
}

std::string resultPath(EventId const& result)
{
    auto encode = [](std::string const& part)
    {
        std::string encoded;
        for(unsigned char byte: part)
        {
            if((byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') || (byte >= '0' && byte <= '9') ||
               byte == '-' || byte == '.' || byte == '_' || byte == '~')
                encoded += static_cast<char>(byte);
            else
            {
                encoded += '%';
                encoded += hex[byte >> 4];
                encoded += hex[byte & 15];
            }
        }
        return encoded;
    };
    return encode(result.chronicle) + "/" + encode(result.story) + "/" + std::to_string(result.time) + "/" +
           std::to_string(result.client_id) + "/" + std::to_string(result.index);
}

std::string localTime(uint64_t ns)
{
    auto const seconds = static_cast<std::time_t>(ns / nsPerSecond);
    std::tm time{};
    char buffer[64];
    if(!localtime_r(&seconds, &time) || std::strftime(buffer, sizeof(buffer), "%Y-%m-%d %H:%M:%S %Z", &time) == 0)
        return std::to_string(ns) + " ns";
    return buffer;
}

json_object* jsonText(std::string_view text)
{
    auto clean = sanitizeUtf8(text);
    return json_object_new_string_len(clean.data(), static_cast<int>(clean.size()));
}

json_object* jsonResult(std::optional<EventId> const& result)
{
    if(!result)
        return nullptr;
    auto object = json_object_new_object();
    json_object_object_add(object, "chronicle", jsonText(result->chronicle));
    json_object_object_add(object, "story", jsonText(result->story));
    json_object_object_add(object, "time", jsonText(std::to_string(result->time)));
    json_object_object_add(object, "client_id", jsonText(std::to_string(result->client_id)));
    json_object_object_add(object, "index", jsonText(std::to_string(result->index)));
    return object;
}

json_object* jsonClaim(TaskClaim const& claim, uint64_t now)
{
    auto object = json_object_new_object();
    json_object_object_add(object, "task", jsonText(claim.task));
    json_object_object_add(object, "number", json_object_new_uint64(claim.number));
    json_object_object_add(object, "holder", jsonText(claim.holder));
    json_object_object_add(object, "note", jsonText(claim.note));
    json_object_object_add(object, "state", json_object_new_string(to_string(claim.state)));
    json_object_object_add(object, "claimed_at_ns", jsonText(std::to_string(claim.claimed_at)));
    json_object_object_add(object, "until_ns", jsonText(std::to_string(claim.until)));
    json_object_object_add(object, "left_s", json_object_new_uint64(leftSeconds(claim, now)));
    json_object_object_add(object, "result", jsonResult(claim.result));
    return object;
}

bool writeAllFd(int fd, std::string_view data)
{
    size_t written = 0;
    while(written < data.size())
    {
        auto const n = write(fd, data.data() + written, data.size() - written);
        if(n < 0)
        {
            if(errno == EINTR)
                continue;
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

} // namespace

void CloseOutput::operator()(FILE* stream) const
{
    if(stream)
        std::fclose(stream);
}

char const* helpText() { return help; }

void parseOptions(int argc, char** argv, Options& options)
{
    options = Options{};
    if(argc == 2 && (std::string_view(argv[1]) == "--help" || std::string_view(argv[1]) == "-h"))
    {
        options.help = true;
        return;
    }

    try
    {
        if(argc < 2)
            throw UsageError("A command is required");
        options.command = argv[1];
        auto const command = options.command;
        static const std::map<std::string_view, std::vector<std::string_view>> commandOptions{
                {"start", {"--holder", "--seconds", "--note", "--request-id", "--after"}},
                {"confirm", {"--number", "--seconds", "--until"}},
                {"extend", {"--number", "--seconds", "--note"}},
                {"finish", {"--number", "--outcome", "--result", "--text", "--error-type"}},
                {"release", {"--number"}},
                {"take-over", {"--number", "--holder", "--seconds", "--note", "--request-id"}},
                {"free", {"--number", "--holder", "--note", "--request-id"}},
                {"list", {"--prefix", "--state", "--after", "--limit"}},
                {"run", {"--number", "--seconds", "--until", "--check-every", "--kill-after", "--text"}}};
        auto const entry = commandOptions.find(command);
        if(entry == commandOptions.end())
            throw UsageError("Unknown command " + std::string(command));

        if(argc == 3 && (std::string_view(argv[2]) == "--help" || std::string_view(argv[2]) == "-h"))
        {
            options.help = true;
            return;
        }

        Values values;
        TaskNameInput nameInput;
        for(int i = 2; i < argc; ++i)
        {
            std::string_view const argument = argv[i];
            if(argument == "--")
            {
                if(command != "run")
                    throw UsageError("Unexpected -- for " + std::string(command));
                options.commandArgs.assign(argv + i + 1, argv + argc);
                break;
            }
            auto const equals = argument.find('=');
            auto const key = argument.substr(0, equals);
            if(argument == "--json")
            {
                if(command == "run")
                    throw UsageError("--json cannot be used with run");
                if(options.json)
                    throw UsageError("Duplicate option --json");
                options.json = true;
                continue;
            }
            if(command == "start" && argument == "--no-lookup")
            {
                if(!options.lookUp)
                    throw UsageError("Duplicate option --no-lookup");
                options.lookUp = false;
                continue;
            }
            auto const& allowed = entry->second;
            if(key != "--config" && key != "--chronicle" && key != "--task" && key != "--type" && key != "--param" &&
               key != "--step" && std::find(allowed.begin(), allowed.end(), key) == allowed.end())
                throw UsageError("Unknown option " + std::string(key));
            auto value = argument.substr(equals == argument.npos ? argument.size() : equals + 1);
            if(equals == argument.npos)
            {
                if(i + 1 == argc || std::string_view(argv[i + 1]).substr(0, 2) == "--")
                    throw UsageError("Missing value for " + std::string(key));
                value = argv[++i];
            }
            if(key == "--param" || key == "--step")
            {
                auto const part = takePart(value, '=', key);
                auto& parts = key == "--param" ? nameInput.parameters : nameInput.steps;
                if(!parts.emplace(part, value).second)
                    throw UsageError("Duplicate parameter in " + std::string(key) + " " + std::string(part));
            }
            else if(key == "--state")
            {
                options.query.states.push_back(parseState(value));
            }
            else if(!values.emplace(key, value).second)
            {
                throw UsageError("Duplicate option " + std::string(key));
            }
        }

        if(command == "run" && options.commandArgs.empty())
            throw UsageError("run needs a command after --");

        auto get = [&](std::string_view key, std::string fallback = {})
        {
            auto const it = values.find(key);
            return it == values.end() ? fallback : std::string(it->second);
        };
        auto require = [&](std::string_view key) -> std::string_view
        {
            auto const it = values.find(key);
            if(it == values.end())
                throw UsageError(std::string(key) + " is required");
            return it->second;
        };

        options.config = get("--config", environment("CHRONOLOG_CLIENT_CONF"));
        if(values.count("--config") && options.config.empty())
            invalid("--config");
        options.chronicle = get("--chronicle", environment("CHRONOLOG_CHRONICLE"));
        if(options.chronicle.empty())
            throw UsageError("--chronicle or CHRONOLOG_CHRONICLE is required");
        options.task = get("--task");
        if(values.count("--task") && values.count("--type"))
            throw UsageError("Use either --task or --type");
        if(values.count("--type"))
        {
            nameInput.type = get("--type");
            std::string why;
            if(makeTaskName(nameInput, options.task, &options.rounded, &why) != CL_SUCCESS)
                throw UsageError("Invalid task name from --type, --param or --step (" + why + ")");
        }
        else if(!nameInput.parameters.empty() || !nameInput.steps.empty())
        {
            throw UsageError("--param and --step require --type");
        }
        if((command != "list" || values.count("--task")) && options.task.empty())
            throw UsageError("A task name is required. Use --task or --type");
        if(!task_claim_detail::validText(options.task, kMaxTaskNameBytes))
            invalid("--task");

        if(command != "start" && command != "list")
            options.number = decimal<uint64_t>(require("--number"), "--number", 1);
        if(command == "confirm" || command == "run")
            options.until = decimal<uint64_t>(require("--until"), "--until", 1);
        if(values.count("--seconds"))
            options.seconds = decimal<uint64_t>(values.at("--seconds"), "--seconds", 1);
        if(command == "start" && values.count("--after"))
            options.after = decimal<uint64_t>(values.at("--after"), "--after", 1);

        if(command == "run")
        {
            auto readTime = [&](std::string_view key, std::chrono::seconds& time)
            {
                if(values.count(key))
                    time = std::chrono::seconds(decimal<uint32_t>(values.at(key), key, 1));
                if(time > 24h)
                    invalid(key);
            };
            readTime("--check-every", options.checkEvery);
            readTime("--kill-after", options.killAfter);
            options.text = get("--text");
        }

        options.holder = get("--holder");
        if(values.count("--holder") &&
           (options.holder.empty() || !task_claim_detail::validText(options.holder, kMaxTaskHolderBytes)))
            invalid("--holder");
        if(values.count("--note"))
        {
            options.note = get("--note");
            if(!task_claim_detail::validText(*options.note, kMaxTaskNoteBytes))
                invalid("--note");
        }
        options.requestId = get("--request-id");
        if(values.count("--request-id") &&
           (options.requestId.empty() || !task_claim_detail::validText(options.requestId, kMaxTaskRequestIdBytes)))
            invalid("--request-id");

        if(command == "finish")
        {
            auto const outcome = require("--outcome");
            if(outcome == "failed")
                options.outcome = TaskClaimState::Failed;
            else if(outcome != "done")
                invalid("--outcome");
            if(values.count("--result"))
                options.result = parseResult(values.at("--result"));
            options.text = get("--text");
            options.errorType = get("--error-type");
        }
        if(command == "list")
        {
            options.query.chronicle = options.chronicle;
            options.query.prefix = get("--prefix");
            if(!task_claim_detail::validText(options.query.prefix, kMaxTaskNameBytes))
                invalid("--prefix");
            if(values.count("--after"))
            {
                options.query.after = get("--after");
                if(options.query.after.empty() || !task_claim_detail::validText(options.query.after, kMaxTaskNameBytes))
                    invalid("--after");
            }
            if(values.count("--limit"))
            {
                options.query.limit = decimal<uint32_t>(values.at("--limit"), "--limit", 1);
                if(options.query.limit > kMaxTaskClaimListLimit)
                    invalid("--limit");
            }
            if(!options.task.empty())
            {
                if(values.count("--prefix"))
                    throw UsageError("--prefix and a task name cannot be used together");
                if(values.count("--after"))
                    throw UsageError("--after and a task name cannot be used together");
                options.query.prefix = options.task;
                options.query.exact = true;
            }
        }
    }
    catch(UsageError const&)
    {
        markJsonBeforeDoubleDash(argc, argv, options);
        throw;
    }
}

ClientConfiguration loadConfig(Options const& options)
{
    ClientConfiguration config;
    if(!options.config.empty() && !config.load_from_file(options.config))
        throw UsageError("Could not load --config " + options.config);
    return config;
}

bool configHasReader(std::string const& path)
{
    if(path.empty())
        return false;
    Json config(json_object_from_file(path.c_str()), json_object_put);
    json_object *client = nullptr, *query = nullptr, *rpc = nullptr;
    return json_object_object_get_ex(config.get(), "chrono_client", &client) &&
           json_object_object_get_ex(client, "ClientQueryService", &query) &&
           json_object_object_get_ex(query, "rpc", &rpc) && json_object_is_type(rpc, json_type_object);
}

std::unique_ptr<Client> makeClient(Options const& options, bool needsReader)
{
    auto config = loadConfig(options);
    margo_set_environment(R"({"argobots":{"abt_mem_max_num_stacks":8,"abt_thread_stacksize":2097152}})");
    auto const& log = config.LOG_CONF;
    if(chrono_monitor::initialize(log.LOGTYPE,
                                  log.LOGFILE,
                                  log.LOGLEVEL,
                                  log.LOGNAME,
                                  log.LOGFILESIZE,
                                  log.LOGFILENUM,
                                  log.FLUSHLEVEL) != 0)
        throw UsageError("Could not initialize client logging");
    // A reader listens on the port of its query service, which another program
    // can have. The other commands must work all the same.
    if(!needsReader)
        return std::make_unique<Client>(config.PORTAL_CONF);
    if(!configHasReader(options.config))
        config.QUERY_CONF.PROTO_CONF = config.PORTAL_CONF.PROTO_CONF;
    return std::make_unique<Client>(config.PORTAL_CONF, config.QUERY_CONF);
}

std::string defaultHolder()
{
    char hostname[256]{};
    if(gethostname(hostname, sizeof(hostname) - 1) != 0)
        throw std::runtime_error("Could not read the hostname");
    return client_login_name() + "@" + hostname;
}

TaskAnswer classify(int status, TaskAnswer success)
{
    switch(status)
    {
        case CL_SUCCESS:
            return success;
        case CL_ERR_TASK_CLAIM_HELD:
            return TaskAnswer::Held;
        case CL_ERR_TASK_DONE:
            return TaskAnswer::Done;
        case CL_ERR_TASK_FAILED_BEFORE:
            return TaskAnswer::FailedBefore;
        case CL_ERR_TASK_CLAIM_LOST:
            return TaskAnswer::Lost;
        case CL_ERR_INVALID_ARG:
        case CL_ERR_NOT_EXIST:
        case CL_ERR_DESTROY_PENDING:
        case CL_ERR_NOT_AUTHORIZED:
        case CL_ERR_PROTOCOL_VERSION_MISMATCH:
        case CL_ERR_NATIVE_RUNTIME_UNSUPPORTED:
            return TaskAnswer::Refused;
        default:
            return TaskAnswer::Unknown;
    }
}

bool noAnswer(int status)
{
    return status == CL_ERR_OUTCOME_UNCONFIRMED || status == CL_ERR_DEADLINE_EXCEEDED ||
           status == CL_ERR_RPC_CAPACITY || status == CL_ERR_NO_CONNECTION ||
           // The visor is shutting down and says nothing about the task, as in TaskClaims.
           status == CL_ERR_SHUTDOWN_INCOMPLETE;
}

char const* answerName(TaskAnswer answer)
{
    switch(answer)
    {
        case TaskAnswer::Start:
            return "start";
        case TaskAnswer::StartUnconfirmed:
            return "start_unconfirmed";
        case TaskAnswer::AlreadyYours:
            return "already_yours";
        case TaskAnswer::Held:
            return "held";
        case TaskAnswer::Done:
            return "done";
        case TaskAnswer::FailedBefore:
            return "failed_before";
        case TaskAnswer::Lost:
            return "lost";
        case TaskAnswer::Refused:
            return "refused";
        case TaskAnswer::Unknown:
            return "unknown";
    }
    return "unknown";
}

int exitCode(TaskResult const& result, std::string_view command)
{
    switch(result.answer)
    {
        case TaskAnswer::Start:
        case TaskAnswer::StartUnconfirmed:
            return 0;
        case TaskAnswer::Done:
        case TaskAnswer::FailedBefore:
            return result.status == CL_SUCCESS && command != "start" ? 0 : 3;
        case TaskAnswer::Held:
        case TaskAnswer::AlreadyYours:
        case TaskAnswer::Lost:
            return 3;
        case TaskAnswer::Refused:
            return 1;
        case TaskAnswer::Unknown:
            return 4;
    }
    return 4;
}

TaskResult fromReply(Options const& options, TaskClaimReply reply, TaskAnswer success)
{
    TaskResult result;
    result.answer = classify(reply.status, success);
    result.status = reply.status;
    result.task = options.task;
    result.now = reply.now;
    result.request_id = std::move(reply.request_id);
    result.claim = std::move(reply.claim);
    result.previous = std::move(reply.previous);
    return result;
}

TaskResult fromStatus(Options const& options, int status)
{
    TaskClaimReply reply;
    reply.status = status;
    return fromReply(options, std::move(reply));
}

Clock::time_point claimEnd(TaskResult const& result, Clock::time_point sent)
{
    if(!result.claim)
        return Clock::time_point::max();
    return deadlineAfter(sent, Nanoseconds{result.claim->until - std::min(result.claim->until, result.now)});
}

void refuseIfEnded(TaskResult& result, std::string_view command, Clock::time_point claimEnds)
{
    if(Clock::now() < claimEnds || exitCode(result, command) != 0)
        return;
    if(result.answer == TaskAnswer::StartUnconfirmed)
    {
        // It keeps the status of the question that got no answer.
        result.answer = TaskAnswer::Unknown;
        result.reason = "Too little time was left on the task claim to start without an answer.";
        return;
    }
    result.answer = TaskAnswer::Unknown;
    result.status = CL_ERR_TASK_CLAIM_LOST;
    result.reason = "The time of the task claim was over before this answer.";
    // No time is left on it.
    if(result.claim)
        result.now = std::max(result.now, result.claim->until);
}

std::string visible(std::string_view text)
{
    std::string escaped;
    while(!text.empty())
    {
        auto const byte = static_cast<unsigned char>(text.front());
        if(byte == 0xc2 && text.size() > 1)
        {
            auto const next = static_cast<unsigned char>(text[1]);
            if(next >= 0x80 && next <= 0x9f)
            {
                escaped += "\\u00";
                escaped += hex[next >> 4];
                escaped += hex[next & 15];
                text.remove_prefix(2);
                continue;
            }
        }
        if(text.substr(0, 3) == "\xe2\x80\xa8" || text.substr(0, 3) == "\xe2\x80\xa9")
        {
            escaped += text[2] == '\xa8' ? "\\u2028" : "\\u2029";
            text.remove_prefix(3);
            continue;
        }
        switch(byte)
        {
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            case '\t':
                escaped += "\\t";
                break;
            case '\\':
                escaped += "\\\\";
                break;
            default:
                if(byte < ' ' || byte == 0x7f)
                {
                    escaped += "\\x";
                    escaped += hex[byte >> 4];
                    escaped += hex[byte & 15];
                }
                else
                    escaped += static_cast<char>(byte);
        }
        text.remove_prefix(1);
    }
    return escaped;
}

std::string sanitizeUtf8(std::string_view text)
{
    std::string out;
    while(!text.empty())
    {
        size_t size = 1;
        while(size <= 4 && size <= text.size() && !event_fields_detail::isUtf8(text.substr(0, size))) ++size;
        bool const valid = size <= 4 && size <= text.size();
        out += valid ? text.substr(0, size) : "\xef\xbf\xbd";
        text.remove_prefix(valid ? size : 1);
    }
    return out;
}

bool writeText(FILE* output, std::string_view text)
{
    if(!output)
        return false;
    if(!text.empty() && std::fwrite(text.data(), 1, text.size(), output) != text.size())
        return false;
    if(std::fflush(output) != 0 || std::ferror(output) != 0)
        return false;
    return true;
}

bool printAnswer(FILE* output, Options const& options, TaskResult result, TaskClaimList const* list)
{
    if(result.request_id.empty())
        result.request_id = options.requestId;
    if(result.reason.empty() && result.status != CL_SUCCESS)
        result.reason = to_string_client(result.status);
    bool const startingWork =
            options.command == "start" || options.command == "confirm" || options.command == "take-over";
    // "done" here would read as if the task were finished.
    bool const carriedOut = !startingWork && exitCode(result, options.command) == 0;
    char const* const answer = carriedOut ? "ok" : answerName(result.answer);
    if(result.answer == TaskAnswer::Unknown && startingWork)
    {
        if(!result.reason.empty() && result.reason.back() != '.')
            result.reason += '.';
        result.reason += " The work must not be started.";
    }
    if(options.json)
    {
        Json object(json_object_new_object(), json_object_put);
        json_object_object_add(object.get(), "answer", json_object_new_string(answer));
        json_object_object_add(object.get(), "status", json_object_new_int(result.status));
        json_object_object_add(object.get(), "task", jsonText(result.task));
        auto rounded = json_object_new_array();
        for(auto const& parameter: options.rounded)
        {
            auto entry = json_object_new_object();
            json_object_object_add(entry, "key", jsonText(parameter.key));
            json_object_object_add(entry, "asked", jsonText(parameter.asked));
            json_object_object_add(entry, "used", jsonText(parameter.used));
            json_object_array_add(rounded, entry);
        }
        json_object_object_add(object.get(), "rounded", rounded);
        auto const* claim = result.claim ? &*result.claim : nullptr;
        // Only if the caller has the task claim now. A script could otherwise
        // finish the one of another holder.
        if(claim && result.answer == TaskAnswer::Start)
            json_object_object_add(object.get(), "number", json_object_new_uint64(claim->number));
        json_object_object_add(object.get(),
                               "left_s",
                               json_object_new_uint64(claim ? leftSeconds(*claim, result.now) : 0));
        json_object_object_add(object.get(), "request_id", jsonText(result.request_id));
        json_object_object_add(object.get(), "reason", jsonText(result.reason));
        json_object_object_add(object.get(), "record_missing", json_object_new_boolean(result.record_missing));
        json_object_object_add(object.get(), "claim", claim ? jsonClaim(*claim, result.now) : nullptr);
        json_object_object_add(object.get(),
                               "previous",
                               result.previous ? jsonClaim(*result.previous, result.now) : nullptr);
        if(list)
        {
            auto entries = json_object_new_array();
            for(auto const& entry: list->claims) json_object_array_add(entries, jsonClaim(entry, list->now));
            json_object_object_add(object.get(), "claims", entries);
            json_object_object_add(object.get(), "more", json_object_new_boolean(list->more));
        }
        std::string payload = json_object_to_json_string_ext(object.get(), JSON_C_TO_STRING_PLAIN);
        payload += '\n';
        return writeText(output, payload);
    }
    if(list && list->status == CL_SUCCESS)
    {
        if(list->more)
            std::fputs(options.query.exact
                               ? "chronolog-claim: There are more task claims. Use a higher --limit.\n"
                               : "chronolog-claim: There are more tasks. Use a higher --limit, or --after with the "
                                 "last name.\n",
                       stderr);
        std::string lines;
        for(auto const& claim: list->claims)
        {
            lines += visible(claim.task) + " " + to_string(claim.state) + " " + std::to_string(claim.number) + " " +
                     visible(claim.holder) + " " + std::to_string(leftSeconds(claim, list->now)) + "s";
            if(!claim.note.empty())
                lines += " " + visible(claim.note);
            lines += '\n';
        }
        return writeText(output, lines);
    }

    std::string line = answer;
    if(!result.task.empty())
        line += " " + visible(result.task);
    for(auto const& parameter: options.rounded)
        line += " " + visible(parameter.key) + "=" + visible(parameter.asked) + " rounded to " +
                visible(parameter.used);
    if(auto const& claim = result.claim)
    {
        line += " #" + std::to_string(claim->number) + " " + to_string(claim->state);
        if(!claim->holder.empty())
            line += " by " + visible(claim->holder);
        if(claim->state == TaskClaimState::Held)
            line += " until " + localTime(claim->until) + " (" + std::to_string(leftSeconds(*claim, result.now)) +
                    "s left)";
        if(!claim->note.empty())
            line += " " + visible(claim->note);
        if(claim->result)
            line += " result " + resultPath(*claim->result);
    }
    if(result.answer == TaskAnswer::Unknown || !result.request_id.empty())
        line += " request id " + (result.request_id.empty() ? "(none)" : visible(result.request_id));
    if(!result.reason.empty())
        line += ". " + visible(result.reason);
    line += '\n';
    return writeText(output, line);
}

void openStandardStreams()
{
    // In this order each open gets the number that is free. Standard output is
    // opened for reading, so that an answer that goes nowhere still fails.
    for(int fd: {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO})
        if(fcntl(fd, F_GETFD) < 0)
            open("/dev/null", fd == STDERR_FILENO ? O_WRONLY : O_RDONLY);
}

Output reserveOutput()
{
    // Keep the original destination for the answer. Native libraries also write directly to fd 1.
    auto const fd = fcntl(STDOUT_FILENO, F_DUPFD_CLOEXEC, 3);
    if(fd < 0)
        throw std::runtime_error("Could not save standard output");
    Output output(fdopen(fd, "w"));
    if(!output)
    {
        close(fd);
        throw std::runtime_error("Could not open the answer stream");
    }
    if(dup2(STDERR_FILENO, STDOUT_FILENO) < 0)
        throw std::runtime_error("Could not redirect client output");
    return output;
}

ChildProcess startInChild(std::function<std::string()> const& work)
{
    int fds[2]{-1, -1};
    if(pipe2(fds, O_CLOEXEC) != 0)
        return {};
    // Where SIGCHLD is ignored the id of an ended child is free at once, and
    // another process could have it when the child is to be ended.
    struct sigaction action
    {
    };
    sigaction(SIGCHLD, nullptr, &action);
    if(action.sa_handler == SIG_IGN || (action.sa_flags & SA_NOCLDWAIT))
    {
        action = {};
        action.sa_handler = SIG_DFL;
        sigaction(SIGCHLD, &action, nullptr);
    }
    std::fflush(nullptr);
    auto const parent = getpid();
    pid_t const pid = fork();
    if(pid < 0)
    {
        close(fds[0]);
        close(fds[1]);
        return {};
    }
    if(pid == 0)
    {
        // Nobody would read the answer, and the call could still change the claim.
        prctl(PR_SET_PDEATHSIG, SIGKILL);
        if(getppid() != parent)
            _exit(1);
        close(fds[0]);
        bool ok = false;
        try
        {
            ok = writeAllFd(fds[1], work());
        }
        catch(...)
        {}
        _exit(ok ? 0 : 1);
    }
    close(fds[1]);
    return {pid, fds[0]};
}

std::string runInChild(std::function<std::string()> const& work, std::chrono::milliseconds timeout)
{
    auto const deadline = deadlineAfter(Clock::now(), timeout);
    auto const child = startInChild(work);
    if(child.pid <= 0)
        return {};
    std::string output;
    bool ended = false;
    while(!ended)
    {
        auto const left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
        if(left <= 0)
            break;
        pollfd ready{child.readFd, POLLIN, 0};
        if(poll(&ready, 1, static_cast<int>(std::min<int64_t>(left, 60000))) <= 0)
            continue;
        char buffer[4096];
        auto const size = read(child.readFd, buffer, sizeof(buffer));
        if(size > 0)
            output.append(buffer, static_cast<size_t>(size));
        ended = size == 0;
    }
    close(child.readFd);
    // The child closes the pipe only by ending, so this does not wait long.
    if(!ended)
        kill(child.pid, SIGKILL);
    while(waitpid(child.pid, nullptr, 0) < 0 && errno == EINTR) {}
    return ended ? output : std::string();
}

std::chrono::milliseconds callLimit(RpcTimeoutPolicy const& policy)
{
    // The policy allows values that would overflow the clock.
    return 3 * std::chrono::milliseconds(std::min<uint64_t>(policy.control_ms, 86400000)) + 5s;
}

Clock::time_point claimEnd(uint64_t until)
{
    auto const wall = std::chrono::system_clock::now().time_since_epoch();
    auto const now = std::chrono::duration_cast<Nanoseconds>(wall).count();
    return deadlineAfter(Clock::now(), Nanoseconds{until - std::min(until, now)});
}

ConfirmRule::ConfirmRule(Clock::time_point end)
    : started_(Clock::now())
    , marginUntil_(end - confirmMargin)
{}

ConfirmRule::Next ConfirmRule::next(Clock::time_point sent, bool visorSilent) const
{
    auto const now = Clock::now();
    auto const again = now + confirmPause;
    if(now >= marginUntil_)
        return again < started_ + confirmLongest ? Next::Ask : Next::Unknown;
    // Give the visor another try only if a call of the same length would leave
    // more than 30 seconds on the last known task claim.
    if(now < started_ + confirmFirst && again + (now - sent) < marginUntil_)
        return Next::Ask;
    return visorSilent ? Next::StartUnconfirmed : Next::Unknown;
}

namespace
{
// What a child of callConnected found out.
struct ConnectedAnswer
{
    bool visorSilent = false; // Connect got no answer, so call did not run
    std::string error;        // of an exception, usage if it was a UsageError
    bool usage = false;
    TaskResult result;
    // When the task claim ends, by the steady clock, which all processes share.
    Clock::rep claimEnds = Clock::time_point::max().time_since_epoch().count();

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar(visorSilent, error, usage, result, claimEnds);
    }
};

ConnectedAnswer
connectOnce(Options const& options, bool needsReader, ConnectedCall const& call, Clock::time_point until)
{
    ConnectedAnswer answer;
    try
    {
        // Not destroyed: the process ends after this call.
        auto& client = *makeClient(options, needsReader).release();
        auto const status = client.Connect();
        if(status == CL_SUCCESS)
        {
            auto const left = std::chrono::ceil<std::chrono::milliseconds>(until - Clock::now());
            auto claimEnds = Clock::time_point::max();
            answer.result = call(client, std::max(left, 0ms), claimEnds);
            answer.claimEnds = claimEnds.time_since_epoch().count();
            client.Disconnect();
        }
        else
        {
            answer.visorSilent = noAnswer(status);
            answer.result = fromStatus(options, status);
            answer.result.reason = std::string("Could not connect to the visor (") + to_string_client(status) + ").";
        }
    }
    catch(std::exception const& error)
    {
        answer.error = *error.what() ? error.what() : "The client could not be used.";
        answer.usage = dynamic_cast<UsageError const*>(&error) != nullptr;
    }
    return answer;
}

// 60 s, or less in a test.
std::chrono::milliseconds connectTime()
{
    std::chrono::milliseconds const longest = connectLongest;
    auto const text = environment("CHRONOLOG_TEST_CLAIM_CONNECT_MS");
    uint32_t given = 0;
    auto const end = text.data() + text.size();
    auto const parsed = std::from_chars(text.data(), end, given);
    return parsed.ec == std::errc{} && parsed.ptr == end ? std::min(longest, std::chrono::milliseconds(given))
                                                         : longest;
}
} // namespace

TaskResult
callConnected(Options const& options, bool needsReader, ConnectedCall const& call, Clock::time_point& claimEnds)
{
    auto const started = Clock::now();
    auto const connectUntil = deadlineAfter(started, connectTime());
    auto const callUntil = deadlineAfter(started, connectLongest);
    for(;;)
    {
        // The calls of the client end by themselves, and so does the child.
        auto const bytes =
                runInChild([&] { return rpc::serializeBulk(connectOnce(options, needsReader, call, callUntil)); },
                           std::chrono::milliseconds::max());
        ConnectedAnswer answer;
        // Without a complete answer the call may have run, so it is not repeated.
        if(!rpc::deserializeBulk(bytes.data(), bytes.size(), answer) || rpc::serializeBulk(answer) != bytes)
        {
            auto result = fromStatus(options, CL_ERR_UNKNOWN);
            result.reason = "The process that asked the visor gave no answer.";
            return result;
        }
        if(answer.usage)
            throw UsageError(answer.error);
        if(!answer.error.empty())
            throw std::runtime_error(answer.error);
        if(!answer.visorSilent || Clock::now() + connectPause >= connectUntil)
        {
            claimEnds = Clock::time_point(Clock::duration(answer.claimEnds));
            return std::move(answer.result);
        }
        std::this_thread::sleep_for(connectPause);
    }
}

TaskResult callConfirmOnce(Options const& options, Clock::time_point& asked)
{
    // Not destroyed: taking the client down can crash, and then the answer
    // would be lost. The process ends after this call.
    Client* client = nullptr;
    try
    {
        client = makeClient(options, false).release();
    }
    catch(std::exception const& error)
    {
        // The visor was not asked, so this must not pass for its silence.
        auto result = fromStatus(options, CL_ERR_INVALID_ARG);
        result.reason = error.what();
        return result;
    }
    auto const connectStatus = client->Connect();
    if(connectStatus != CL_SUCCESS)
    {
        auto result = fromStatus(options, connectStatus);
        result.reason = std::string("Could not connect to the visor (") + to_string_client(connectStatus) + ").";
        return result;
    }

    // No time to ask again makes the helper ask once.
    TaskClaimsTiming once;
    once.confirm_longest = std::chrono::milliseconds::zero();
    asked = Clock::now();
    auto result =
            TaskClaims(*client, options.chronicle, once).confirm(options.task, options.number, options.seconds, 0);
    // Disconnect can take as long as a call. It must not delay the end of a
    // command that has lost its task claim.
    if(!noAnswer(result.status) && result.answer != TaskAnswer::Lost)
        client->Disconnect();
    return result;
}

namespace
{
// What a child of confirmInChildren found out.
struct ConfirmAnswer
{
    TaskResult result;
    Clock::rep claimEnds = 0;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar(result, claimEnds);
    }
};

ConfirmAnswer confirmOnce(Options const& options)
{
    Clock::time_point asked;
    ConfirmAnswer answer;
    answer.result = callConfirmOnce(options, asked);
    answer.claimEnds = claimEnd(answer.result, asked).time_since_epoch().count();
    return answer;
}
} // namespace

TaskResult confirmInChildren(Options const& options, Clock::time_point& claimEnds)
{
    auto const limit = callLimit(loadConfig(options).PORTAL_CONF.RPC_POLICY);
    ConfirmRule const rule(claimEnd(options.until));
    for(;;)
    {
        auto const sent = Clock::now();
        // A process whose first Connect got no answer can never connect again,
        // so each try has one of its own.
        auto const bytes = runInChild([&] { return rpc::serializeBulk(confirmOnce(options)); }, limit);
        ConfirmAnswer answer;
        auto& result = answer.result;
        // The bytes must be exactly those of one answer. Without one nothing is
        // known about the visor: the calls of the client end by themselves, so
        // a child over its time was stopped or hangs.
        if(!rpc::deserializeBulk(bytes.data(), bytes.size(), answer) || rpc::serializeBulk(answer) != bytes)
        {
            result = fromStatus(options, CL_ERR_UNKNOWN);
            result.reason = "The process that asked the visor gave no answer.";
        }
        else if(!noAnswer(result.status))
        {
            claimEnds = Clock::time_point(Clock::duration(answer.claimEnds));
            return result;
        }

        auto const next = rule.next(sent, noAnswer(result.status));
        if(next != ConfirmRule::Next::Ask)
        {
            result.answer =
                    next == ConfirmRule::Next::StartUnconfirmed ? TaskAnswer::StartUnconfirmed : TaskAnswer::Unknown;
            claimEnds = rule.marginUntil();
            return result;
        }
        std::this_thread::sleep_for(confirmPause);
    }
}
} // namespace chronolog::claim_cli
