#ifndef CHRONOLOG_TOOLS_CLI_CLAIM_COMMAND_H
#define CHRONOLOG_TOOLS_CLI_CLAIM_COMMAND_H

#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <sys/types.h>

#include "ClientConfiguration.h"
#include "TaskClaims.h"
#include "TaskName.h"
#include "chronolog_client.h"

namespace chronolog::claim_cli
{
using Clock = std::chrono::steady_clock;
using Nanoseconds = std::chrono::duration<uint64_t, std::nano>;

struct UsageError: std::runtime_error
{
    using std::runtime_error::runtime_error;
};

struct Options
{
    std::string_view command;
    std::string config, chronicle, task, holder, requestId, text, errorType;
    std::optional<std::string> note;
    std::vector<RoundedParameter> rounded;
    uint64_t number = 0, seconds = StartTask{}.seconds, until = 0, after = 0;
    std::optional<EventId> result;
    TaskClaimState outcome = TaskClaimState::Done;
    TaskClaimQuery query;
    bool json = false, lookUp = true, help = false;
    // run
    std::chrono::seconds checkEvery{60}, killAfter{30};
    std::vector<std::string> commandArgs;
};

struct CloseOutput
{
    void operator()(FILE* stream) const;
};
using Output = std::unique_ptr<FILE, CloseOutput>;

struct ChildProcess
{
    pid_t pid = -1;
    int readFd = -1;
};

char const* helpText();
void parseOptions(int argc, char** argv, Options& options);

ClientConfiguration loadConfig(Options const& options);
bool configHasReader(std::string const& path);
std::unique_ptr<Client> makeClient(Options const& options, bool needsReader);
std::string defaultHolder();

TaskAnswer classify(int status, TaskAnswer success);
// True if the visor gave no answer, so that asking again can help.
bool noAnswer(int status);
char const* answerName(TaskAnswer answer);
int exitCode(TaskResult const& result, std::string_view command);
TaskResult fromReply(Options const& options, TaskClaimReply reply, TaskAnswer success = TaskAnswer::Done);
TaskResult fromStatus(Options const& options, int status);
// When the task claim in the result ends, for a call that began at sent. The
// largest time if there is no task claim.
Clock::time_point claimEnd(TaskResult const& result, Clock::time_point sent);
// Turns a success into Unknown if the task claim ended before it is reported.
void refuseIfEnded(TaskResult& result, std::string_view command, Clock::time_point claimEnds);

std::string visible(std::string_view text);
std::string sanitizeUtf8(std::string_view text);
bool writeText(FILE* output, std::string_view text);
bool printAnswer(FILE* output, Options const& options, TaskResult result, TaskClaimList const* list = nullptr);
// Call it first. A free descriptor 0, 1 or 2 would go to a pipe or a socket,
// and what a library prints would end up there.
void openStandardStreams();
Output reserveOutput();

// Runs work in a child process that writes the returned bytes to readFd and
// ends. It must be called before this process uses the client library. The
// child ends when this process does. pid is -1 if there is no child.
ChildProcess startInChild(std::function<std::string()> const& work);
// The same, and waits for the bytes. A child that takes longer is ended, and
// there are no bytes.
std::string runInChild(std::function<std::string()> const& work, std::chrono::milliseconds timeout);

// The time for one try in a child: Connect, one call and Disconnect.
std::chrono::milliseconds callLimit(RpcTimeoutPolicy const& policy);
// start plus budget, or the ends of the clock.
template <typename Duration>
Clock::time_point deadlineAfter(Clock::time_point start, Duration budget)
{
    if(budget <= Duration::zero())
        return start;
    if(budget > std::chrono::duration_cast<Duration>(Clock::duration::max()))
        return Clock::time_point::max();
    auto const duration = std::chrono::duration_cast<Clock::duration>(budget);
    return start > Clock::time_point::max() - duration ? Clock::time_point::max() : start + duration;
}

// Reads the wall clock. The result does not follow it when it is set.
Clock::time_point claimEnd(uint64_t until);

constexpr std::chrono::seconds confirmPause{1};

// The time rules of TaskClaims::confirm, for tries in child processes.
class ConfirmRule
{
public:
    enum class Next
    {
        Ask, // again, after confirmPause
        StartUnconfirmed,
        Unknown
    };

    explicit ConfirmRule(Clock::time_point end);
    // After a try that began at sent and gave no usable answer. visorSilent: a
    // child said that the visor did not answer. Otherwise nothing is known about
    // it, and the work must not start.
    Next next(Clock::time_point sent, bool visorSilent) const;
    // Until then an unconfirmed task claim is enough to start.
    Clock::time_point marginUntil() const { return marginUntil_; }

private:
    Clock::time_point started_, marginUntil_;
};

// Connects, asking again for up to 60 s while the visor gives no answer, and
// then runs call once. call gets what is left of the 60 s. Each try is in a
// child process, because a process whose first Connect got no answer can never
// connect again. call sets claimEnds if it gives a task claim.
using ConnectedCall = std::function<TaskResult(Client&, std::chrono::milliseconds left, Clock::time_point& claimEnds)>;
TaskResult
callConnected(Options const& options, bool needsReader, ConnectedCall const& call, Clock::time_point& claimEnds);
// One try. Only for a child process. Sets asked to the time just before the
// question about the task claim, after Connect.
TaskResult callConfirmOnce(Options const& options, Clock::time_point& asked);
// Sets claimEnds if the work may start.
TaskResult confirmInChildren(Options const& options, Clock::time_point& claimEnds);
} // namespace chronolog::claim_cli

#endif
