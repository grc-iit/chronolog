#include "ClaimRun.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <initializer_list>
#include <memory>
#include <optional>
#include <type_traits>
#include <vector>

#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <unistd.h>

namespace chronolog::claim_cli
{
namespace
{
using namespace std::chrono_literals;

constexpr auto saveLongest = 5min;
constexpr auto pauseBetweenTries = 1s;
// How long to look for processes that SIGKILL has not ended yet.
constexpr auto afterKill = 10s;
constexpr auto groupPoll = 200ms;
// How long run waits at its end until its messages are written.
constexpr auto lastMessages = 1s;

enum class Answer : uint8_t
{
    NoAnswer = 0, // the visor was asked and did not answer
    Current,      // the number is the current task claim; after finish: the outcome is saved
    Finished,     // the task was finished with the number, and nobody else has claimed it
    NobodyHolds,  // the visor does not know the number, and nobody else holds the task
    Lost,
    Refused, // asking again does not help
    Unknown, // the visor answered with an error that says nothing about the task claim
    Broken   // the process of the call broke, was stopped or hangs; nothing is known about the visor
};

// What one contact with the visor found out. It crosses a pipe as raw bytes.
struct Reply
{
    Answer answer = Answer::NoAnswer;
    // When the visor was asked about the task claim, after Connect, by the
    // steady clock, which all processes share.
    Clock::rep asked = 0;
    // Current: whether left holds the time that was left then, in ns.
    bool leftKnown = false;
    uint64_t left = 0;
    // finish: the outcome record in task.outcomes, if it was written.
    bool recordWritten = false;
    uint64_t recordTime = 0, recordClient = 0;
    uint32_t recordIndex = 0;
    char reason[256]{};

    void setReason(std::string_view text)
    {
        auto const size = std::min(text.size(), sizeof(reason) - 1);
        std::memcpy(reason, text.data(), size);
        reason[size] = '\0';
    }
};

static_assert(std::is_trivially_copyable_v<Reply> && sizeof(Reply) <= 512,
              "One write to a pipe must carry the whole reply");

struct Outcome
{
    TaskClaimState state = TaskClaimState::Done;
    std::string errorType;
};

Answer answerFor(int status, std::optional<TaskClaim> const& claim, uint64_t number)
{
    if(noAnswer(status))
        return Answer::NoAnswer;
    bool const own = claim && claim->number == number;
    // A new catalog does not know the number, but can have the task claim of
    // someone else.
    if(status == CL_ERR_NOT_EXIST)
        return claim && !own ? Answer::Lost : Answer::NobodyHolds;
    if(own && (status == CL_ERR_TASK_DONE || status == CL_ERR_TASK_FAILED_BEFORE))
        return Answer::Finished;
    switch(classify(status, TaskAnswer::Start))
    {
        case TaskAnswer::Start:
            return Answer::Current;
        case TaskAnswer::Refused:
            return Answer::Refused;
        case TaskAnswer::Unknown:
            return Answer::Unknown;
        default:
            return Answer::Lost;
    }
}

// The three calls below are one try each and run in a child process.

// The client is not destroyed. Taking it down can crash, and then run would
// not learn the answer and could write a second outcome record.
std::pair<Client&, int> connect(Options const& options)
{
    auto& client = *makeClient(options, false).release();
    return {client, client.Connect()};
}

// Extends the task claim.
Reply extendClaim(Options const& options)
{
    Clock::time_point asked;
    auto const result = callConfirmOnce(options, asked);
    Reply reply;
    reply.asked = asked.time_since_epoch().count();
    reply.answer = answerFor(result.status, result.claim, options.number);
    if(result.claim && reply.answer == Answer::Current)
    {
        reply.leftKnown = true;
        reply.left = result.claim->until - std::min(result.claim->until, result.now);
    }
    reply.setReason(result.reason);
    return reply;
}

// Asks whether the number is still the current task claim.
Reply askForClaim(Options const& options)
{
    Reply reply;
    auto [client, status] = connect(options);
    if(status != CL_SUCCESS)
    {
        reply.setReason(to_string_client(status));
        return reply;
    }
    reply.asked = Clock::now().time_since_epoch().count();
    // The newest task claim comes first.
    auto const list = client.ListTaskClaims({options.chronicle, options.task, true, {}, "", 1});
    if(list.status == CL_ERR_NOT_EXIST || (list.status == CL_SUCCESS && list.claims.empty()))
        reply.answer = Answer::NobodyHolds;
    else if(list.status != CL_SUCCESS)
        reply.setReason(to_string_client(list.status));
    else
    {
        auto const& claim = list.claims.front();
        if(claim.number != options.number || claim.state == TaskClaimState::Released ||
           claim.state == TaskClaimState::Replaced)
            reply.answer = Answer::Lost;
        else if(claim.state == TaskClaimState::Done || claim.state == TaskClaimState::Failed)
            reply.answer = Answer::Finished;
        else
        {
            reply.answer = Answer::Current;
            reply.leftKnown = true;
            reply.left = claim.until - std::min(claim.until, list.now);
        }
    }
    // Disconnect can take as long as a call. It must not delay the end of a
    // command that has lost its task claim.
    if(reply.answer != Answer::NoAnswer && reply.answer != Answer::Lost)
        client.Disconnect();
    return reply;
}

// Saves the outcome. If an earlier attempt wrote the outcome record but got no
// answer for the task claim, only the claim is finished, with that record.
Reply finishClaim(Options const& options, Outcome const& outcome, Reply const& earlier)
{
    auto reply = earlier;
    std::optional<TaskClaim> claim;
    auto [client, status] = connect(options);
    if(status != CL_SUCCESS)
    {
        reply.answer = answerFor(status, claim, options.number);
        reply.setReason(std::string("Could not connect to the visor (") + to_string_client(status) + ").");
        return reply;
    }
    if(earlier.recordWritten)
    {
        EventId const record{options.chronicle,
                             "task.outcomes",
                             earlier.recordTime,
                             earlier.recordClient,
                             earlier.recordIndex};
        auto result = client.FinishTaskClaim(options.chronicle, options.task, options.number, outcome.state, record);
        status = result.status;
        claim = std::move(result.claim);
        reply.setReason(status == CL_SUCCESS ? "" : to_string_client(status));
    }
    else
    {
        auto result = TaskClaims(client, options.chronicle)
                              .finish({options.task,
                                       options.number,
                                       outcome.state,
                                       std::nullopt,
                                       options.text,
                                       outcome.errorType});
        status = result.status;
        claim = std::move(result.claim);
        reply.setReason(result.reason);
        if(auto const& record = result.outcome_record)
        {
            reply.recordWritten = true;
            reply.recordTime = record->time;
            reply.recordClient = record->client_id;
            reply.recordIndex = record->index;
        }
    }
    reply.answer = answerFor(status, claim, options.number);
    if(reply.answer != Answer::NoAnswer && reply.answer != Answer::Lost)
        client.Disconnect();
    return reply;
}

sigset_t setOf(std::initializer_list<int> numbers)
{
    sigset_t set;
    sigemptyset(&set);
    for(int number: numbers) sigaddset(&set, number);
    return set;
}

// True if a process of the group runs. Ended processes that nobody has waited
// for still count for kill(), so their state is needed.
bool groupRuns(pid_t group)
{
    auto const close = [](DIR* directory) { closedir(directory); };
    std::unique_ptr<DIR, decltype(close)> proc(opendir("/proc"), close);
    if(!proc)
        return kill(-group, 0) == 0;
    while(auto const* entry = readdir(proc.get()))
    {
        auto const pid = static_cast<pid_t>(std::atoi(entry->d_name));
        if(pid <= 0 || getpgid(pid) != group)
            continue;
        int const file = open((std::string("/proc/") + entry->d_name + "/stat").c_str(), O_RDONLY | O_CLOEXEC);
        if(file < 0)
            continue;
        char bytes[512];
        auto const size = read(file, bytes, sizeof(bytes));
        ::close(file);
        std::string_view const stat(bytes, std::max<ssize_t>(size, 0));
        // The state follows the name, which is in parentheses and can hold any
        // byte, also a line end.
        auto const name = stat.rfind(") ");
        if(name != stat.npos && name + 2 < stat.size() && stat[name + 2] != 'Z' && stat[name + 2] != 'X')
            return true;
    }
    return false;
}

void endChild(ChildProcess& child)
{
    close(child.readFd);
    child.readFd = -1;
    kill(child.pid, SIGKILL);
    while(waitpid(child.pid, nullptr, 0) < 0 && errno == EINTR) {}
}

// Writes messages to standard error from a process of its own. The command
// shares standard error and can fill it when nobody reads it. Then only that
// process waits, and messages that do not fit into its queue are dropped.
class Messages
{
public:
    Messages() = default;
    Messages(Messages const&) = delete;
    ~Messages() { finish(Clock::now()); }

    // notForIt: descriptors that the process must not keep open.
    void start(std::initializer_list<int> notForIt)
    {
        int ends[2];
        if(socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, ends) != 0)
            return;
        writer_ = startInChild(
                [&]
                {
                    close(ends[1]);
                    for(int fd: notForIt)
                        if(fd >= 0)
                            close(fd);
                    char text[4096];
                    ssize_t size;
                    // One packet is one message, and an empty one is the end.
                    while((size = read(ends[0], text, sizeof(text))) > 0 || (size < 0 && errno == EINTR))
                        if(size > 0)
                            sayRun({text, static_cast<size_t>(size)});
                    return std::string();
                });
        close(ends[0]);
        queue_ = ends[1];
    }

    void say(std::string const& text) { send(queue_, text.data(), text.size(), MSG_DONTWAIT | MSG_NOSIGNAL); }

    // For a process that is forked while this exists and does not write messages.
    void closeInChild() const
    {
        for(int fd: {queue_, writer_.readFd})
            if(fd >= 0)
                close(fd);
    }

    // Waits for what is in the queue, at most until then.
    void finish(Clock::time_point until)
    {
        if(queue_ >= 0)
            close(queue_);
        queue_ = -1;
        if(writer_.readFd < 0)
            return;
        pollfd ended{writer_.readFd, POLLIN, 0};
        std::chrono::milliseconds left;
        do left = std::max(std::chrono::ceil<std::chrono::milliseconds>(until - Clock::now()), 0ms);
        while(poll(&ended, 1, static_cast<int>(left.count())) < 0 && errno == EINTR);
        endChild(writer_);
    }

private:
    ChildProcess writer_;
    int queue_ = -1;
};

// For a process that calls the visor: what the client library logs is lost
// when it would have to wait. The new descriptor has settings of its own, so
// the one of the command stays as it is.
void logWithoutWaiting()
{
    struct stat info
    {
    };
    if(fstat(STDERR_FILENO, &info) == 0 && S_ISREG(info.st_mode))
        return;
    int log = open("/proc/self/fd/2", O_WRONLY | O_NONBLOCK | O_NOCTTY | O_CLOEXEC);
    if(log < 0) // such as a socket
        log = open("/dev/null", O_WRONLY | O_CLOEXEC);
    if(log < 0)
        return;
    dup2(log, STDOUT_FILENO);
    dup2(log, STDERR_FILENO);
    close(log);
}

// From now on a write of this process that has to wait ends after a second at
// most, whatever it writes to. Standard error can belong to another user, and
// then it cannot be opened again to get a descriptor that does not wait.
void interruptWrites()
{
    struct sigaction action
    {
    };
    action.sa_handler = [](int) {}; // without SA_RESTART
    sigaction(SIGALRM, &action, nullptr);
    auto const alarm = setOf({SIGALRM});
    sigprocmask(SIG_UNBLOCK, &alarm, nullptr);
    // Again each second, in case one comes before the write has begun.
    itimerval const second{{1, 0}, {1, 0}};
    setitimer(ITIMER_REAL, &second, nullptr);
}

// One contact with the visor, in a child process.
class VisorCall
{
public:
    VisorCall() = default;
    VisorCall(VisorCall const&) = delete;
    ~VisorCall() { cancel(); }

    // A process whose first Connect got no answer can never connect again, so
    // every call has a process of its own.
    void start(std::function<Reply()> const& call, std::chrono::milliseconds limit)
    {
        cancel();
        started_ = Clock::now();
        giveUp_ = started_ + limit;
        child_ = startInChild(
                [&]
                {
                    Reply reply;
                    try
                    {
                        reply = call();
                    }
                    catch(std::exception const& error)
                    {
                        reply.answer = Answer::Broken;
                        reply.setReason(error.what());
                    }
                    return std::string(reinterpret_cast<char const*>(&reply), sizeof(reply));
                });
    }

    int descriptor() const { return child_.readFd; }
    Clock::time_point started() const { return started_; }
    Clock::time_point giveUp() const { return giveUp_; }

    // The reply when it is there, or one without an answer when there will be none.
    std::optional<Reply> reply()
    {
        Reply reply;
        reply.answer = Answer::Broken;
        pollfd ready{child_.readFd, POLLIN, 0};
        if(child_.readFd < 0)
            reply.setReason("Could not start a process for the call to the visor.");
        else if(poll(&ready, 1, 0) > 0)
        {
            Reply got;
            if(read(child_.readFd, &got, sizeof(got)) == sizeof(got) && got.answer <= Answer::Broken)
                reply = got;
            else
                reply.setReason("The call to the visor ended without an answer.");
        }
        else if(Clock::now() < giveUp_)
            return std::nullopt;
        else // The calls of the client end by themselves before this.
            reply.setReason("The call to the visor took too long.");
        // A call that was stopped can say this when it goes on.
        if(reply.answer == Answer::NoAnswer && Clock::now() >= giveUp_)
            reply.answer = Answer::Broken;
        cancel();
        return reply;
    }

    void cancel()
    {
        if(child_.readFd >= 0)
            endChild(child_);
    }

private:
    ChildProcess child_;
    Clock::time_point started_, giveUp_;
};

class Runner
{
public:
    Runner(Options const& options, RpcTimeoutPolicy const& policy, Clock::time_point until)
        : options_(options)
        , until_(until)
    {
        controlLimit_ = callLimit(policy);
        // Two more calls, and the times of TaskClaims::finish: 15 s for reaching
        // the visor and the keeper, three durable writes of 10 s, three others.
        auto writes = policy;
        writes.control_ms = policy.append_ms;
        finishLimit_ = 2 * controlLimit_ + callLimit(writes) + 37s;
    }

    int run()
    {
        if(!forkCommand())
        {
            sayRun(std::string("The command was not started. ") + std::strerror(errno) + ".");
            return static_cast<int>(RunExit::Unknown);
        }
        messages_.start({go_, signals_, terminal_});
        auto const refused = waitForStart();
        if(!refused)
            code_ = supervise();
        call_.cancel();
        takeTerminal();
        if(refused)
        {
            // The process still waits and is not the command yet.
            kill(command_, SIGKILL);
            while(waitpid(command_, nullptr, 0) < 0 && errno == EINTR) {}
        }
        messages_.finish(Clock::now() + lastMessages);
        return refused.value_or(code_);
    }

private:
    enum class Calling
    {
        Nothing,
        Extend,
        List,
        Finish
    };

    // The command waits in its process until it is let go. It is forked before
    // the first call to the visor and so inherits nothing from any call.
    bool forkCommand()
    {
        auto watched = setOf({SIGCHLD});
        for(int number: {SIGTERM, SIGINT, SIGHUP, SIGQUIT, SIGUSR1, SIGUSR2})
        {
            // A signal ignored from the start, as nohup does, is ignored by the command too.
            struct sigaction action
            {
            };
            if(sigaction(number, nullptr, &action) != 0 || action.sa_handler != SIG_IGN)
                sigaddset(&watched, number);
        }
        terminal_ = open("/dev/tty", O_RDWR | O_CLOEXEC);
        if(terminal_ >= 0)
        {
            sigaddset(&watched, SIGTSTP);
            sigaddset(&watched, SIGCONT);
        }
        auto blocked = watched;
        // Without this, giving the terminal back would stop this process.
        sigaddset(&blocked, SIGTTOU);
        // The calls to the visor inherit the mask. A scheduler that signals
        // every process of a job so does not end the one that saves the outcome.
        sigset_t oldMask;
        sigprocmask(SIG_BLOCK, &blocked, &oldMask);
        // Where SIGCHLD is ignored the system forgets the exit code.
        struct sigaction standard
        {
        }, oldChild{};
        standard.sa_handler = SIG_DFL;
        sigaction(SIGCHLD, &standard, &oldChild);

        signals_ = signalfd(-1, &watched, SFD_CLOEXEC | SFD_NONBLOCK);
        int go[2];
        if(signals_ < 0 || pipe2(go, O_CLOEXEC) != 0)
            return false;
        std::vector<char*> command;
        for(auto const& argument: options_.commandArgs) command.push_back(const_cast<char*>(argument.c_str()));
        command.push_back(nullptr);
        command_ = fork();
        if(command_ < 0)
            return false;
        if(command_ == 0)
        {
            setpgid(0, 0);
            close(go[1]);
            sigaction(SIGCHLD, &oldChild, nullptr);
            sigprocmask(SIG_SETMASK, &oldMask, nullptr);
            char byte;
            ssize_t got;
            do got = read(go[0], &byte, 1);
            while(got < 0 && errno == EINTR);
            if(got != 1)
                _exit(0); // run has ended or will not start the command.
            execvp(command[0], command.data());
            auto const error = errno;
            // A closed or a full standard error must not change the exit code.
            std::signal(SIGPIPE, SIG_IGN);
            interruptWrites();
            // A pipe takes up to 4096 bytes as a whole or not at all.
            auto name = visible(options_.commandArgs[0]);
            if(name.size() > 3000)
                name = name.substr(0, 3000) + "...";
            sayRun("Cannot start " + name + ": " + std::strerror(error));
            _exit(error == ENOENT ? 127 : 126);
        }
        setpgid(command_, command_); // Both do it, because either can be first.
        close(go[0]);
        go_ = go[1];
        // A closed standard error must not end run while the command works.
        std::signal(SIGPIPE, SIG_IGN);
        // Native libraries write to standard output, which belongs to the command.
        dup2(STDERR_FILENO, STDOUT_FILENO);
        return true;
    }

    void contact(std::function<Reply(Options const&)> const& call, std::chrono::milliseconds limit)
    {
        call_.start(
                [&]
                {
                    // The command that waits must see its pipe close when run ends.
                    for(int fd: {go_, signals_, terminal_})
                        if(fd >= 0)
                            close(fd);
                    messages_.closeInChild();
                    logWithoutWaiting();
                    return call(options_);
                },
                limit);
    }

    // The exit code if a signal came that ends run before the start.
    std::optional<int> signalBeforeStart()
    {
        while(auto const number = nextSignal())
        {
            if(*number == SIGTSTP)
                stopSelf();
            else if(*number != SIGCHLD && *number != SIGCONT)
            {
                messages_.say("The command was not started because of signal " + std::to_string(*number) + ".");
                return 128 + *number;
            }
        }
        return std::nullopt;
    }

    // Lets the command go. Gives an exit code if it must not start.
    std::optional<int> waitForStart()
    {
        ConfirmRule const rule(until_);
        contact(extendClaim, controlLimit_);
        std::optional<Clock::time_point> again;
        for(;;)
        {
            wait(again);
            if(auto const code = signalBeforeStart())
                return code;
            if(again)
            {
                if(Clock::now() >= *again)
                {
                    again.reset();
                    contact(extendClaim, controlLimit_);
                }
                continue;
            }
            auto const reply = call_.reply();
            if(!reply)
                continue;
            std::string const why = reply->reason;
            switch(reply->answer)
            {
                case Answer::Current:
                    extended_ = true;
                    // From before the question, so that a slow answer does
                    // not lengthen the task claim.
                    asked_ = askedAt(*reply);
                    until_ = deadlineAfter(asked_, Nanoseconds{reply->left});
                    return letGo(until_);
                case Answer::NoAnswer:
                case Answer::Broken:
                    break;
                case Answer::Unknown:
                    return notStarted(RunExit::Unknown, why);
                default:
                    return notStarted(RunExit::Refused, why);
            }
            switch(rule.next(call_.started(), reply->answer == Answer::NoAnswer))
            {
                case ConfirmRule::Next::Ask:
                    again = Clock::now() + confirmPause;
                    break;
                case ConfirmRule::Next::StartUnconfirmed:
                    return letGo(rule.marginUntil(),
                                 "The task claim is not confirmed, but its time is not over. The command starts. " +
                                         why);
                case ConfirmRule::Next::Unknown:
                    return notStarted(RunExit::Unknown, why);
            }
        }
    }

    static Clock::time_point askedAt(Reply const& reply) { return Clock::time_point(Clock::duration(reply.asked)); }

    int notStarted(RunExit code, std::string const& why)
    {
        messages_.say("The command was not started. " + why);
        return static_cast<int>(code);
    }

    std::optional<int> letGo(Clock::time_point before, std::string const& warning = {})
    {
        if(commandEnded())
        {
            messages_.say("The command was not started. Its process was ended from outside.");
            return code_;
        }
        // One that came while the answer was read.
        if(auto const code = signalBeforeStart())
            return code;
        giveTerminal();
        // This process may have been stopped since the visor answered.
        if(Clock::now() >= before)
            return notStarted(RunExit::Unknown, "Too little time was left on the task claim.");
        if(!warning.empty())
            messages_.say(warning);
        [[maybe_unused]] auto const written = write(go_, "", 1);
        close(go_);
        go_ = -1;
        return std::nullopt;
    }

    // Gives the exit code of run.
    int supervise()
    {
        answered_ = extended_;
        nextCheck_ = Clock::now() + options_.checkEvery;
        for(;;)
        {
            wait(wakeAt());
            while(auto const number = nextSignal()) passOn(*number);
            watchCommand();
            if(stopping_)
            {
                if(groupEnded())
                    return code_;
                continue;
            }
            if(calling_ == Calling::Finish)
            {
                if(auto const reply = call_.reply(); reply && saved(*reply))
                    return code_;
            }
            else if(calling_ != Calling::Nothing)
            {
                if(auto const reply = call_.reply())
                    checked(*reply);
            }
            else if(Clock::now() >= *wakeAt())
            {
                if(!ended_)
                    check();
                // This process may have been stopped since the last try.
                else if(Clock::now() < finishUntil_)
                    finish();
                else
                {
                    messages_.say("The outcome of the command was not saved. The time for it is over.");
                    return code_;
                }
            }
        }
    }

    // When there is something to do without a signal or an answer.
    std::optional<Clock::time_point> wakeAt() const
    {
        if(stopping_)
            return Clock::now() + groupPoll;
        if(calling_ != Calling::Nothing)
            return std::nullopt;
        if(ended_)
            return nextFinish_;
        // Ask when the time is over too: without an answer the command ends then.
        // If the last answered question came later, the visor has said so already.
        return asked_ < until_ ? std::min(nextCheck_, until_) : nextCheck_;
    }

    void check()
    {
        nextCheck_ = Clock::now() + options_.checkEvery;
        if(extended_)
            return askList();
        // As long as the visor has not confirmed the number, the check is
        // another try to extend.
        calling_ = Calling::Extend;
        contact(extendClaim, controlLimit_);
    }

    void askList()
    {
        calling_ = Calling::List;
        contact(askForClaim, controlLimit_);
    }

    void checked(Reply const& reply)
    {
        bool const extending = calling_ == Calling::Extend;
        calling_ = Calling::Nothing;
        if(reply.answer == Answer::Lost)
            return stop(RunExit::ClaimLost, "The task claim was lost.");
        // The visor answered, but did not say who holds the task. The list can.
        // The next check tries to extend again, because the cause can pass.
        if(extending && (reply.answer == Answer::Refused || reply.answer == Answer::Unknown))
            return askList();
        // A task claim that was finished with its own number is still the current
        // one. The command goes on, and its outcome replaces the earlier one.
        if(reply.answer == Answer::Current || reply.answer == Answer::Finished)
        {
            answered_ = true;
            extended_ = extended_ || extending;
            asked_ = askedAt(reply);
            if(reply.leftKnown)
                until_ = deadlineAfter(asked_, Nanoseconds{reply.left});
            return;
        }
        std::string const why = reply.answer == Answer::NobodyHolds
                                        ? "The visor does not know the task claim."
                                        : std::string("The task claim could not be checked. ") + reply.reason;
        if(Clock::now() >= until_)
            return stop(RunExit::TimeEnded, "The time of the task claim is over. " + why);
        if(answered_)
            messages_.say(why + " The command goes on until the time of the task claim is over, unless someone else "
                                "claims the task.");
        answered_ = false;
    }

    void stop(RunExit code, std::string const& why)
    {
        code_ = static_cast<int>(code);
        endGroup();
        messages_.say(why + " The command is ended.");
    }

    void finish()
    {
        calling_ = Calling::Finish;
        contact([this](Options const& options) { return finishClaim(options, outcome_, lastFinish_); }, finishLimit_);
    }

    // True when run can end.
    bool saved(Reply const& reply)
    {
        calling_ = Calling::Nothing;
        std::string const why = reply.reason;
        if(reply.answer == Answer::NoAnswer || reply.answer == Answer::Unknown || reply.answer == Answer::Broken)
        {
            if(reply.recordWritten)
                lastFinish_ = reply;
            nextFinish_ = Clock::now() + pauseBetweenTries;
            if(nextFinish_ < finishUntil_)
            {
                if(!saidSaving_)
                    messages_.say("The command has ended; trying to save its outcome for up to 5 minutes. " + why);
                saidSaving_ = true;
                return false;
            }
        }
        // Someone else has the task now, so nothing of the command may go on.
        if(reply.answer == Answer::Lost)
            endGroup();
        if(reply.answer != Answer::Current)
            messages_.say("The outcome of the command was not saved. " + why);
        else if(!why.empty())
            messages_.say("The outcome of the command was saved. " + why);
        return reply.answer != Answer::Lost;
    }

    void wait(std::optional<Clock::time_point> until)
    {
        if(call_.descriptor() >= 0)
            until = until ? std::min(*until, call_.giveUp()) : call_.giveUp();
        // With nothing to wait for, the call could not even be started.
        int milliseconds = 0;
        if(until)
        {
            auto const left = std::chrono::ceil<std::chrono::milliseconds>(*until - Clock::now()).count();
            milliseconds = static_cast<int>(std::clamp<int64_t>(left, 0, 3600000));
        }
        std::array<pollfd, 2> ready{{{signals_, POLLIN, 0}, {call_.descriptor(), POLLIN, 0}}};
        poll(ready.data(), ready.size(), milliseconds);
    }

    std::optional<int> nextSignal()
    {
        signalfd_siginfo info;
        if(read(signals_, &info, sizeof(info)) != sizeof(info))
            return std::nullopt;
        return static_cast<int>(info.ssi_signo);
    }

    void passOn(int number)
    {
        // While run ends the command, the stop key must not stop run.
        if(number == SIGCHLD || (number == SIGTSTP && stopping_))
            return;
        if(number == SIGCONT)
        {
            // The shell has put the job in the foreground or lets it go on behind.
            if(!ended_)
                continueCommand();
        }
        else if(number == SIGTSTP && ended_)
            stopSelf();
        else
            kill(-command_, number);
    }

    void watchCommand()
    {
        if(ended_)
            return;
        if(commandEnded())
        {
            ended_ = true;
            takeTerminal();
            if(stopping_)
                return;
            // The outcome counts more than an answer that is still on its way.
            call_.cancel();
            finishUntil_ = Clock::now() + saveLongest;
            finish();
        }
        else if(siginfo_t info{};
                terminal_ >= 0 && waitid(P_PID, command_, &info, WSTOPPED | WNOHANG) == 0 && info.si_pid != 0)
        {
            if(stopping_)
                kill(-command_, SIGCONT);
            else
                stopWithCommand();
        }
    }

    // The process of the command is not waited for to the end. As long as it is
    // a zombie, its id and the id of its group cannot belong to anyone else.
    bool commandEnded()
    {
        siginfo_t info{};
        if(waitid(P_PID, command_, &info, WEXITED | WNOHANG | WNOWAIT) != 0 || info.si_pid == 0)
            return false;
        bool const exited = info.si_code == CLD_EXITED;
        // When run ends the command, the code says why.
        if(!stopping_)
            code_ = exited ? info.si_status : 128 + info.si_status;
        if(!exited || info.si_status != 0)
            outcome_ = {TaskClaimState::Failed, (exited ? "exit:" : "signal:") + std::to_string(info.si_status)};
        return true;
    }

    void endGroup()
    {
        stopping_ = true;
        killAt_ = Clock::now() + options_.killAfter;
        kill(-command_, SIGTERM);
        kill(-command_, SIGCONT); // A stopped process gets SIGTERM only when it goes on.
    }

    // Also ends what the command started and left behind in its group.
    bool groupEnded()
    {
        if(ended_ && !groupRuns(command_))
            return true;
        auto const now = Clock::now();
        if(now < killAt_)
            return false;
        kill(-command_, SIGKILL);
        if(now < killAt_ + afterKill)
            return false;
        messages_.say("Processes of the command are still there after SIGKILL.");
        return true;
    }

    bool inForeground() const { return terminal_ >= 0 && tcgetpgrp(terminal_) == getpgrp(); }

    void giveTerminal()
    {
        if(inForeground())
            tcsetpgrp(terminal_, command_);
    }

    void takeTerminal()
    {
        if(terminal_ >= 0 && tcgetpgrp(terminal_) == command_)
            tcsetpgrp(terminal_, getpgrp());
    }

    void continueCommand()
    {
        giveTerminal();
        kill(-command_, SIGCONT);
    }

    // The command was stopped, by Ctrl-Z or because it reads the terminal from
    // the background. The shell knows only the group of run, so that stops too.
    void stopWithCommand()
    {
        takeTerminal();
        // If nothing could stop run, no shell will let the command go on. In the
        // background it would only be stopped again.
        if(stopSelf() || inForeground())
            continueCommand();
    }

    // Stops the group of run, as Ctrl-Z would. Returns after SIGCONT with true.
    // Without a shell that could send it the system drops SIGTSTP: false.
    static bool stopSelf()
    {
        auto const stop = setOf({SIGTSTP}), goOn = setOf({SIGCONT});
        kill(0, SIGTSTP);
        // The signal is blocked, so it is delivered between these two calls.
        sigprocmask(SIG_UNBLOCK, &stop, nullptr);
        sigprocmask(SIG_BLOCK, &stop, nullptr);
        timespec const now{};
        return sigtimedwait(&goOn, nullptr, &now) == SIGCONT;
    }

    Options const& options_;
    std::chrono::milliseconds controlLimit_{}, finishLimit_{};
    // The end of the task claim as far as it is known.
    Clock::time_point until_;
    // When the visor was asked the last question that it answered.
    Clock::time_point asked_;
    pid_t command_ = -1;
    int go_ = -1, signals_ = -1;
    int terminal_ = -1; // -1 without a controlling terminal
    Messages messages_; // before call_, so that it ends after it
    VisorCall call_;
    Calling calling_ = Calling::Nothing;
    // extended_: the visor has confirmed the number, so checks ask the list.
    // answered_: the last check was answered.
    bool extended_ = false, answered_ = false;
    bool ended_ = false, stopping_ = false, saidSaving_ = false;
    int code_ = 0;
    Outcome outcome_;
    Reply lastFinish_;
    Clock::time_point nextCheck_, nextFinish_, finishUntil_, killAt_;
};
} // namespace

void sayRun(std::string const& text)
{
    // One write, so that lines of the command do not split it.
    auto const line = "chronolog-claim run: " + text + "\n";
    [[maybe_unused]] auto const written = write(STDERR_FILENO, line.data(), line.size());
}

int runCommand(Options const& options)
{
    auto const policy = loadConfig(options).PORTAL_CONF.RPC_POLICY;
    // Reads the wall clock once. From here on only the steady clock counts.
    auto const until = claimEnd(options.until);
    return Runner(options, policy, until).run();
}
} // namespace chronolog::claim_cli
