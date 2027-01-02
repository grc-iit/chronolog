#ifndef CHRONOLOG_TASK_CLAIMS_H
#define CHRONOLOG_TASK_CLAIMS_H

#include <chrono>

#include "TaskClaim.h"

namespace chronolog
{
class Client;
class PythonTaskClaims;

enum class TaskAnswer : uint8_t
{
    Start = 1,
    StartUnconfirmed,
    AlreadyYours,
    Held,
    Done,
    FailedBefore,
    Lost,
    Unknown,
    Refused
};

struct TaskResult
{
    TaskAnswer answer = TaskAnswer::Unknown;
    int status = CL_ERR_UNKNOWN;
    std::string task, request_id, reason;
    uint64_t now = 0;
    std::optional<TaskClaim> claim, previous;
    std::optional<EventId> outcome_record;
    bool record_missing = false;
};

struct StartTask
{
    std::string task, holder;
    uint64_t seconds = 600;
    std::string note, request_id;
    uint64_t after = 0;
    bool look_up = true;
};

struct FinishTask
{
    std::string task;
    uint64_t number = 0;
    TaskClaimState outcome = TaskClaimState::Done;
    std::optional<EventId> result;
    std::string text, error_type;
};

struct TaskClaimsTiming
{
    std::chrono::milliseconds ask_for{60000}, look_up_for{30000}, confirm_first{30000}, confirm_longest{300000},
            pause{1000};
    // The longest first read of a lookup. A player that is just starting can
    // lose a read. After a read without an answer the next one gets all that is
    // left of look_up_for, for a player that is only slow.
    std::chrono::milliseconds read_for{10000};
};

// Calls may run concurrently. The Client must outlive this helper. The helper
// acquires task.outcomes as needed and leaves it acquired. Synchronize finish
// with ReleaseStory of task.outcomes and Disconnect, as for a StoryHandle write.
// While start acquires task.outcomes, Disconnect or ReleaseStory of
// task.outcomes can return CL_ERR_OUTCOME_UNCONFIRMED; the client is then still
// connected and the call should be repeated.
class TaskClaims
{
public:
    TaskClaims(Client&, std::string chronicle, TaskClaimsTiming = {});

    // An in-flight control call can run past ask_for or look_up_for.
    // Finishing or releasing the task claim after the lookup uses its own
    // control call.
    // The lookup compares visor and writer times, so their host clocks must
    // agree within a few seconds.
    TaskResult start(StartTask const&);
    TaskResult finish(FinishTask const&);

    // valid_until is on the visor's clock and is compared with this host's
    // clock. A control call already in flight can run past the retry budget.
    TaskResult confirm(std::string const& task, uint64_t number, uint64_t seconds, uint64_t valid_until);

private:
    // The Python module can hand an answer on only some time after the call, so
    // it has to compare the time again. With Start and StartUnconfirmed these
    // set mayStartUntil to the time until which work may start, by the steady
    // clock. Otherwise they leave it as it is.
    friend class PythonTaskClaims;
    TaskResult startWithin(StartTask const&, std::chrono::steady_clock::time_point& mayStartUntil);
    TaskResult confirmWithin(std::string const& task,
                             uint64_t number,
                             uint64_t seconds,
                             uint64_t valid_until,
                             std::chrono::steady_clock::time_point& mayStartUntil);

    Client& client_;
    std::string chronicle_;
    TaskClaimsTiming timing_;
};
} // namespace chronolog

#endif
