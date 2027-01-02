#include "ClaimCommand.h"
#include "ClaimRun.h"

#include <cstdio>
#include <exception>
#include <optional>
#include <string>
#include <thread>

namespace
{
using namespace chronolog;
using namespace chronolog::claim_cli;

TaskClaimRequest claimRequest(Options const& options, uint64_t seconds, uint64_t after)
{
    auto holder = options.holder.empty() ? defaultHolder() : options.holder;
    return {options.chronicle,
            options.task,
            std::move(holder),
            seconds,
            options.note.value_or(""),
            options.requestId,
            after};
}

// Asks with one TaskClaims::start after the other, each for one answer, because
// the time of the task claim counts from before the call that gave it.
TaskResult startTask(Client& client,
                     StartTask input,
                     Options const& options,
                     std::chrono::milliseconds askFor,
                     Clock::time_point& claimEnds)
{
    TaskClaimsTiming once;
    auto const pause = once.pause;
    once.ask_for = std::chrono::milliseconds::zero();
    TaskClaims claims(client, options.chronicle, once);
    auto const askUntil = deadlineAfter(Clock::now(), askFor);
    for(;;)
    {
        auto const sent = Clock::now();
        auto result = claims.start(input);
        claimEnds = claimEnd(result, sent);
        // With a task claim the visor has answered, and something after that failed.
        bool const ask = noAnswer(result.status) && !result.claim && !result.request_id.empty();
        if(!ask || Clock::now() + pause >= askUntil)
            return result;
        // The same ID gets the same task claim if an earlier call was carried out.
        input.request_id = result.request_id;
        std::this_thread::sleep_for(pause);
        if(Clock::now() >= askUntil)
            return result;
    }
}

// Sets claimEnds for a success that says that the caller has the task claim.
TaskResult
changeClaim(Client& client, Options const& options, std::chrono::milliseconds askFor, Clock::time_point& claimEnds)
{
    TaskClaims claims(client, options.chronicle);
    auto const command = options.command;
    auto const& chronicle = options.chronicle;
    auto const& task = options.task;
    auto const number = options.number;
    if(command == "start")
    {
        auto request = claimRequest(options, options.seconds, options.after);
        return startTask(client,
                         {task,
                          request.holder,
                          request.seconds,
                          request.note,
                          request.request_id,
                          request.after,
                          options.lookUp},
                         options,
                         askFor,
                         claimEnds);
    }
    if(command == "finish")
        return claims.finish({task, number, options.outcome, options.result, options.text, options.errorType});
    auto const sent = Clock::now();
    if(command == "extend")
    {
        auto extended =
                fromReply(options, client.ExtendTaskClaim(chronicle, task, number, options.seconds, options.note));
        claimEnds = claimEnd(extended, sent);
        return extended;
    }
    if(command == "release")
        return fromReply(options, client.ReleaseTaskClaim(chronicle, task, number));

    bool const free = command == "free";
    auto taken = client.TakeOverTaskClaim(claimRequest(options, free ? 60 : options.seconds, number));
    if(!free || taken.status != CL_SUCCESS)
    {
        auto result = fromReply(options, std::move(taken), TaskAnswer::Start);
        claimEnds = claimEnd(result, sent);
        return result;
    }

    auto result = fromReply(options, client.ReleaseTaskClaim(chronicle, task, taken.claim->number));
    result.request_id = std::move(taken.request_id);
    result.previous = std::move(taken.previous);
    if(result.answer == TaskAnswer::Unknown)
    {
        if(!result.claim)
        {
            result.claim = std::move(taken.claim);
            result.now = taken.now;
        }
        result.reason = "The visor did not confirm release. The task is free after a minute.";
    }
    return result;
}
} // namespace

int main(int argc, char** argv)
{
    openStandardStreams();
    Options options;
    Output output;
    try
    {
        parseOptions(argc, argv, options);
        if(options.help)
        {
            if(!writeText(stdout, helpText()))
            {
                std::fprintf(stderr, "chronolog-claim: Could not write standard output.\n");
                return 4;
            }
            return 0;
        }
        if(options.command == "run")
            return runCommand(options);
        output = reserveOutput();
        TaskResult result;
        auto claimEnds = Clock::time_point::max();
        std::optional<TaskClaimList> list;
        if(options.command == "confirm")
        {
            result = confirmInChildren(options, claimEnds);
        }
        else if(options.command == "start" || options.command == "finish")
        {
            result = callConnected(
                    options,
                    options.command == "start" && options.lookUp && options.after == 0,
                    [&](Client& client, std::chrono::milliseconds left, Clock::time_point& ends)
                    { return changeClaim(client, options, left, ends); },
                    claimEnds);
        }
        else
        {
            auto client = makeClient(options, false);
            auto const status = client->Connect();
            if(status != CL_SUCCESS)
            {
                result = fromStatus(options, status);
                result.reason = std::string("Could not connect to the visor (") + to_string_client(status) + ").";
            }
            else
            {
                if(options.command == "list")
                {
                    list = client->ListTaskClaims(options.query);
                    result = fromStatus(options, list->status);
                }
                else
                {
                    result = changeClaim(*client, options, {}, claimEnds);
                }
                client->Disconnect();
            }
        }
        // Disconnect and the way from a child can take longer than the task claim lasts.
        refuseIfEnded(result, options.command, claimEnds);
        auto const code = exitCode(result, options.command);
        if(!printAnswer(output.get(), options, std::move(result), list ? &*list : nullptr))
        {
            std::fprintf(stderr, "chronolog-claim: Could not write standard output.\n");
            return code == 0 ? 4 : code;
        }
        // A full pipe can have held the answer until now.
        return code == 0 && Clock::now() >= claimEnds ? 4 : code;
    }
    catch(UsageError const& error)
    {
        if(options.command == "run")
        {
            sayRun(visible(error.what()) + ". See --help.");
            return static_cast<int>(RunExit::WrongUse);
        }
        if(options.json)
        {
            TaskResult result;
            result.answer = TaskAnswer::Refused;
            result.status = CL_ERR_INVALID_ARG;
            result.task = options.task;
            result.reason = error.what();
            if(!printAnswer(output ? output.get() : stdout, options, std::move(result)))
                std::fprintf(stderr, "chronolog-claim: Could not write standard output.\n");
        }
        else
        {
            std::fprintf(stderr, "chronolog-claim: %s. See --help.\n", visible(error.what()).c_str());
        }
        return 1;
    }
    catch(std::exception const& error)
    {
        if(options.command == "run")
        {
            sayRun(visible(error.what()));
            return static_cast<int>(RunExit::Unknown);
        }
        TaskResult result;
        result.task = options.task;
        result.reason = error.what();
        if(!printAnswer(output ? output.get() : stdout, options, std::move(result)))
            std::fprintf(stderr, "chronolog-claim: Could not write standard output.\n");
        return 4;
    }
}
