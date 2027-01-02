#include "TaskClaims.h"
#include "ChronologClientImpl.h"

#include <algorithm>
#include <charconv>
#include <functional>
#include <limits>
#include <thread>

namespace chronolog
{
namespace
{
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
using Nanoseconds = std::chrono::duration<uint64_t, std::nano>;

std::string const outcomeStory = "task.outcomes";
constexpr auto lookupFreshness = Nanoseconds{60s};
constexpr auto confirmMargin = Nanoseconds{30s};
// After a quick restart of the visor a keeper registers again only with its next
// stats message, up to 10 s later. This must be longer than that interval and
// the registration, or the finish gives up its outcome record just before.
constexpr auto outcomeRetryTime = 15s;
constexpr uint32_t outcomeWriteAttempts = 3;

struct TestClock
{
    std::function<Clock::time_point()> now;
    std::function<uint64_t()> wall;
    std::function<void(std::chrono::milliseconds)> pause;
    uint32_t writeTimeoutMs = 0;
};

thread_local TestClock testClock;

Clock::time_point steadyNow() { return testClock.now ? testClock.now() : Clock::now(); }

uint64_t wallNow()
{
    if(testClock.wall)
        return testClock.wall();
    return std::chrono::duration_cast<Nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

template <typename Duration>
Clock::time_point deadlineAfter(Clock::time_point start, Duration budget)
{
    if(budget <= Duration::zero())
        return start;
    if(budget > std::chrono::duration_cast<Duration>(Clock::duration::max()))
        return Clock::time_point::max();
    auto duration = std::chrono::duration_cast<Clock::duration>(budget);
    return start > Clock::time_point::max() - duration ? Clock::time_point::max() : start + duration;
}

void pauseFor(std::chrono::milliseconds delay)
{
    delay = std::max(delay, 0ms);
    if(testClock.pause)
        testClock.pause(delay);
    else
        std::this_thread::sleep_for(delay);
}

bool pauseBefore(Clock::time_point deadline, std::chrono::milliseconds pause)
{
    auto now = steadyNow();
    if(now >= deadline)
        return false;
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    if(remaining <= 0ms || remaining <= pause)
        return false;
    pauseFor(pause);
    return steadyNow() < deadline;
}

bool noAnswer(int status)
{
    return status == CL_ERR_OUTCOME_UNCONFIRMED || status == CL_ERR_DEADLINE_EXCEEDED ||
           status == CL_ERR_RPC_CAPACITY || status == CL_ERR_NO_CONNECTION ||
           // The visor is shutting down, for example in a restart. It sends this
           // before it changes anything, and it says nothing about the task.
           status == CL_ERR_SHUTDOWN_INCOMPLETE;
}

TaskAnswer unconfirmedOrRefused(int status)
{
    switch(status)
    {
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

bool claimLost(int status)
{
    return status == CL_ERR_TASK_CLAIM_LOST || status == CL_ERR_NOT_EXIST || status == CL_ERR_TASK_CLAIM_HELD ||
           status == CL_ERR_TASK_DONE || status == CL_ERR_TASK_FAILED_BEFORE;
}

TaskResult resultFromReply(std::string const& task, TaskClaimReply reply)
{
    TaskResult result;
    result.task = task;
    result.status = reply.status;
    result.now = reply.now;
    result.claim = std::move(reply.claim);
    result.previous = std::move(reply.previous);
    result.request_id = std::move(reply.request_id);
    return result;
}

void classifyClaimRefusal(TaskResult& result, bool own)
{
    switch(result.status)
    {
        case CL_ERR_TASK_CLAIM_HELD:
            result.answer = own ? TaskAnswer::AlreadyYours : TaskAnswer::Held;
            result.reason = own ? "You already hold the task claim." : "Another holder has the task claim.";
            break;
        case CL_ERR_TASK_DONE:
            result.answer = TaskAnswer::Done;
            result.reason = "The task is already done.";
            break;
        case CL_ERR_TASK_FAILED_BEFORE:
            result.answer = TaskAnswer::FailedBefore;
            result.reason = "The task failed before.";
            break;
        case CL_ERR_TASK_CLAIM_LOST:
            result.reason = "The task claim ended before it could be confirmed.";
            break;
        default:
            result.answer = unconfirmedOrRefused(result.status);
            result.reason = result.answer == TaskAnswer::Refused ? "The visor refused the task claim."
                                                                 : "The visor did not confirm the task claim.";
            break;
    }
}

TaskAnswer outcomeAnswer(TaskClaimState outcome)
{
    return outcome == TaskClaimState::Done ? TaskAnswer::Done : TaskAnswer::FailedBefore;
}

struct EarlierOutcome
{
    TaskClaimState state;
    EventId record, result;
};

std::optional<EarlierOutcome>
findOutcome(std::vector<Event> const& events, std::string const& chronicle, std::string const& task, uint64_t ownNumber)
{
    std::optional<EarlierOutcome> earlier;
    uint64_t highest = 0;
    for(auto const& event: events)
    {
        auto fields = event.fields();
        auto name = fields.attributes.find("task.name");
        auto claimNumber = fields.attributes.find("task.claim_number");
        if(name == fields.attributes.end() || name->second != task || claimNumber == fields.attributes.end() ||
           (fields.kind != "task.done" && fields.kind != "task.failed"))
            continue;
        auto const& value = claimNumber->second;
        uint64_t number;
        auto end = value.data() + value.size();
        auto parsed = std::from_chars(value.data(), end, number);
        if(parsed.ec != std::errc{} || parsed.ptr != end || number == 0 || number == ownNumber || number < highest)
            continue;
        EventId record{chronicle, outcomeStory, event.time(), event.client_id(), event.index()};
        if(number == highest && earlier && !(earlier->record < record))
            continue;
        auto link = std::find_if(fields.links.begin(),
                                 fields.links.end(),
                                 [](auto const& link) { return link.type == "result"; });
        auto state = fields.kind == "task.done" ? TaskClaimState::Done : TaskClaimState::Failed;
        highest = number;
        earlier = EarlierOutcome{state, record, link == fields.links.end() ? record : link->target};
    }
    return earlier;
}

// After a restart ChronoLog can be without keepers for a moment. AcquireStory
// can be repeated then, and an append refused with this code sent nothing.
bool retryOutcomePreparation(int status)
{
    return noAnswer(status) || status == CL_ERR_NOT_ACQUIRED || status == CL_ERR_NO_KEEPERS;
}

bool retryLookup(int status)
{
    // The player may still be starting. A replay changes nothing, so it can be repeated.
    return retryOutcomePreparation(status) || status == CL_ERR_PARTIAL_RESULT || status == CL_ERR_QUERY_TIMED_OUT ||
           status == CL_ERR_NO_PLAYERS;
}

TaskResult invalidInput(std::string const& task, char const* reason)
{
    TaskResult answer;
    answer.task = task;
    answer.answer = TaskAnswer::Refused;
    answer.status = CL_ERR_INVALID_ARG;
    answer.reason = reason;
    return answer;
}
} // namespace

namespace task_claims_test
{
// The native peer tests replace time only on the thread that calls the helper.
void setTiming(std::function<Clock::time_point()> now,
               std::function<uint64_t()> wall,
               std::function<void(std::chrono::milliseconds)> pause,
               uint32_t writeTimeoutMs)
{
    testClock = {std::move(now), std::move(wall), std::move(pause), writeTimeoutMs};
}
} // namespace task_claims_test

TaskClaims::TaskClaims(Client& client, std::string chronicle, TaskClaimsTiming timing)
    : client_(client)
    , chronicle_(std::move(chronicle))
    , timing_(timing)
{}

TaskResult TaskClaims::start(StartTask const& input)
{
    Clock::time_point mayStartUntil;
    return startWithin(input, mayStartUntil);
}

TaskResult TaskClaims::startWithin(StartTask const& input, Clock::time_point& mayStartUntil)
{
    auto askUntil = deadlineAfter(steadyNow(), timing_.ask_for);
    TaskClaimRequest
            request{chronicle_, input.task, input.holder, input.seconds, input.note, input.request_id, input.after};
    Clock::time_point sent;
    TaskClaimReply reply;
    do {
        sent = steadyNow();
        reply = client_.ClaimTask(request);
        // ClaimTask creates the ID before sending the first request.
        request.request_id = reply.request_id;
    } while(noAnswer(reply.status) && !request.request_id.empty() && pauseBefore(askUntil, timing_.pause));

    auto own = reply.own;
    // Count elapsed time from the send so a slow reply cannot extend the task claim.
    auto claimUntil = deadlineAfter(sent, Nanoseconds{reply.left()});
    auto answer = resultFromReply(input.task, std::move(reply));
    if(answer.status != CL_SUCCESS)
    {
        classifyClaimRefusal(answer, own);
        return answer;
    }

    auto number = answer.claim->number;
    auto releaseUnknown = [&](int status, std::string reason, char const* hint = "")
    {
        auto release = client_.ReleaseTaskClaim(chronicle_, input.task, number);
        if(release.status == CL_SUCCESS)
        {
            answer.claim = std::move(release.claim);
            answer.now = release.now;
        }
        else if(release.status != CL_ERR_TASK_CLAIM_LOST && release.status != CL_ERR_NOT_EXIST)
            reason += " and the task claim may still be held until it expires";
        answer.status = status;
        answer.reason = std::move(reason) + "." + hint;
        return answer;
    };

    if(steadyNow() >= claimUntil)
        return releaseUnknown(CL_ERR_TASK_CLAIM_LOST, "The task claim expired before work could start");

    if(!input.look_up || input.after != 0)
    {
        answer.answer = TaskAnswer::Start;
        mayStartUntil = claimUntil;
        return answer;
    }

    if(!client_.chronologClientImpl->context()->readerMode)
        return releaseUnknown(CL_ERR_NOT_READER_MODE, "A reader client is required to look up earlier outcomes");

    auto claimedAt = answer.claim->claimed_at;
    uint64_t required = claimedAt - std::min(claimedAt, lookupFreshness.count());
    if(answer.previous && answer.previous->state == TaskClaimState::Expired)
        required = std::max(required, answer.previous->until);
    // The holder of a released claim may have written an outcome until the claim
    // ended. The release left until as it was and its time is not stored, but the
    // claim ended before the new one began.
    if(answer.previous && answer.previous->state == TaskClaimState::Released)
        required = std::max(required, std::min(answer.previous->until, claimedAt));

    auto lookUpUntil = deadlineAfter(steadyNow(), timing_.look_up_for);
    // Whether a longer task claim would leave time for one more read at least.
    bool const claimIsShort = deadlineAfter(claimUntil, timing_.pause) <= lookUpUntil;
    lookUpUntil = std::min(lookUpUntil, claimUntil);
    EventPredicate predicate{{"task.done", "task.failed"}, {}, {{"task.name", input.task}}, {}, {}};
    std::vector<Event> events;
    int status = CL_ERR_QUERY_TIMED_OUT;
    bool readWithoutAnswer = false;
    while(steadyNow() < lookUpUntil)
    {
        status = client_.AcquireStory(chronicle_, outcomeStory).first;
        if(status == CL_SUCCESS)
        {
            auto readStarted = Clock::now();
            auto remaining = lookUpUntil - (testClock.now ? steadyNow() : readStarted);
            if(remaining <= Clock::duration::zero())
            {
                status = CL_ERR_QUERY_TIMED_OUT;
                break;
            }
            if(!readWithoutAnswer)
                remaining = std::min<Clock::duration>(remaining, timing_.read_for);
            ReplayInfo info;
            status = client_.chronologClientImpl->replay_story_vector(chronicle_,
                                                                      outcomeStory,
                                                                      0,
                                                                      std::numeric_limits<uint64_t>::max(),
                                                                      predicate,
                                                                      events,
                                                                      &info,
                                                                      readStarted,
                                                                      deadlineAfter(readStarted, remaining));
            readWithoutAnswer = status == CL_ERR_QUERY_TIMED_OUT;
            if(status == CL_SUCCESS)
            {
                if(info.complete_through != 0 && info.complete_through >= required)
                    break;
                status = CL_ERR_PARTIAL_RESULT;
            }
        }
        if(!retryLookup(status) || !pauseBefore(lookUpUntil, timing_.pause))
            break;
    }
    // After an error that is not retried more time would not have helped.
    auto hint = claimIsShort && (status == CL_SUCCESS || retryLookup(status))
                        ? " A longer task claim gives the lookup more time."
                        : "";
    if(status != CL_SUCCESS)
    {
        if(steadyNow() >= claimUntil)
            return releaseUnknown(CL_ERR_TASK_CLAIM_LOST, "The task claim expired during the outcome lookup", hint);
        return releaseUnknown(status, "The outcome lookup could not confirm a complete read", hint);
    }

    auto earlier = findOutcome(events, chronicle_, input.task, number);
    if(!earlier && steadyNow() < claimUntil)
    {
        // Someone can have released the claim or taken the task over during the
        // lookup. Without an answer the claim counts as held: the visor
        // confirmed it, and its time is not over.
        auto listed = client_.ListTaskClaims({chronicle_, input.task, true, {}, "", 1});
        bool const held = std::any_of(listed.claims.begin(),
                                      listed.claims.end(),
                                      [&](auto const& claim) {
                                          return claim.number == number && claim.task == input.task &&
                                                 claim.state == TaskClaimState::Held;
                                      });
        // A visor that does not know the claim can give the task to someone else.
        if(listed.status == CL_ERR_NOT_EXIST || (listed.status == CL_SUCCESS && !held))
        {
            answer.claim.reset();
            answer.now = listed.now;
            answer.status = CL_ERR_TASK_CLAIM_LOST;
            answer.reason = "The task claim ended during the outcome lookup.";
            return answer;
        }
    }
    if(steadyNow() >= claimUntil)
        return releaseUnknown(CL_ERR_TASK_CLAIM_LOST, "The task claim expired during the outcome lookup", hint);
    if(!earlier)
    {
        answer.answer = TaskAnswer::Start;
        mayStartUntil = claimUntil;
        return answer;
    }

    auto finish = client_.FinishTaskClaim(chronicle_,
                                          input.task,
                                          number,
                                          earlier->state,
                                          earlier->result,
                                          "from an earlier record");
    answer.answer = outcomeAnswer(earlier->state);
    answer.status = earlier->state == TaskClaimState::Done ? CL_ERR_TASK_DONE : CL_ERR_TASK_FAILED_BEFORE;
    answer.outcome_record = std::move(earlier->record);
    if(finish.status == CL_SUCCESS)
    {
        answer.claim = std::move(finish.claim);
        answer.now = finish.now;
        answer.reason = "An earlier outcome record already shows how the task ended.";
    }
    else
    {
        answer.reason = "The visor did not confirm saving the earlier outcome on the task claim.";
    }
    return answer;
}

TaskResult TaskClaims::finish(FinishTask const& input)
{
    auto outcome = input.outcome;
    if(chronicle_.empty() || input.task.empty() || !task_claim_detail::validText(input.task, kMaxTaskNameBytes) ||
       input.number == 0 || (outcome != TaskClaimState::Done && outcome != TaskClaimState::Failed))
        return invalidInput(input.task, "The task or its outcome is invalid.");

    bool failed = outcome == TaskClaimState::Failed;
    EventFields fields{failed ? "task.failed" : "task.done",
                       {},
                       {{"task.name", input.task}, {"task.claim_number", std::to_string(input.number)}},
                       {}};
    if(failed)
        fields.attributes.emplace("error.type", input.error_type);
    if(input.result)
        fields.links.push_back({"result", *input.result});
    if(checkEventFields(fields) != CL_SUCCESS)
        return invalidInput(input.task, "The outcome result or error type is invalid.");

    auto retryUntil = deadlineAfter(steadyNow(), outcomeRetryTime);
    TaskClaimQuery query{chronicle_, input.task, true, {}, "", kMaxTaskClaimListLimit};
    TaskClaimList claims;
    do {
        claims = client_.ListTaskClaims(query);
    } while(retryOutcomePreparation(claims.status) && pauseBefore(retryUntil, timing_.pause));
    auto claim = std::find_if(claims.claims.begin(),
                              claims.claims.end(),
                              [&](auto const& claim)
                              {
                                  return claim.number == input.number && claim.chronicle == chronicle_ &&
                                         claim.task == input.task && !claim.holder.empty();
                              });
    std::optional<EventId> record;
    if(claims.status == CL_SUCCESS && claim != claims.claims.end())
    {
        fields.actor = claim->holder;
        auto text = input.text.empty() ? std::string{to_string(outcome)} : input.text;
        auto write = [&](LogEventOptions const& options)
        {
            AppendResult append;
            do {
                auto [status, handle] = client_.AcquireStory(chronicle_, outcomeStory);
                append = status == CL_SUCCESS ? handle->append_event(text, fields, options)
                                              : AppendResult{status, AppendOutcome::NotSubmitted, 0, 0};
            } while(((append.outcome == AppendOutcome::NotSubmitted && retryOutcomePreparation(append.status)) ||
                     // The keeper had no space and stored nothing.
                     (append.outcome == AppendOutcome::Rejected && append.status == CL_ERR_DURABILITY_FULL)) &&
                    pauseBefore(retryUntil, timing_.pause));
            return append;
        };

        LogEventOptions options{Durability::Durable};
        options.attempts = outcomeWriteAttempts;
        if(testClock.writeTimeoutMs != 0)
            options.timeout_ms = testClock.writeTimeoutMs;
        auto append = write(options);
        if(append.status == CL_ERR_DURABILITY_UNAVAILABLE)
        {
            // An unanswered accepted write can leave a copy. Copies have the
            // same task claim number, and the lookup uses the newest one.
            options.durability = Durability::Accepted;
            for(uint32_t attempt = 0; attempt < outcomeWriteAttempts; ++attempt)
            {
                if(attempt != 0)
                    pauseFor(timing_.pause);
                append = write(options);
                if(append.status == CL_SUCCESS || append.status == CL_ERR_INVALID_ARG ||
                   append.outcome == AppendOutcome::NotSubmitted)
                    break;
            }
        }
        if(append.status == CL_SUCCESS && append.outcome == AppendOutcome::Acknowledged)
            record = EventId{chronicle_, outcomeStory, append.timestamp, client_.client_id(), append.event_index};
    }

    TaskClaimReply reply;
    do {
        reply = client_.FinishTaskClaim(chronicle_,
                                        input.task,
                                        input.number,
                                        outcome,
                                        input.result ? input.result : record);
        // The same number can set the same outcome again, so a call that the visor
        // may have carried out can be repeated. This saves the caller a second record.
    } while(noAnswer(reply.status) && pauseBefore(retryUntil, timing_.pause));
    auto answer = resultFromReply(input.task, std::move(reply));
    answer.record_missing = !record;
    answer.outcome_record = std::move(record);
    if(answer.status == CL_SUCCESS)
        answer.answer = outcomeAnswer(outcome);
    else if(claimLost(answer.status))
        answer.answer = TaskAnswer::Lost;
    else
        answer.answer = unconfirmedOrRefused(answer.status);

    if(answer.answer == TaskAnswer::Lost)
        answer.reason = "The task claim was lost";
    else if(answer.answer == TaskAnswer::Refused)
        answer.reason = "The visor refused to finish the task claim";
    else if(answer.answer == TaskAnswer::Unknown)
        answer.reason = "The visor did not confirm finishing the task claim";
    if(answer.record_missing)
        answer.reason +=
                answer.reason.empty() ? "The outcome record may be missing" : " and the outcome record may be missing";
    if(!answer.reason.empty())
        answer.reason += ".";
    return answer;
}

TaskResult TaskClaims::confirm(std::string const& task, uint64_t number, uint64_t seconds, uint64_t valid_until)
{
    Clock::time_point mayStartUntil;
    return confirmWithin(task, number, seconds, valid_until, mayStartUntil);
}

TaskResult TaskClaims::confirmWithin(std::string const& task,
                                     uint64_t number,
                                     uint64_t seconds,
                                     uint64_t valid_until,
                                     Clock::time_point& mayStartUntil)
{
    if(number == 0)
        return invalidInput(task, "The task claim number must be greater than zero.");

    auto started = steadyNow();
    auto wall = wallNow();
    auto left = Nanoseconds{valid_until - std::min(valid_until, wall)};
    auto marginUntil = deadlineAfter(started, left - std::min(left, confirmMargin));
    auto firstUntil = deadlineAfter(started, timing_.confirm_first);
    auto longestUntil = deadlineAfter(started, timing_.confirm_longest);

    TaskClaimReply reply;
    Clock::time_point sent;
    bool mayStartUnconfirmed = false;
    for(;;)
    {
        sent = steadyNow();
        reply = client_.ExtendTaskClaim(chronicle_, task, number, seconds);
        if(!noAnswer(reply.status))
            break;

        auto now = steadyNow();
        if(now >= marginUntil)
        {
            if(!pauseBefore(longestUntil, timing_.pause))
                break;
        }
        else
        {
            // Give the visor another try only if a call of the same length
            // would leave more than 30 seconds on the last known task claim.
            auto next = deadlineAfter(now, timing_.pause);
            if(now >= firstUntil || deadlineAfter(next, now - sent) >= marginUntil)
            {
                mayStartUnconfirmed = true;
                break;
            }
            pauseFor(timing_.pause);
        }
    }

    auto claimUntil = deadlineAfter(sent, Nanoseconds{reply.left()});
    auto answer = resultFromReply(task, std::move(reply));
    if(answer.status == CL_SUCCESS)
    {
        answer.answer = TaskAnswer::Start;
        mayStartUntil = claimUntil;
    }
    else if(claimLost(answer.status))
    {
        answer.answer = TaskAnswer::Lost;
        answer.reason = "The task claim no longer allows work to start.";
    }
    else if(noAnswer(answer.status))
    {
        answer.answer = mayStartUnconfirmed ? TaskAnswer::StartUnconfirmed : TaskAnswer::Unknown;
        if(mayStartUnconfirmed)
            mayStartUntil = marginUntil;
        answer.reason = "The visor did not confirm the task claim.";
    }
    else
    {
        answer.answer = unconfirmedOrRefused(answer.status);
        answer.reason = answer.answer == TaskAnswer::Refused ? "The visor refused to extend the task claim."
                                                             : "The visor did not confirm the task claim.";
    }
    return answer;
}
} // namespace chronolog
