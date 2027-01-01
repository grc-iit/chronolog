#ifndef CHRONOLOG_TASK_CLAIM_RULES_H
#define CHRONOLOG_TASK_CLAIM_RULES_H

#include <algorithm>
#include <limits>
#include <utility>

#include "TaskClaim.h"

namespace chronolog::task_claim_rules
{

enum class Write
{
    None,
    Update,
    Insert
};

struct Decision
{
    TaskClaimReply reply;
    Write write = Write::None;
};

enum class Change
{
    Extend,
    Finish,
    Release
};

struct Update
{
    Change change;
    uint64_t number;
    std::optional<std::string> note = {};
    uint64_t seconds = 0;
    TaskClaimState outcome = TaskClaimState::Done;
    std::optional<EventId> result = {};
};

inline TaskClaimReply reply(int status, uint64_t now, std::string const& requestId = {})
{
    return {status, false, now, requestId, {}, {}};
}

inline std::optional<uint64_t> endTime(uint64_t seconds, uint64_t now)
{
    constexpr uint64_t nsPerSecond = 1'000'000'000;
    constexpr uint64_t maxTime = std::numeric_limits<int64_t>::max();
    if(seconds == 0 || now > maxTime || seconds > (maxTime - now) / nsPerSecond)
        return {};
    return now + seconds * nsPerSecond;
}

inline bool validUpdate(std::string const& chronicle, std::string const& task, Update const& update, uint64_t now)
{
    using task_claim_detail::validText;
    if(chronicle.empty() || task.empty() || !validText(task, kMaxTaskNameBytes) ||
       (update.note && !validText(*update.note, kMaxTaskNoteBytes)))
        return false;
    if(update.change == Change::Extend)
        return endTime(update.seconds, now).has_value();
    if(update.change == Change::Finish)
        return update.outcome == TaskClaimState::Done || update.outcome == TaskClaimState::Failed;
    return true;
}

inline TaskClaimState visibleState(TaskClaim const& claim, uint64_t now)
{
    return claim.state == TaskClaimState::Held && now >= claim.until ? TaskClaimState::Expired : claim.state;
}

inline Decision currentReply(TaskClaim const* current, uint64_t now, std::string const& requestId = {})
{
    Decision decision{reply(CL_ERR_NOT_EXIST, now, requestId)};
    if(current)
    {
        decision.reply.claim = *current;
        decision.reply.claim->state = visibleState(*current, now);
    }
    return decision;
}

inline Decision start(TaskClaimRequest const& request,
                      uint64_t now,
                      uint64_t until,
                      TaskClaim const* current,
                      bool takeover,
                      bool destroyPending = false)
{
    using State = TaskClaimState;
    auto decision = currentReply(current, now, request.request_id);
    auto& answer = decision.reply;
    if(destroyPending)
    {
        answer.status = CL_ERR_DESTROY_PENDING;
        return decision;
    }
    if(current)
    {
        auto const state = answer.claim->state;
        if(current->request_id == request.request_id)
        {
            if(state == State::Held)
            {
                answer.status = CL_SUCCESS;
                return decision;
            }
            if(state == State::Released || state == State::Expired)
            {
                answer.status = CL_ERR_TASK_CLAIM_LOST;
                return decision;
            }
        }
        if(takeover)
        {
            if(request.after != current->number)
            {
                answer.status = CL_ERR_TASK_CLAIM_LOST;
                return decision;
            }
        }
        else
        {
            switch(state)
            {
                case State::Held:
                    answer.status = CL_ERR_TASK_CLAIM_HELD;
                    answer.own = request.holder == current->holder;
                    return decision;
                case State::Done:
                    if(request.after == current->number)
                        break;
                    answer.status = CL_ERR_TASK_DONE;
                    return decision;
                case State::Failed:
                    if(request.after == current->number)
                        break;
                    answer.status = CL_ERR_TASK_FAILED_BEFORE;
                    return decision;
                case State::Released:
                case State::Expired:
                    break;
                case State::Replaced:
                    answer.status = CL_ERR_TASK_CLAIM_LOST;
                    return decision;
            }
        }
    }
    else if(takeover)
    {
        return decision;
    }

    answer.previous = std::move(answer.claim);
    if(answer.previous && answer.previous->state == State::Held)
        answer.previous->state = State::Replaced;
    answer.claim = TaskClaim{request.chronicle,
                             request.task,
                             request.holder,
                             request.note,
                             request.request_id,
                             0,
                             now,
                             until,
                             State::Held,
                             {}};
    answer.status = CL_SUCCESS;
    decision.write = Write::Insert;
    return decision;
}

// Look at request history only when the current claim permits a new number.
inline Decision checkRequestHistory(Decision decision, TaskClaim const* current, bool seen)
{
    if(decision.write != Write::Insert || !seen)
        return decision;
    auto refused = currentReply(current, decision.reply.now, decision.reply.request_id);
    refused.reply.status = CL_ERR_TASK_CLAIM_LOST;
    return refused;
}

// The caller validates the update before looking up its task.
inline Decision change(Update const& update, uint64_t now, TaskClaim const* current, bool known)
{
    using State = TaskClaimState;
    auto decision = currentReply(current, now);
    auto& answer = decision.reply;
    if(!current || update.number != current->number)
    {
        if(known)
            answer.status = CL_ERR_TASK_CLAIM_LOST;
        return decision;
    }

    auto& row = *answer.claim;
    if(row.state == State::Replaced || row.state == State::Released)
    {
        answer.status =
                row.state == State::Released && update.change == Change::Release ? CL_SUCCESS : CL_ERR_TASK_CLAIM_LOST;
        return decision;
    }
    if(update.change != Change::Finish)
    {
        if(row.state == State::Done)
        {
            answer.status = CL_ERR_TASK_DONE;
            return decision;
        }
        if(row.state == State::Failed)
        {
            answer.status = CL_ERR_TASK_FAILED_BEFORE;
            return decision;
        }
    }

    switch(update.change)
    {
        case Change::Extend:
            row.state = State::Held;
            row.until = std::max(row.until, *endTime(update.seconds, now));
            break;
        case Change::Finish:
            row.state = update.outcome;
            row.result = update.result;
            break;
        case Change::Release:
            row.state = State::Released;
            break;
    }
    if(update.note)
        row.note = *update.note;
    answer.status = CL_SUCCESS;
    decision.write = Write::Update;
    return decision;
}

// Returns false once a matching row proves there is another page.
inline bool addToList(TaskClaimList& list, TaskClaimQuery const& query, TaskClaim row)
{
    row.state = visibleState(row, list.now);
    if(!query.states.empty() && std::find(query.states.begin(), query.states.end(), row.state) == query.states.end())
        return true;
    if(list.claims.size() == query.limit)
    {
        list.more = true;
        return false;
    }
    list.claims.push_back(std::move(row));
    return true;
}

} // namespace chronolog::task_claim_rules

#endif // CHRONOLOG_TASK_CLAIM_RULES_H
