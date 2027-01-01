#ifndef CHRONOLOG_TASK_CLAIM_H
#define CHRONOLOG_TASK_CLAIM_H

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "EventFields.h"
#include "client_errcode.h"

namespace chronolog
{
inline constexpr std::size_t kMaxTaskNameBytes = 1024;
inline constexpr std::size_t kMaxTaskHolderBytes = 256;
inline constexpr std::size_t kMaxTaskNoteBytes = 256;
inline constexpr std::size_t kMaxTaskRequestIdBytes = 64;
inline constexpr uint32_t kDefaultTaskClaimListLimit = 100;
inline constexpr uint32_t kMaxTaskClaimListLimit = 1000;

enum class TaskClaimState : uint8_t
{
    Held = 1,
    Done = 2,
    Failed = 3,
    Released = 4,
    Replaced = 5,
    Expired = 6
};

inline char const* to_string(TaskClaimState state)
{
    switch(state)
    {
        case TaskClaimState::Held:
            return "held";
        case TaskClaimState::Done:
            return "done";
        case TaskClaimState::Failed:
            return "failed";
        case TaskClaimState::Released:
            return "released";
        case TaskClaimState::Replaced:
            return "replaced";
        case TaskClaimState::Expired:
            return "expired";
    }
    return "unknown";
}

namespace task_claim_detail
{
// Use a presence byte so public headers need only the archive's field serializers.
template <typename Archive, typename T>
bool serializePresence(Archive& ar, std::optional<T>& value)
{
    uint8_t present = value ? 1 : 0;
    ar & present;
    if(present == 0)
    {
        // Output serialization can read a const empty optional.
        if(value)
        {
            value.reset();
        }
        return false;
    }
    if(!value)
    {
        value.emplace();
    }
    return true;
}

template <typename Archive>
void serializeResult(Archive& ar, std::optional<EventId>& result)
{
    if(serializePresence(ar, result))
    {
        ar & result->chronicle;
        ar & result->story;
        ar & result->time;
        ar & result->client_id;
        ar & result->index;
    }
}
} // namespace task_claim_detail

// Task claim times are nanoseconds since the epoch on the visor's clock.
struct TaskClaim
{
    std::string chronicle, task, holder, note, request_id;
    uint64_t number = 0, claimed_at = 0, until = 0;
    TaskClaimState state = TaskClaimState::Held;
    std::optional<EventId> result;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar & chronicle;
        ar & task;
        ar & holder;
        ar & note;
        ar & request_id;
        ar & number;
        ar & claimed_at;
        ar & until;
        ar & state;
        task_claim_detail::serializeResult(ar, result);
    }
};

struct TaskClaimRequest
{
    std::string chronicle, task, holder;
    uint64_t seconds = 0;
    std::string note, request_id;
    // The number expected to be current when taking over or redoing a task.
    uint64_t after = 0;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar & chronicle;
        ar & task;
        ar & holder;
        ar & seconds;
        ar & note;
        ar & request_id;
        ar & after;
    }
};

struct TaskClaimReply
{
    int status = CL_ERR_UNKNOWN;
    bool own = false;
    uint64_t now = 0;
    std::string request_id;
    std::optional<TaskClaim> claim, previous;

    // Nanoseconds the claim had left when the visor read its clock (now). The
    // caller counts them from before its call.
    uint64_t left() const
    {
        if(claim && claim->state == TaskClaimState::Held && claim->until > now)
        {
            return claim->until - now;
        }
        return 0;
    }

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar & status;
        ar & own;
        ar & now;
        ar & request_id;
        if(task_claim_detail::serializePresence(ar, claim))
        {
            ar&* claim;
        }
        if(task_claim_detail::serializePresence(ar, previous))
        {
            ar&* previous;
        }
    }
};

struct TaskClaimQuery
{
    std::string chronicle, prefix;
    // An exact query lists every claim for the task named by prefix, newest
    // first. It has no next page: after must be empty.
    bool exact = false;
    std::vector<TaskClaimState> states;
    std::string after;
    uint32_t limit = kDefaultTaskClaimListLimit;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar & chronicle;
        ar & prefix;
        ar & exact;
        ar & states;
        ar & after;
        ar & limit;
    }
};

struct TaskClaimList
{
    int status = CL_ERR_UNKNOWN;
    uint64_t now = 0;
    std::vector<TaskClaim> claims;
    // More claims match than the limit let through. In an exact list the
    // missing ones are the oldest.
    bool more = false;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        ar & status;
        ar & now;
        ar & claims;
        ar & more;
    }
};

namespace task_claim_detail
{
inline int invalidField(std::string* why, char const* field)
{
    if(why)
    {
        *why = field;
    }
    return CL_ERR_INVALID_ARG;
}

inline bool validText(std::string const& text, std::size_t maxBytes)
{
    return text.size() <= maxBytes && event_fields_detail::isUtf8(text);
}
} // namespace task_claim_detail

inline int checkTaskClaim(TaskClaimRequest const& request, std::string* why = nullptr)
{
    using task_claim_detail::invalidField;
    using task_claim_detail::validText;
    if(request.chronicle.empty())
    {
        return invalidField(why, "chronicle");
    }
    if(request.task.empty() || !validText(request.task, kMaxTaskNameBytes))
    {
        return invalidField(why, "task");
    }
    if(request.holder.empty() || !validText(request.holder, kMaxTaskHolderBytes))
    {
        return invalidField(why, "holder");
    }
    if(request.seconds == 0)
    {
        return invalidField(why, "seconds");
    }
    if(!validText(request.note, kMaxTaskNoteBytes))
    {
        return invalidField(why, "note");
    }
    if(request.request_id.empty() || !validText(request.request_id, kMaxTaskRequestIdBytes))
    {
        return invalidField(why, "request_id");
    }
    return CL_SUCCESS;
}

inline int checkTaskQuery(TaskClaimQuery const& query, std::string* why = nullptr)
{
    using task_claim_detail::invalidField;
    using task_claim_detail::validText;
    if(query.chronicle.empty())
    {
        return invalidField(why, "chronicle");
    }
    if((query.exact && query.prefix.empty()) || !validText(query.prefix, kMaxTaskNameBytes))
    {
        return invalidField(why, "prefix");
    }
    for(auto const state: query.states)
    {
        if(state < TaskClaimState::Held || state > TaskClaimState::Expired)
        {
            return invalidField(why, "states");
        }
    }
    if((query.exact && !query.after.empty()) || !validText(query.after, kMaxTaskNameBytes))
    {
        return invalidField(why, "after");
    }
    if(query.limit == 0 || query.limit > kMaxTaskClaimListLimit)
    {
        return invalidField(why, "limit");
    }
    return CL_SUCCESS;
}
} // namespace chronolog

#endif // CHRONOLOG_TASK_CLAIM_H
