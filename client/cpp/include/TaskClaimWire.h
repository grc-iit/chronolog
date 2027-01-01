#ifndef CHRONOLOG_TASK_CLAIM_WIRE_H
#define CHRONOLOG_TASK_CLAIM_WIRE_H

#include "TaskClaim.h"

namespace chronolog
{
struct TaskClaimWireNote
{
    std::optional<std::string> value;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        // An absent note keeps the saved note. An empty string clears it.
        if(task_claim_detail::serializePresence(ar, value))
            ar&* value;
    }
};

struct TaskClaimWireResult
{
    std::optional<EventId> value;

    template <typename Archive>
    void serialize(Archive& ar)
    {
        task_claim_detail::serializeResult(ar, value);
    }
};
} // namespace chronolog

#endif // CHRONOLOG_TASK_CLAIM_WIRE_H
