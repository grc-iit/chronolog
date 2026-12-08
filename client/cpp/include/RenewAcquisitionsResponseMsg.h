#ifndef RENEW_ACQUISITIONS_RESPONSE_MSG_H
#define RENEW_ACQUISITIONS_RESPONSE_MSG_H

#include <iostream>
#include <utility>
#include <vector>

#include "chronolog_types.h"
#include "client_errcode.h"

namespace chronolog
{

// The visor's answer to RenewAcquisitions(ClientId, std::vector<StoryId>).
// not_held lists the stories of the request that the visor holds no
// acquisition of for that client; CL_ERR_NO_CONNECTION, with every story
// listed, when the visor has no record of the client.
class RenewAcquisitionsResponseMsg
{
    int error_code;
    std::vector<StoryId> not_held;

public:
    RenewAcquisitionsResponseMsg()
        : error_code(chronolog::CL_SUCCESS)
    {}

    RenewAcquisitionsResponseMsg(int code, std::vector<StoryId> not_held_stories)
        : error_code(code)
        , not_held(std::move(not_held_stories))
    {}

    // No declared destructor: the implicit moves are noexcept, as an RPC
    // reply type needs (RpcRuntime).

    int getErrorCode() const { return error_code; }

    std::vector<StoryId> const& getNotHeld() const { return not_held; }

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & error_code;
        serT & not_held;
    }
};

} // namespace chronolog


inline std::ostream& operator<<(std::ostream& out, chronolog::RenewAcquisitionsResponseMsg const& msg)
{
    out << "RenewAcquisitionsResponseMsg{" << msg.getErrorCode() << "}{not_held:";
    for(auto story: msg.getNotHeld()) out << " " << story;
    out << "}";
    return out;
}

#endif
