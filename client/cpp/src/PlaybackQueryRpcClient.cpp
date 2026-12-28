#include "PlaybackQueryRpcClient.h"
#include "ClientQueryService.h"
#include <EventPredicate.h>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/tuple.hpp>
#include <thallium/serialization/stl/vector.hpp>
namespace chronolog
{
template <typename... Args>
rpc::RpcResult<uint32_t> PlaybackQueryRpcClient::sendRequest(ClientRpcContext& owner,
                                                             rpc::OperationContext& operation,
                                                             rpc::RpcCallState& native,
                                                             ClientRpcProcedures::Name procedure,
                                                             ServiceId const& receiver,
                                                             PlaybackQuery const& query,
                                                             uint64_t attemptMs,
                                                             Args const&... args) const
{
    try
    {
        auto status = owner.procedures->provision(procedure, provider_, operation.deadline());
        if(status != CL_SUCCESS)
            return {status, false, {}};
        native.bind(*owner.engine, owner.procedures->calls[procedure], address_, provider_);
        auto timeout = operation.deadline().cappedAttempt(std::chrono::milliseconds(attemptMs));
        if(!timeout || !operation.tryBeginDispatch())
            return {CL_ERR_DEADLINE_EXCEEDED, false, {}};
        try
        {
            rpc::SettledOnExit settled{operation};
            uint32_t reply = native.callable().timed(*timeout,
                                                     receiver,
                                                     query.queryId,
                                                     query.storyId,
                                                     query.chronicleName,
                                                     query.storyName,
                                                     args...);
            native.clearKnown();
            return {CL_SUCCESS, true, reply};
        }
        catch(...)
        {
            return {CL_ERR_OUTCOME_UNCONFIRMED, true, {}};
        }
    }
    catch(...)
    {
        return {operation.deadline().expired() ? CL_ERR_DEADLINE_EXCEEDED : CL_ERR_UNKNOWN, false, {}};
    }
}

rpc::RpcResult<uint32_t> PlaybackQueryRpcClient::send_story_playback_request(ClientRpcContext& owner,
                                                                             rpc::OperationContext& operation,
                                                                             rpc::RpcCallState& native,
                                                                             ServiceId const& receiver,
                                                                             PlaybackQuery const& query,
                                                                             EventPredicate const& predicate,
                                                                             uint64_t attemptMs) const
{
    return sendRequest(owner,
                       operation,
                       native,
                       ClientRpcProcedures::PlaybackRequest,
                       receiver,
                       query,
                       attemptMs,
                       query.startTime,
                       query.endTime,
                       predicate);
}

rpc::RpcResult<uint32_t> PlaybackQueryRpcClient::send_story_tail_request(ClientRpcContext& owner,
                                                                         rpc::OperationContext& operation,
                                                                         rpc::RpcCallState& native,
                                                                         ServiceId const& receiver,
                                                                         PlaybackQuery const& query,
                                                                         TailPosition const& after,
                                                                         uint32_t maxEvents,
                                                                         EventPredicate const& predicate,
                                                                         uint64_t attemptMs) const
{
    return sendRequest(owner,
                       operation,
                       native,
                       ClientRpcProcedures::StoryTailRequest,
                       receiver,
                       query,
                       attemptMs,
                       after,
                       maxEvents,
                       predicate);
}
} // namespace chronolog
