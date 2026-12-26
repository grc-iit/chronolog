#ifndef CHRONOLOG_PLAYBACK_SUBMIT_ACK_H
#define CHRONOLOG_PLAYBACK_SUBMIT_ACK_H
#include <client_errcode.h>
#include <cstdint>
namespace chronolog
{
// ChronoPlayer returns the accepted query id for a playback or tail request.
// Only protocol 8 clients can connect. They use query ids from 1 to
// INT32_MAX. Zero signals that the player is unavailable. Reserved negative
// int32_t values signal capacity and invalid-argument refusals.
constexpr uint32_t kPlaybackNotServing = 0;
constexpr uint32_t kPlaybackAtCapacity = static_cast<uint32_t>(static_cast<int32_t>(CL_ERR_RPC_CAPACITY));
constexpr uint32_t kPlaybackInvalidArgument = static_cast<uint32_t>(static_cast<int32_t>(CL_ERR_INVALID_ARG));

// What the client makes of that answer for the query it submitted.
inline int playbackSubmitStatus(uint32_t answer, uint32_t queryId) noexcept
{
    if(answer == queryId)
        return CL_SUCCESS;
    if(answer == kPlaybackInvalidArgument)
        return CL_ERR_INVALID_ARG;
    return answer == kPlaybackAtCapacity ? CL_ERR_RPC_CAPACITY : CL_ERR_NO_PLAYERS;
}
} // namespace chronolog
#endif
