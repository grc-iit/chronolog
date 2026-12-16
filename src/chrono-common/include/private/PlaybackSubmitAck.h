#ifndef CHRONOLOG_PLAYBACK_SUBMIT_ACK_H
#define CHRONOLOG_PLAYBACK_SUBMIT_ACK_H
#include <client_errcode.h>
#include <cstdint>
namespace chronolog
{
// ChronoPlayer's scalar answer to a playback or tail request is the query id
// it accepted. The clients that can connect (protocol 7, 3.8.0 and later) use
// query ids 1 to INT32_MAX, so 0 and the signed half of the word are free to
// say that the player refused the query. A 3.8.0 client takes any answer but
// its query id as CL_ERR_NO_PLAYERS.
constexpr uint32_t kPlaybackNotServing = 0;
constexpr uint32_t kPlaybackAtCapacity = static_cast<uint32_t>(static_cast<int32_t>(CL_ERR_RPC_CAPACITY));

// What the client makes of that answer for the query it submitted.
inline int playbackSubmitStatus(uint32_t answer, uint32_t queryId) noexcept
{
    if(answer == queryId)
        return CL_SUCCESS;
    return answer == kPlaybackAtCapacity ? CL_ERR_RPC_CAPACITY : CL_ERR_NO_PLAYERS;
}
} // namespace chronolog
#endif
