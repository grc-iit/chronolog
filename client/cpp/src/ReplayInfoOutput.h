#ifndef CHRONOLOG_REPLAY_INFO_OUTPUT_H
#define CHRONOLOG_REPLAY_INFO_OUTPUT_H

#include <chronolog_client.h>

namespace chronolog
{

inline void resetReplayInfo(ReplayInfo* info)
{
    if(info)
        *info = ReplayInfo{};
}

inline int finishReplay(ReplayInfo* info, int status)
{
    if(info)
        info->status = status;
    return status;
}

} // namespace chronolog

#endif
