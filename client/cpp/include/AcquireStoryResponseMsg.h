#ifndef STORY_ACQUISITION_RESPONSE_MSG_H
#define STORY_ACQUISITION_RESPONSE_MSG_H

#include <iostream>
#include <vector>

#include "chronolog_types.h"
#include "ServiceId.h"
#include "client_errcode.h"

namespace chronolog
{

class AcquireStoryResponseMsg
{
    int error_code;
    StoryId storyId;
    std::vector<ServiceId> keepers;
    ServiceId player;
    // How long the acquisition lasts without a renewal, in seconds; 0 when
    // the acquire failed.
    uint32_t lease_secs;

public:
    AcquireStoryResponseMsg()
        : error_code(chronolog::CL_SUCCESS)
        , storyId(0)
        , player(ServiceId())
        , lease_secs(0)
    {}

    AcquireStoryResponseMsg(int code,
                            StoryId const& story_id,
                            std::vector<ServiceId> const& keepers_to_use,
                            ServiceId const& player_to_use = ServiceId(),
                            uint32_t lease = 0)
        : error_code(code)
        , storyId(story_id)
        , keepers(keepers_to_use)
        , player(player_to_use)
        , lease_secs(lease)
    {}

    ~AcquireStoryResponseMsg() = default;

    int getErrorCode() const { return error_code; }

    StoryId const& getStoryId() const { return storyId; }

    std::vector<ServiceId> const& getKeepers() const { return keepers; }

    ServiceId const& getPlayer() const { return player; }

    uint32_t getLeaseSecs() const { return lease_secs; }

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & error_code;
        serT & storyId;
        serT & keepers;
        serT & player;
        serT & lease_secs;
    }
};

} // namespace chronolog


inline std::ostream& operator<<(std::ostream& out, chronolog::AcquireStoryResponseMsg const& msg)
{
    out << "AcquireStoryResponseMsg{" << msg.getErrorCode() << "}{story_id:" << msg.getStoryId() << "}{";
    for(chronolog::ServiceId const& keeper_service: msg.getKeepers()) { out << keeper_service; }
    out << "}{" << msg.getPlayer() << "}{lease_secs:" << msg.getLeaseSecs() << "}";

    return out;
}

#endif
