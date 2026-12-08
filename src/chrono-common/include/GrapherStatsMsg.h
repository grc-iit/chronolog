#ifndef GRAPHER_STATS_MSG_H
#define GRAPHER_STATS_MSG_H

#include <iostream>
#include <cstdint>
#include <utility>
#include <vector>
#include <thallium/serialization/stl/pair.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include "chronolog_types.h"
#include "GrapherIdCard.h"


namespace chronolog
{

// Story and the pending destroy request that removed its files.
using FinishedDestroy = std::pair<StoryId, std::string>;

class GrapherStatsMsg
{

    GrapherIdCard grapherIdCard;
    uint32_t active_story_count;
    // Stories whose destroy this grapher has finished since the visor last
    // answered a stats message with CL_SUCCESS: the manifest DELETE records
    // are synced and the files removed.
    std::vector<FinishedDestroy> finished_destroys;

public:
    GrapherStatsMsg(GrapherIdCard const& grapher_card = GrapherIdCard{},
                    uint32_t count = 0,
                    std::vector<FinishedDestroy> finished = {})
        : grapherIdCard(grapher_card)
        , active_story_count(count)
        , finished_destroys(std::move(finished))
    {}

    ~GrapherStatsMsg() = default;

    GrapherIdCard const& getGrapherIdCard() const { return grapherIdCard; }

    uint32_t getActiveStoryCount() const { return active_story_count; }

    std::vector<FinishedDestroy> const& getFinishedDestroys() const { return finished_destroys; }

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & grapherIdCard;
        serT & active_story_count;
        serT & finished_destroys;
    }
};

inline std::string to_string(GrapherStatsMsg const& stats_msg)
{
    return std::string("GrapherStatsMsg{") + chronolog::to_string(stats_msg.getGrapherIdCard()) + "}";
}

} // namespace chronolog

inline std::ostream& operator<<(std::ostream& out, chronolog::GrapherStatsMsg const& stats_msg)
{
    out << "GrapherStatsMsg{" << stats_msg.getGrapherIdCard() << "}";
    return out;
}

inline std::string& operator+=(std::string& a_string, chronolog::GrapherStatsMsg const& stats_msg)
{
    a_string += std::string("GrapherStatsMsg{") + chronolog::to_string(stats_msg.getGrapherIdCard()) + "}";
    return a_string;
}

#endif
