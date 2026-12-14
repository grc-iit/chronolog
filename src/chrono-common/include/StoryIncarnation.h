#ifndef CHRONOLOG_STORY_INCARNATION_H
#define CHRONOLOG_STORY_INCARNATION_H

#include <cstdint>
#include <string>

#include <thallium/serialization/stl/string.hpp>

namespace chronolog
{

// The story number survives a visor restart and changes on destroy and recreate.
// The run number orders recordings started by different runs of the same visor.
struct StoryIncarnation
{
    std::string catalog;
    uint64_t number = 0;
    uint64_t visorRun = 0;

    template <typename Archive>
    void serialize(Archive& archive)
    {
        archive & catalog;
        archive & number;
        archive & visorRun;
    }
};

} // namespace chronolog

#endif
