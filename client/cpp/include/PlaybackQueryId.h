#ifndef CHRONOLOG_CLIENT_PLAYBACK_QUERY_ID_H
#define CHRONOLOG_CLIENT_PLAYBACK_QUERY_ID_H

#include <array>
#include <cstdint>
#include <tuple>

namespace chronolog
{

using ClientQueryId = uint32_t;
using ReaderSessionId = std::array<uint32_t, 4>;

// Query numbers can repeat when a reader binds the same listener again.
struct PlaybackQueryId
{
    ClientQueryId id = 0;
    ReaderSessionId session{};

    bool operator<(PlaybackQueryId const& other) const
    {
        return std::tie(session, id) < std::tie(other.session, other.id);
    }

    template <typename Archive>
    void serialize(Archive& archive)
    {
        archive & id;
        for(auto& word: session) archive & word;
    }
};

} // namespace chronolog

#endif
