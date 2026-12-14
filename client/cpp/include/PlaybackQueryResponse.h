#ifndef PLAYBACK_QUERY_RESPONSE_H
#define PLAYBACK_QUERY_RESPONSE_H

#include <vector>

#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include <chronolog_client.h>
#include <HoldingBack.h>
#include <PlaybackQueryId.h>
#include <TailPosition.h>

namespace chronolog
{

// Wire format for the replay query response sent from ChronoPlayer back to a
// ChronoLog client. Carries a flat, ordered vector of Event records

struct PlaybackQueryResponse
{
    explicit PlaybackQueryResponse(PlaybackQueryId key = {})
        : query_id(key.id)
        , session(key.session)
    {}

    ClientQueryId query_id;
    std::vector<Event> events;
    // false when the player knows the series is short: a keeper of the story
    // did not answer, a keeper's answer hit its event cap, or an archive file
    // in the range could not be read. The client reports CL_ERR_PARTIAL_RESULT.
    bool complete = true;
    // The time below which the reply holds every event of the range that will
    // ever be readable, and the keepers (or archive) holding it there; the
    // player fills them in from the keepers' hot fetch replies
    // (ReplayCoverage.h) and caps complete_through at the replay's start when
    // the archive read fails. Serialized after complete since
    // CLIENT_PROTOCOL_VERSION 5.
    uint64_t complete_through = 0;
    std::vector<HoldingBack> holding_back;
    // A tail's reply (story_tail_request) also carries where the next call
    // resumes and the story bound's time (TailCut.h in the player); a replay
    // leaves them at FromStart and 0. Serialized after holding_back since
    // CLIENT_PROTOCOL_VERSION 6. complete and complete_through are not
    // meaningful on a tail reply; the client reads status instead.
    TailPosition next;
    uint64_t frontier = 0;
    // CL_SUCCESS for a replay and for a tail the player answers;
    // CL_ERR_FRONTIER_UNAVAILABLE for a tail when a keeper of the story runs
    // ingest_window_mode off (no events, next is the position, frontier 0).
    // A replay's status still comes from complete. Serialized after frontier
    // since CLIENT_PROTOCOL_VERSION 6.
    int32_t status = 0;
    // The responding query's reader session, serialized since protocol 7.
    ReaderSessionId session{};

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & query_id;
        serT & events;
        serT & complete;
        serT & complete_through;
        serT & holding_back;
        serT & next;
        serT & frontier;
        serT & status;
        for(auto& word: session) serT & word;
    }
};

} // namespace chronolog

#endif
