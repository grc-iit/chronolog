#include <thallium.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <PlaybackService.h>
#include <QueryResponseTransferAgent.h>
#include <private/RpcBulkSerialization.h>
#include <chrono_monitor.h>
#include <chrono>
#include <thread>
#include <atomic>
#include <iostream>
#include <mutex>
using namespace std::chrono_literals;
namespace tl = thallium;
namespace chl = chronolog;
using Clock = std::chrono::steady_clock;
namespace
{
template <class T>
auto hotCount(T const& owner, int) -> decltype(owner.hotPermits.used())
{
    return owner.hotPermits.used();
}
template <class T>
unsigned hotCount(T const&, long)
{
    return 0;
}
template <class T>
auto root(T& owner, std::shared_ptr<void> state, int) -> decltype(owner.dependencies = state, void())
{
    owner.dependencies = std::move(state);
}
template <class T>
void root(T&, std::shared_ptr<void> state, long)
{
    static std::shared_ptr<void> retained;
    retained = std::move(state);
}
} // namespace
int main(int argc, char** argv)
{
    if(argc != 2 && argc != 3)
        return 2;
    // three-keepers: a story with three keepers that answer at once. The
    // replay must fetch from all three, in waves of the two hot permits.
    // roundtrip: PlaybackQueryResponse serialization round trip with
    // complete_through and every HoldingBackReason, plus a real player reply
    // over bulk transfer carrying both fields.
    // tail: real story_tail_requests; the reply carries the keeper's event
    // after the position, next, frontier and status CL_SUCCESS, then, with the
    // keeper in mode off, no events and status CL_ERR_FRONTIER_UNAVAILABLE.
    bool const threeKeepers = argc == 3 && std::string(argv[2]) == "three-keepers";
    bool const roundTrip = argc == 3 && std::string(argv[2]) == "roundtrip";
    bool const tailCall = argc == 3 && std::string(argv[2]) == "tail";
    chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "player_response");
    if(roundTrip)
    {
        chl::PlaybackQueryResponse original(chl::PlaybackQueryId{42, {1, 2, 3, 4}});
        original.events.emplace_back(100, 7, 0, "first");
        original.events.emplace_back(250, 9, 3, "second");
        original.complete = false;
        original.complete_through = 1234567890123456789ull;
        original.holding_back = {
                {"ServiceId{ofi+tcp:127.0.0.1:6666:11}", chl::HoldingBackReason::NONE},
                {"ServiceId{ofi+tcp:127.0.0.1:6666:12}", chl::HoldingBackReason::NO_ANSWER},
                {"ServiceId{ofi+tcp:127.0.0.1:6666:13}", chl::HoldingBackReason::MODE_OFF},
                {"ServiceId{ofi+tcp:127.0.0.1:6666:14}", chl::HoldingBackReason::RESTART_GATE},
                {"", chl::HoldingBackReason::NO_ROSTER},
                {"", chl::HoldingBackReason::ARCHIVE_UNREADABLE},
                {"ServiceId{ofi+tcp:127.0.0.1:6666:15}", chl::HoldingBackReason::CLAIM},
                {"ServiceId{ofi+tcp:127.0.0.1:6666:16}", chl::HoldingBackReason::TRUNCATED},
        };
        original.next = chl::TailPosition::After(chl::Event(250, 9, 3));
        original.frontier = 987654321ull;
        original.status = chl::CL_ERR_FRONTIER_UNAVAILABLE;
        auto bytes = chl::rpc::serializeBulk(original);
        chl::PlaybackQueryResponse decoded;
        if(!chl::rpc::deserializeBulk(bytes.data(), bytes.size(), decoded))
        {
            std::cerr << "FAIL deserializeBulk failed" << std::endl;
            return 1;
        }
        bool ok = decoded.query_id == original.query_id && decoded.session == original.session &&
                  decoded.complete == original.complete && decoded.events.size() == original.events.size() &&
                  decoded.complete_through == original.complete_through &&
                  decoded.holding_back.size() == original.holding_back.size() && decoded.next == original.next &&
                  decoded.next.has_id && decoded.frontier == original.frontier &&
                  decoded.status == chl::CL_ERR_FRONTIER_UNAVAILABLE;
        for(size_t i = 0; ok && i < original.events.size(); ++i)
        {
            ok = decoded.events[i] == original.events[i] &&
                 decoded.events[i].log_record() == original.events[i].log_record();
        }
        for(size_t i = 0; ok && i < original.holding_back.size(); ++i)
        {
            ok = decoded.holding_back[i].keeper == original.holding_back[i].keeper &&
                 decoded.holding_back[i].reason == original.holding_back[i].reason;
        }
        if(!ok)
        {
            std::cerr << "FAIL roundtrip mismatch: complete_through=" << decoded.complete_through
                      << " holding_back=" << decoded.holding_back.size() << std::endl;
            return 1;
        }
        // Check exact wire order: query_id, events, complete, complete_through, holding_back, next,
        // frontier, status, session, EOF.
        {
            chl::rpc::BulkInputBuffer buffer(bytes.data(), bytes.size());
            std::istream stream(&buffer);
            cereal::BinaryInputArchive archive(stream);
            chl::ClientQueryId wire_query_id = 0;
            std::vector<chl::Event> wire_events;
            bool wire_complete = true;
            uint64_t wire_complete_through = 0;
            std::vector<chl::HoldingBack> wire_holding_back;
            chl::TailPosition wire_next;
            uint64_t wire_frontier = 0;
            int32_t wire_status = 0;
            archive(wire_query_id,
                    wire_events,
                    wire_complete,
                    wire_complete_through,
                    wire_holding_back,
                    wire_next,
                    wire_frontier,
                    wire_status);
            chl::ReaderSessionId wire_session{};
            for(auto& word: wire_session) archive(word);
            if(stream.peek() != std::char_traits<char>::eof() || wire_query_id != original.query_id ||
               wire_session != original.session || wire_complete != original.complete ||
               wire_complete_through != original.complete_through ||
               wire_holding_back.size() != original.holding_back.size() || wire_next != original.next ||
               wire_frontier != original.frontier || wire_status != original.status)
            {
                std::cerr << "FAIL wire-order decode mismatch" << std::endl;
                return 1;
            }
        }
    }
    margo_set_environment(nullptr);
    ABT_init(0, nullptr);
    struct State
    {
        chl::StoryChunkIngestionQueue ingestion;
        chl::PlayerDataStore store{ingestion};
        chl::ArchiveReadingRequestQueue archives;
        std::atomic<bool> release{false}, stop{false};
        // tail: the keeper reports ingest_window_mode off
        std::atomic<bool> modeOff{false};
        std::atomic<bool> wrongFetchMode{false};
        std::atomic<unsigned> fetches{0}, responses{0}, received{0};
        std::mutex lastMutex;
        chl::PlaybackQueryResponse lastResponse;
        std::shared_ptr<tl::engine> keepers, client;
    };
    auto state = std::make_shared<State>();
    std::string protocol = argv[1];
    state->keepers = std::make_shared<tl::engine>(protocol + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    state->client = std::make_shared<tl::engine>(protocol + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    auto native = std::make_unique<tl::engine>(protocol + "://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    chl::RpcTimeoutPolicy policy;
    policy.attempt_ms = 100;
    policy.transfer_ms = 200;
    policy.replay_ms = 1500;
    auto owner = std::make_shared<chl::PlaybackRpcOwner>(std::move(native), policy);
    auto runtime = std::make_shared<chl::rpc::RpcRuntime>(6);
    owner->attach(runtime);
    owner->initializeProcedure();
    root(*owner, state, 0);
    auto service = chl::PlaybackService::CreatePlaybackService(owner, 25, state->store, state->archives);
    auto serviceId = [&](tl::engine& engine, uint16_t provider)
    {
        std::string self = engine.self();
        return chl::ServiceId(protocol,
                              "127.0.0.1",
                              static_cast<uint16_t>(std::stoul(self.substr(self.rfind(':') + 1))),
                              provider);
    };
    auto keeper = state->keepers->define(
            "story_range_fetch",
            [state, roundTrip, tailCall](tl::request const& request,
                                         chl::StoryId story,
                                         uint64_t,
                                         uint64_t,
                                         uint64_t,
                                         chl::TailPosition const& start_after,
                                         bool include_open,
                                         chl::EventPredicate const&,
                                         uint64_t)
            {
                ++state->fetches;
                if(include_open == tailCall)
                    state->wrongFetchMode = true;
                while(!state->release) margo_thread_sleep(state->keepers->get_margo_instance(), 1);
                chl::HotRangeResponse reply;
                if(roundTrip || tailCall)
                {
                    reply.final_below = 175;
                    reply.frontier_state = chl::FrontierState::CLAIM;
                }
                if(roundTrip && include_open)
                    reply.unconfirmed_events.emplace_back(story, 180, 4, 2, "open");
                if(tailCall)
                {
                    // events at 150 and 160 held unconfirmed; the keeper serves
                    // those after the position, as fetchRange does
                    for(auto const& held: {chl::LogEvent(story, 150, 4, 0, "a"), chl::LogEvent(story, 160, 4, 1, "b")})
                    {
                        if(chl::isAfter(chl::Event(held.time(), held.clientId, held.index()), start_after))
                            reply.unconfirmed_events.push_back(held);
                    }
                    reply.hot_floor = 150;
                    reply.known_W = 120;
                    if(state->modeOff)
                    {
                        reply.final_below = 0;
                        reply.frontier_state = chl::FrontierState::MODE_OFF;
                    }
                }
                request.respond(reply);
            },
            uint16_t{31});
    auto keeper2 = state->keepers->define(
            "story_range_fetch",
            [state](tl::request const& request,
                    chl::StoryId,
                    uint64_t,
                    uint64_t,
                    uint64_t,
                    chl::TailPosition const&,
                    bool,
                    chl::EventPredicate const&,
                    uint64_t)
            {
                ++state->fetches;
                while(!state->release) margo_thread_sleep(state->keepers->get_margo_instance(), 1);
                chl::HotRangeResponse reply;
                request.respond(reply);
            },
            uint16_t{32});
    auto keeper3 = state->keepers->define(
            "story_range_fetch",
            [state](tl::request const& request,
                    chl::StoryId,
                    uint64_t,
                    uint64_t,
                    uint64_t,
                    chl::TailPosition const&,
                    bool,
                    chl::EventPredicate const&,
                    uint64_t)
            {
                ++state->fetches;
                chl::HotRangeResponse reply;
                request.respond(reply);
            },
            uint16_t{33});
    if(threeKeepers)
    {
        state->release = true;
        state->store.addStoryKeepers(
                19,
                {serviceId(*state->keepers, 31), serviceId(*state->keepers, 32), serviceId(*state->keepers, 33)});
    }
    else if(roundTrip || tailCall)
    {
        state->release = true;
        state->store.addStoryKeepers(19, {serviceId(*state->keepers, 31)});
    }
    else
        state->store.addStoryKeepers(19, {serviceId(*state->keepers, 31), serviceId(*state->keepers, 32)});
    auto receive = state->client->define(
            "receive_query_response",
            [state](tl::request const& request, tl::bulk& source)
            {
                std::vector<char> bytes(source.size());
                auto target = state->client->expose({{bytes.data(), bytes.size()}}, tl::bulk_mode::write_only);
                source.on(request.get_endpoint()) >> target;
                chl::PlaybackQueryResponse response;
                if(!chl::rpc::deserializeBulk(bytes.data(), bytes.size(), response))
                    return;
                {
                    std::lock_guard<std::mutex> lock(state->lastMutex);
                    state->lastResponse = response;
                }
                if(!response.complete && response.query_id > 0)
                    ++state->responses;
                ++state->received;
                request.respond(bytes.size());
            },
            uint16_t{41});
    auto archiveStream = tl::xstream::create();
    auto archives = archiveStream->make_thread(
            [state]
            {
                while(!state->stop)
                {
                    auto* request = state->archives.popReadingRequest();
                    if(request)
                    {
                        std::list<chl::StoryChunk*> empty;
                        request->queryResponseAgent->addArchivedEventsToQueryResponse(request->queryId,
                                                                                      request->responseIdentity,
                                                                                      empty,
                                                                                      chl::CL_SUCCESS,
                                                                                      request->endTime);
                        delete request;
                    }
                    else
                        margo_thread_sleep(state->client->get_margo_instance(), 1);
                }
            });
    auto remote = state->client->define("story_playback_request");
    auto destination = serviceId(*owner->engine, 25);
    std::string address;
    destination.get_service_as_string(address);
    auto peer = tl::provider_handle(state->client->lookup(address), 25);
    chl::ReaderSessionId const session{1, 2, 3, 4};
    bool early = true, ids = true;
    if(tailCall)
    {
        auto tailRemote = state->client->define("story_tail_request");
        unsigned expectedReplies = 0;
        auto requestTail = [&](uint32_t query, chl::TailPosition const& position)
        {
            uint32_t const ack = tailRemote.on(peer).timed(1000ms,
                                                           serviceId(*state->client, 41),
                                                           chl::PlaybackQueryId{query, session},
                                                           chl::StoryId{19},
                                                           std::string("chron"),
                                                           std::string("story"),
                                                           position,
                                                           uint32_t{10},
                                                           chl::EventPredicate{});
            ++expectedReplies;
            auto const until = Clock::now() + 1s;
            while((state->received < expectedReplies || hotCount(*owner, 0) != 0) && Clock::now() < until)
                std::this_thread::sleep_for(1ms);
            std::lock_guard<std::mutex> lock(state->lastMutex);
            return std::make_pair(ack, state->lastResponse);
        };
        auto const after = chl::TailPosition::After(chl::Event(150, 4, 0));
        struct TailCase
        {
            chl::TailPosition position;
            chl::TailPosition next;
            std::vector<chl::Event> events;
        };
        std::vector<TailCase> const cases{
                {chl::TailPosition::FromStart(), chl::TailPosition::FromTime(120), {}},
                {chl::TailPosition::FromTime(160), chl::TailPosition::FromTime(175), {{160, 4, 1}}},
                {after, chl::TailPosition::FromTime(175), {{160, 4, 1}}}};
        uint32_t query = 8;
        bool ok = true;
        for(auto const& [position, next, events]: cases)
        {
            auto const [ack, reply] = requestTail(query, position);
            ok = ack == query && state->received == expectedReplies && !state->wrongFetchMode &&
                 reply.query_id == query && reply.session == session && reply.complete && reply.events == events &&
                 reply.next == next && !reply.next.has_id && reply.frontier == 175u &&
                 reply.status == chl::CL_SUCCESS && reply.holding_back.size() == 1u &&
                 reply.holding_back[0].reason == chl::HoldingBackReason::CLAIM;
            if(!ok)
            {
                std::cerr << "FAIL tail reply for position " << position.time << ":" << position.has_id
                          << " ack=" << ack << " received=" << state->received << " events=" << reply.events.size()
                          << " wrong_fetch_mode=" << state->wrongFetchMode << " frontier=" << reply.frontier
                          << std::endl;
                break;
            }
            ++query;
        }
        if(ok)
        {
            state->modeOff = true;
            auto const [ack, reply] = requestTail(query, after);
            ok = ack == query && state->received == expectedReplies && !state->wrongFetchMode &&
                 reply.query_id == query && reply.session == session &&
                 reply.status == chl::CL_ERR_FRONTIER_UNAVAILABLE && reply.events.empty() && reply.next == after &&
                 reply.next.has_id && reply.frontier == 0u && reply.holding_back.size() == 1u &&
                 reply.holding_back[0].reason == chl::HoldingBackReason::MODE_OFF;
            if(!ok)
            {
                std::cerr << "FAIL mode-off tail reply ack=" << ack << " received=" << state->received
                          << " status=" << reply.status << " events=" << reply.events.size() << std::endl;
            }
        }
        state->stop = true;
        archives->join();
        archiveStream->join();
        if(!ok)
            return 1;
        std::cout << "PASS story_tail_request uses sealed fetches from the start, a time, and an identity; "
                     "a keeper in mode off gives CL_ERR_FRONTIER_UNAVAILABLE"
                  << std::endl;
        return 0;
    }
    if(roundTrip)
    {
        uint32_t ack = remote.on(peer).timed(1000ms,
                                             serviceId(*state->client, 41),
                                             chl::PlaybackQueryId{7, session},
                                             chl::StoryId{19},
                                             std::string("chron"),
                                             std::string("story"),
                                             uint64_t{100},
                                             uint64_t{200},
                                             chl::EventPredicate{});
        auto until = Clock::now() + 1s;
        while((state->received < 1 || hotCount(*owner, 0) != 0) && Clock::now() < until)
            std::this_thread::sleep_for(1ms);
        state->stop = true;
        archives->join();
        archiveStream->join();
        std::lock_guard<std::mutex> lock(state->lastMutex);
        auto const expectedKeeper = chl::to_string(serviceId(*state->keepers, 31));
        bool ok = ack == 7 && state->received == 1 && !state->wrongFetchMode && state->lastResponse.query_id == 7 &&
                  state->lastResponse.session == session && state->lastResponse.complete &&
                  state->lastResponse.events.size() == 1 && state->lastResponse.events.front().time() == 180u &&
                  state->lastResponse.complete_through == 175u && state->lastResponse.holding_back.size() == 1u &&
                  state->lastResponse.holding_back[0].keeper == expectedKeeper &&
                  state->lastResponse.holding_back[0].reason == chl::HoldingBackReason::CLAIM;
        if(!ok)
        {
            std::cerr << "FAIL wire reply complete_through=" << state->lastResponse.complete_through
                      << " holding_back=" << state->lastResponse.holding_back.size() << std::endl;
            return 1;
        }
        std::cout << "PASS PlaybackQueryResponse carries complete_through and holding_back on the wire" << std::endl;
        return 0;
    }
    if(threeKeepers)
    {
        uint32_t ack = remote.on(peer).timed(1000ms,
                                             serviceId(*state->client, 41),
                                             chl::PlaybackQueryId{1, session},
                                             chl::StoryId{19},
                                             std::string("chron"),
                                             std::string("story"),
                                             uint64_t{100},
                                             uint64_t{200},
                                             chl::EventPredicate{});
        auto until = Clock::now() + 1s;
        while((state->received < 1 || hotCount(*owner, 0) != 0) && Clock::now() < until)
            std::this_thread::sleep_for(1ms);
        std::cout << "ack=" << ack << " replies=" << state->received << " hot_calls=" << state->fetches
                  << " hot_permits=" << hotCount(*owner, 0) << std::endl;
        bool fetchedAll = ack == 1 && state->received == 1 && state->fetches == 3 && hotCount(*owner, 0) == 0;
        state->stop = true;
        archives->join();
        archiveStream->join();
        if(!fetchedAll)
            return 1;
        std::cout << "PASS a replay fetches from all three keepers of its story" << std::endl;
        return 0;
    }
    for(uint32_t query = 1; query <= 3; ++query)
    {
        auto before = Clock::now();
        uint32_t ack = remote.on(peer).timed(600ms,
                                             serviceId(*state->client, 41),
                                             chl::PlaybackQueryId{query, session},
                                             chl::StoryId{19},
                                             std::string("chron"),
                                             std::string("story"),
                                             uint64_t{100},
                                             uint64_t{200},
                                             chl::EventPredicate{});
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - before).count();
        if(query == 1)
            early = ms < 70;
        ids = ids && ack == query;
        auto until = Clock::now() + 1s;
        while(state->responses < query && Clock::now() < until) std::this_thread::sleep_for(1ms);
        std::cout << "query=" << query << " ack=" << ack << " ack_ms=" << ms << " replies=" << state->responses
                  << " hot_calls=" << state->fetches << " hot_permits=" << hotCount(*owner, 0) << std::endl;
    }
    // Both keepers hold every fetch. Each fetch's timed forward is cancelled
    // and returns, so it gives back its slot and hot permit, and every query
    // fetches from both keepers again.
    bool bounded = early && ids && state->responses == 3 && state->fetches == 6 && hotCount(*owner, 0) == 0;
    state->stop = true;
    archives->join();
    archiveStream->join();
    state->release = true;
    if(!bounded)
        return 1;
    std::cout << "PASS every query answers and unanswered hot children give their slots back" << std::endl;
    return 0;
}
