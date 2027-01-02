#include "ClientNativePeer.h"
#include <chronolog_client.h>
#include <ConnectResponseMsg.h>
#include <AcquireStoryResponseMsg.h>
#include <EventFields.h>
#include <EventPredicate.h>
#include <RenewAcquisitionsResponseMsg.h>
#include <TaskClaimWire.h>
#include <PlaybackQueryResponse.h>
#include <private/RpcBulkSerialization.h>
#include <private/PlaybackSubmitAck.h>
#include <margo.h>
#include <thallium.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/tuple.hpp>
#include <thallium/serialization/stl/vector.hpp>
#include <thallium/serialization/stl/pair.hpp>
#include <cereal/types/string.hpp>
#include <cereal/types/tuple.hpp>
#include <cereal/types/vector.hpp>
#include <algorithm>
#include <array>
#include <sys/prctl.h>
#include <signal.h>
#include <memory>
using namespace chronolog;
namespace
{
void capturePredicate(test::PeerPredicate& captured, EventPredicate const& predicate)
{
    auto const bytes = rpc::serializeBulk(predicate);
    if(bytes.size() > sizeof(captured.bytes))
    {
        captured.size = 0;
        return;
    }
    std::memcpy(captured.bytes, bytes.data(), bytes.size());
    captured.size = bytes.size();
}

EventSequence sequenceOf(test::PeerEvent const& saved) { return {saved.time, saved.clientId, saved.eventIndex}; }

std::vector<EventSequence> savedSequences(test::PeerState const& state, unsigned route, StoryId story, uint64_t n)
{
    std::vector<EventSequence> sequences;
    unsigned const count = state.eventCount.load(std::memory_order_acquire);
    for(unsigned slot = 0; slot < count; ++slot)
    {
        auto const& saved = state.events[slot];
        if(saved.route == route && saved.storyId == story)
            sequences.push_back(sequenceOf(saved));
    }
    std::sort(sequences.begin(), sequences.end());
    if(sequences.size() > n)
        sequences.erase(sequences.begin(), sequences.end() - n);
    return sequences;
}

std::vector<LogEvent>
savedPayloads(test::PeerState const& state, unsigned route, StoryId story, std::vector<EventSequence> const& sequences)
{
    auto const* end = state.events + state.eventCount.load(std::memory_order_acquire);
    std::vector<LogEvent> payloads;
    for(auto const& sequence: sequences)
    {
        auto const* saved =
                std::find_if(state.events,
                             end,
                             [&](test::PeerEvent const& event) {
                                 return event.route == route && event.storyId == story && sequenceOf(event) == sequence;
                             });
        if(saved == end)
            return {};
        auto const& fields = state.eventFields[saved - state.events];
        // A short payload reply makes playback report an error.
        if(saved->size >= sizeof(saved->record) || fields.size > sizeof(fields.bytes))
            return {};
        payloads.emplace_back(story,
                              saved->time,
                              saved->clientId,
                              saved->eventIndex,
                              std::string(saved->record, saved->size),
                              std::string(fields.bytes, fields.size));
    }
    return payloads;
}

// False when the gate was armed and the Python counter did not advance
// gilGateTicks times after this call. The handler then answers an error so
// the client returns instead of waiting out its RPC budget.
bool gilGateOpen(test::PeerState* state, margo_instance_id mid)
{
    unsigned const need = state->gilGateTicks.load(std::memory_order_acquire);
    if(need == 0)
        return true;
    uint64_t const base = state->gilBeats.load(std::memory_order_acquire);
    unsigned timeoutMs = state->gilGateTimeoutMs.load(std::memory_order_acquire);
    if(timeoutMs == 0)
        timeoutMs = 3000;
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while(state->gilBeats.load(std::memory_order_acquire) - base < need)
    {
        if(std::chrono::steady_clock::now() >= deadline)
        {
            state->gilGateTimeouts.fetch_add(1, std::memory_order_acq_rel);
            return false;
        }
        margo_thread_sleep(mid, 5);
    }
    return true;
}

template <typename... Args>
void respondToTaskClaim(margo_instance_id mid, thallium::request const& req, Args const&... values)
{
    auto args = std::make_tuple(std::cref(values)...);
    std::tuple<> context;
    thallium::meta_proc_fn encode = [&](hg_proc_t proc)
    { return thallium::proc_object_encode(proc, args, mid, context); };
    // The caller may have reached its deadline and retired its MID.
    margo_respond_timed(req.native_handle(), &encode, 100);
}

TaskClaimReply taskClaimReply(std::string const& chronicle,
                              std::string const& task,
                              uint64_t number,
                              TaskClaimState state,
                              uint64_t seconds = 0)
{
    constexpr uint64_t nsPerSecond = 1000000000;
    TaskClaimReply reply;
    reply.now =
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                    .count();
    auto& claim = reply.claim.emplace();
    claim.chronicle = chronicle;
    claim.task = task;
    claim.number = number;
    claim.state = state;
    claim.claimed_at = reply.now;
    claim.until = reply.now + std::min(seconds, (UINT64_MAX - reply.now) / nsPerSecond) * nsPerSecond;
    return reply;
}

// Each task claim handler uses its own settings and records its arguments
// before the test sees the call count advance.
template <typename Reply, typename... Args>
void answerTaskClaim(test::PeerState& state,
                     margo_instance_id mid,
                     thallium::request const& req,
                     test::TaskClaimRpc method,
                     Reply reply,
                     Args const&... args)
{
    auto& control = state.taskClaim(method);
    auto const delay = control.delayMs.load();
    auto const format = control.replyFormat.load();
    reply.status = control.status.load();
    if constexpr(std::is_same_v<Reply, TaskClaimReply>)
    {
        if(reply.status != CL_SUCCESS)
        {
            reply.claim.reset();
            reply.own = false;
        }
    }
    auto const serializedReply = control.replyOverride.load();
    if(!serializedReply.empty() && !rpc::deserializeBulk(serializedReply.data(), serializedReply.size(), reply))
        throw std::runtime_error("Invalid task claim peer reply override");
    auto drop = control.dropReplies.load();
    while(drop && !control.dropReplies.compare_exchange_weak(drop, drop - 1)) {}
    control.saveRequest(rpc::serializeBulk(std::tie(args...)));
    ++control.calls;
    if(drop)
    {
        // Make no reply available during the test. At shutdown attempt the
        // response so Mercury frees the incoming handle.
        while(!state.stop.load()) margo_thread_sleep(mid, 1);
        respondToTaskClaim(mid, req, reply);
        return;
    }
    auto const until = std::chrono::steady_clock::now() + std::chrono::milliseconds(delay);
    while(!state.stop.load() && std::chrono::steady_clock::now() < until) margo_thread_sleep(mid, 1);
    if(!state.stop.load() && !gilGateOpen(&state, mid))
        reply.status = CL_ERR_UNKNOWN;
    if(format == test::TaskClaimReplyFormat::Empty)
        respondToTaskClaim(mid, req);
    else if(format == test::TaskClaimReplyFormat::StatusOnly)
        respondToTaskClaim(mid, req, reply.status);
    else
        respondToTaskClaim(mid, req, reply);
}
} // namespace
int main(int argc, char** argv)
{
    prctl(PR_SET_PDEATHSIG, SIGTERM);
    if(getppid() == 1)
        return 2;
    if(argc != 3)
        return 2;
    auto* state = static_cast<test::PeerState*>(
            mmap(nullptr, sizeof(test::PeerState), PROT_READ | PROT_WRITE, MAP_SHARED, 198, 0));
    close(198);
    if(state == MAP_FAILED)
        return 2;
    std::string protocol = argv[1];
    bool clock = std::string(argv[2]) == "clock";
    auto mid = margo_init((protocol + "://127.0.0.1:0").c_str(), MARGO_SERVER_MODE, 1, 1);
    if(mid == MARGO_INSTANCE_NULL)
        return 3;
    thallium::engine engine(mid);
    auto address = static_cast<std::string>(engine.self());
    auto port = static_cast<uint16_t>(std::stoul(address.substr(address.rfind(':') + 1)));
    uint16_t provider = clock ? 51 : 73;
    std::vector<thallium::remote_procedure> calls;
    calls.push_back(engine.define(
            "Connect",
            [state, mid](thallium::request const& req, uint32_t, ClientId id, uint32_t)
            {
                ++state->connects;
                if(!gilGateOpen(state, mid))
                {
                    req.respond(ConnectResponseMsg(CL_ERR_UNKNOWN, id, 0));
                    return;
                }
                if(state->delayConnect.load())
                    margo_thread_sleep(mid, state->connectDelayMs.load());
                int status = CL_SUCCESS;
                if(state->registryFaithful.load())
                {
                    uint64_t absent = 0;
                    if(!state->registeredClient.compare_exchange_strong(absent, id))
                        status = CL_ERR_INVALID_ARG;
                }
                req.respond(ConnectResponseMsg(status, id, state->leaseSecs.load()));
            },
            provider));
    calls.push_back(engine.define(
            "Disconnect",
            [state, mid](thallium::request const& req, ClientId id)
            {
                ++state->disconnects;
                if(!gilGateOpen(state, mid))
                {
                    req.respond(CL_ERR_UNKNOWN);
                    return;
                }
                if(state->delayDisconnect.load())
                    margo_thread_sleep(mid, state->disconnectDelayMs.load());
                if(state->registryFaithful.load())
                {
                    // Match the Visor's Disconnect contract: release every
                    // acquisition, then remove the packed client identity.
                    state->liveAcquisitions = 0;
                    state->registeredClient.compare_exchange_strong(id, 0);
                }
                req.respond(CL_SUCCESS);
            },
            provider));
    calls.push_back(engine.define(
            "RenewAcquisitions",
            [state, mid](thallium::request const& req, ClientId, std::vector<StoryId> const& stories)
            {
                unsigned index = state->renewals.load();
                if(index < 8)
                    state->renewalTimesNs[index] = std::chrono::steady_clock::now().time_since_epoch().count();
                state->lastRenewalSize = static_cast<unsigned>(stories.size());
                state->lastRenewalStory = stories.empty() ? 0 : stories.front();
                ++state->renewals;
                if(auto delay = state->renewalDelayMs.load())
                    margo_thread_sleep(mid, delay);
                req.respond(
                        RenewAcquisitionsResponseMsg(state->renewalStatus.load(),
                                                     state->renewNotHeld.load() ? stories : std::vector<StoryId>{}));
                ++state->renewalReplies;
            },
            provider));
    using test::TaskClaimRpc;
    auto claim = [state, mid](TaskClaimRpc method)
    {
        return [state, mid, method](thallium::request const& req, ClientId id, TaskClaimRequest const& request)
        {
            auto const number = request.after == UINT64_MAX ? 1 : request.after + 1;
            auto reply = taskClaimReply(request.chronicle, request.task, number, TaskClaimState::Held, request.seconds);
            reply.own = true;
            reply.request_id = request.request_id;
            reply.claim->request_id = request.request_id;
            reply.claim->holder = request.holder;
            reply.claim->note = request.note;
            answerTaskClaim(*state, mid, req, method, std::move(reply), id, request);
        };
    };
    calls.push_back(engine.define("ClaimTask", claim(TaskClaimRpc::Claim), provider));
    calls.push_back(engine.define("TakeOverTaskClaim", claim(TaskClaimRpc::TakeOver), provider));
    calls.push_back(engine.define(
            "ExtendTaskClaim",
            [state, mid](thallium::request const& req,
                         ClientId id,
                         std::string const& chronicle,
                         std::string const& task,
                         uint64_t number,
                         uint64_t seconds,
                         TaskClaimWireNote const& note)
            {
                auto reply = taskClaimReply(chronicle, task, number, TaskClaimState::Held, seconds);
                reply.claim->note = note.value.value_or("");
                answerTaskClaim(*state,
                                mid,
                                req,
                                TaskClaimRpc::Extend,
                                std::move(reply),
                                id,
                                chronicle,
                                task,
                                number,
                                seconds,
                                note);
            },
            provider));
    calls.push_back(engine.define(
            "FinishTaskClaim",
            [state, mid](thallium::request const& req,
                         ClientId id,
                         std::string const& chronicle,
                         std::string const& task,
                         uint64_t number,
                         TaskClaimState outcome,
                         TaskClaimWireResult const& result,
                         TaskClaimWireNote const& note)
            {
                auto reply = taskClaimReply(chronicle, task, number, outcome);
                reply.claim->note = note.value.value_or("");
                reply.claim->result = result.value;
                answerTaskClaim(*state,
                                mid,
                                req,
                                TaskClaimRpc::Finish,
                                std::move(reply),
                                id,
                                chronicle,
                                task,
                                number,
                                outcome,
                                result,
                                note);
            },
            provider));
    calls.push_back(engine.define(
            "ReleaseTaskClaim",
            [state, mid](thallium::request const& req,
                         ClientId id,
                         std::string const& chronicle,
                         std::string const& task,
                         uint64_t number)
            {
                auto reply = taskClaimReply(chronicle, task, number, TaskClaimState::Released);
                answerTaskClaim(*state, mid, req, TaskClaimRpc::Release, std::move(reply), id, chronicle, task, number);
            },
            provider));
    calls.push_back(engine.define(
            "ListTaskClaims",
            [state, mid](thallium::request const& req, ClientId id, TaskClaimQuery const& query)
            { answerTaskClaim(*state, mid, req, TaskClaimRpc::List, TaskClaimList{}, id, query); },
            provider));
    calls.push_back(engine.define(
            "ReleaseStory",
            [state, mid](thallium::request const& req, ClientId, std::string const&, std::string const&)
            {
                ++state->releases;
                if(!gilGateOpen(state, mid))
                {
                    req.respond(CL_ERR_UNKNOWN);
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(CL_SUCCESS);
            },
            provider));
    calls.push_back(engine.define(
            "CreateChronicle",
            [state, mid](thallium::request const& req, ClientId, std::string const&)
            {
                if(!gilGateOpen(state, mid))
                {
                    req.respond(CL_ERR_UNKNOWN);
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(CL_SUCCESS);
            },
            provider));
    calls.push_back(engine.define(
            "DestroyChronicle",
            [state, mid](thallium::request const& req, ClientId, std::string const&)
            {
                if(!gilGateOpen(state, mid))
                {
                    req.respond(CL_ERR_UNKNOWN);
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(CL_SUCCESS);
            },
            provider));
    calls.push_back(engine.define(
            "DestroyStory",
            [state, mid](thallium::request const& req, ClientId, std::string const&, std::string const&)
            {
                ++state->destroys;
                state->destroyedGeneration = state->storyGeneration.load();
                if(!gilGateOpen(state, mid))
                {
                    req.respond(CL_ERR_UNKNOWN);
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(CL_SUCCESS);
            },
            provider));
    calls.push_back(engine.define(
            "ShowChronicles",
            [state, mid](thallium::request const& req, ClientId)
            {
                if(!gilGateOpen(state, mid))
                {
                    req.respond(std::make_pair(static_cast<int>(CL_ERR_UNKNOWN), std::vector<std::string>{}));
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(std::make_pair(CL_SUCCESS, std::vector<std::string>{"late"}));
            },
            provider));
    calls.push_back(engine.define(
            "ShowStories",
            [state, mid](thallium::request const& req, ClientId, std::string const&)
            {
                if(!gilGateOpen(state, mid))
                {
                    req.respond(std::make_pair(static_cast<int>(CL_ERR_UNKNOWN), std::vector<std::string>{}));
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                req.respond(std::make_pair(CL_SUCCESS, std::vector<std::string>{"a"}));
            },
            provider));
    std::array<margo_instance_id, 3> keepers{MARGO_INSTANCE_NULL, MARGO_INSTANCE_NULL, MARGO_INSTANCE_NULL};
    std::vector<std::unique_ptr<thallium::engine>> keeperWrappers;
    std::vector<ServiceId> roster;
    auto save = [state, mid](LogEvent const& event, unsigned route, bool durable)
    {
        while(state->eventWriter.test_and_set(std::memory_order_acquire)) margo_thread_sleep(mid, 1);
        unsigned index = state->eventCount.load();
        if(index < 16)
        {
            auto& saved = state->events[index];
            saved.time = event.time();
            saved.storyId = event.storyId;
            saved.clientId = event.clientId;
            saved.size = event.logRecord.size();
            saved.last = event.logRecord.empty() ? 0 : event.logRecord.back();
            saved.eventIndex = event.eventIndex;
            saved.route = route;
            saved.durable = durable ? 1 : 0;
            auto const copied = std::min(event.logRecord.size(), sizeof(saved.record) - 1);
            std::memcpy(saved.record, event.logRecord.data(), copied);
            saved.record[copied] = '\0';
            auto& fields = state->eventFields[index];
            fields.size = event.fieldsBlock.size();
            std::memcpy(fields.bytes, event.fieldsBlock.data(), std::min(fields.size, sizeof(fields.bytes)));
            state->eventCount.store(index + 1, std::memory_order_release);
        }
        state->eventWriter.clear(std::memory_order_release);
    };
    for(unsigned i = 0; i < (clock ? 3u : 1u); ++i)
    {
        thallium::engine* keeper = &engine;
        uint16_t keeperPort = port;
        if(clock)
        {
            keepers[i] = margo_init((protocol + "://127.0.0.1:0").c_str(), MARGO_SERVER_MODE, 1, 1);
            if(keepers[i] == MARGO_INSTANCE_NULL)
                return 3;
            keeperWrappers.push_back(std::make_unique<thallium::engine>(keepers[i]));
            keeper = keeperWrappers.back().get();
            auto address = static_cast<std::string>(keeper->self());
            keeperPort = static_cast<uint16_t>(std::stoul(address.substr(address.rfind(':') + 1)));
        }
        roster.emplace_back(protocol, "127.0.0.1", keeperPort, clock ? 52 : 74);
        calls.push_back(keeper->define(
                "tail_get_sequences",
                [state, mid, i](thallium::request const& req, StoryId story, uint64_t n)
                {
                    ++state->sequenceCalls;
                    if(!gilGateOpen(state, mid))
                        return;
                    if(auto delay = state->sequenceDelayMs.load();
                       delay && (state->delaySequenceMask.load() & (1u << i)))
                        margo_thread_sleep(mid, delay);
                    while(state->blockSequences.load() && (state->delaySequenceMask.load() & (1u << i)))
                        margo_thread_sleep(mid, 1);
                    if(!state->dropSequences.load())
                    {
                        if(state->playbackSaved.load())
                            req.respond(savedSequences(*state, i, story, n));
                        else
                            req.respond(std::vector<EventSequence>{EventSequence(100 + i, 1, 0)});
                        ++state->sequenceReplies;
                    }
                },
                clock ? 52 : 74));
        calls.push_back(keeper->define(
                "tail_get_events",
                [state, mid, clock, i](thallium::request const& req,
                                       StoryId story,
                                       std::vector<EventSequence> const& seqs)
                {
                    ++state->payloadCalls;
                    if(auto delay = state->payloadDelayMs.load())
                        margo_thread_sleep(mid, delay);
                    std::vector<LogEvent> result;
                    if(!state->shortPayloads.load() && state->playbackSaved.load())
                        result = savedPayloads(*state, i, story, seqs);
                    else if(!state->shortPayloads.load())
                        for(auto const& seq: seqs)
                        {
                            auto const time = std::get<0>(seq);
                            auto block = clock && i != 1 ? encodeEventFields({"", std::to_string(time), {}, {}})
                                                         : std::string{};
                            result.emplace_back(story,
                                                time,
                                                std::get<1>(seq),
                                                std::get<2>(seq),
                                                "tail",
                                                std::move(block));
                        }
                    if(!state->dropPayloads.load())
                    {
                        req.respond(result);
                        ++state->payloadReplies;
                    }
                },
                clock ? 52 : 74));
        calls.push_back(keeper->define(
                "record_event",
                [state, mid, i, save](thallium::request const& req, LogEvent const& event)
                {
                    ++state->records;
                    if(!gilGateOpen(state, mid))
                    {
                        req.respond(static_cast<int>(CL_ERR_UNKNOWN));
                        return;
                    }
                    if(auto delay = state->recordDelayMs.load())
                        margo_thread_sleep(mid, delay);
                    while(state->blockRecords.load()) margo_thread_sleep(mid, 1);
                    int status = state->recordStatus.load();
                    if(status != 0)
                    {
                        req.respond(status);
                        return;
                    }
                    save(event, i, false);
                    if(!state->dropRecordReply.load())
                        req.respond(0);
                },
                clock ? 52 : 74));
        calls.push_back(keeper->define(
                "record_event_durable",
                [state, mid, i, save](thallium::request const& req,
                                      std::string const& chronicle,
                                      std::string const& story,
                                      LogEvent const& event)
                {
                    ++state->durableCalls;
                    if(auto delay = state->durableDelayMs.load())
                        margo_thread_sleep(mid, delay);
                    std::strncpy(state->durableChronicle, chronicle.c_str(), sizeof(state->durableChronicle) - 1);
                    std::strncpy(state->durableStory, story.c_str(), sizeof(state->durableStory) - 1);
                    save(event, i, true);
                    unsigned drop = state->durableDropReplies.load();
                    while(drop > 0 && !state->durableDropReplies.compare_exchange_weak(drop, drop - 1)) {}
                    if(drop != 0)
                    {
                        // Mercury keeps a request's handle until it is
                        // answered, and an open handle stops the peer's
                        // finalize from freeing Mercury. So a dropped reply is
                        // sent once the test stops the peer, after the client
                        // has gone; it can only fail then.
                        while(!state->stop.load()) margo_thread_sleep(mid, 1);
                        try
                        {
                            req.respond(state->durableStatus.load());
                        }
                        catch(...)
                        {}
                        return;
                    }
                    req.respond(state->durableStatus.load());
                },
                clock ? 52 : 74));
    }
    auto receiveQueryResponse = engine.define("receive_query_response");
    calls.push_back(engine.define(
            "story_playback_request",
            [state, &engine, &receiveQueryResponse, mid](thallium::request const& req,
                                                         ServiceId const& receiver,
                                                         PlaybackQueryId const& query,
                                                         StoryId,
                                                         std::string const&,
                                                         std::string const&,
                                                         uint64_t start,
                                                         uint64_t end,
                                                         EventPredicate const& predicate)
            {
                ++state->replayCalls;
                if(state->captureReadPredicates)
                    capturePredicate(state->replayPredicate, predicate);
                if(state->refuseReadPredicate)
                {
                    req.respond(kPlaybackInvalidArgument);
                    return;
                }
                if(!gilGateOpen(state, mid))
                {
                    req.respond(query.id + 1);
                    return;
                }
                if(state->delay.load())
                    margo_thread_sleep(mid, 150);
                if(state->replayBadAck.load())
                {
                    req.respond(query.id + 1);
                    return;
                }
                req.respond(query.id);
                if(state->replayDropResponse.load())
                    return;
                PlaybackQueryResponse response(query);
                response.complete = state->replayComplete.load();
                response.complete_through = state->replayCompleteThrough.load();
                bool filterRange = state->replayFilterRange.load();
                if(filterRange)
                    response.complete_through = std::min(response.complete_through, end);
                unsigned const eventCount = std::min(state->replayEventCount.load(), 16u);
                for(unsigned i = 0; i < eventCount; ++i)
                {
                    auto time = filterRange ? state->replayTimes[i] : 150 + i;
                    if(filterRange && (time < start || time >= end))
                        continue;
                    response.events.emplace_back(
                            time,
                            1,
                            i,
                            "ev-" + std::to_string(i),
                            std::string(state->replayFields[i].bytes,
                                        std::min(state->replayFields[i].size, sizeof(state->replayFields[i].bytes))));
                }
                unsigned const hbCount = std::min(state->replayHoldingBackCount.load(), 8u);
                for(unsigned i = 0; i < hbCount; ++i)
                {
                    HoldingBack entry;
                    entry.keeper = state->replayHoldingBack[i].keeper;
                    entry.reason = static_cast<HoldingBackReason>(state->replayHoldingBack[i].reason);
                    response.holding_back.push_back(std::move(entry));
                }
                auto bytes = rpc::serializeBulk(response);
                auto bulk = engine.expose({{bytes.data(), bytes.size()}}, thallium::bulk_mode::read_only);
                std::string destination;
                receiver.get_service_as_string(destination);
                try
                {
                    auto target = thallium::provider_handle(engine.lookup(destination), receiver.getProviderId());
                    receiveQueryResponse.on(target)(bulk);
                }
                catch(...)
                {}
            },
            provider));
    calls.push_back(engine.define(
            "story_tail_request",
            [state, &engine, &receiveQueryResponse, mid](thallium::request const& req,
                                                         ServiceId const& receiver,
                                                         PlaybackQueryId const& query,
                                                         StoryId,
                                                         std::string const&,
                                                         std::string const&,
                                                         TailPosition const& after,
                                                         uint32_t const& maxEvents,
                                                         EventPredicate const& predicate)
            {
                ++state->tailCalls;
                if(state->captureReadPredicates)
                    capturePredicate(state->tailPredicate, predicate);
                if(state->refuseReadPredicate)
                {
                    req.respond(kPlaybackInvalidArgument);
                    return;
                }
                state->tailMaxEvents = maxEvents;
                state->tailAfterTime = after.time;
                state->tailAfterClient = after.client_id;
                state->tailAfterIndex = after.index;
                state->tailAfterHasId = after.has_id;
                if(state->tailBadAck.load())
                {
                    req.respond(query.id + 1);
                    return;
                }
                req.respond(query.id);
                ++state->tailAcks;
                if(state->tailDropResponse.load())
                    return;
                while(state->tailHoldResponse.load() && !state->stop.load()) margo_thread_sleep(mid, 1);
                if(state->stop.load() && state->tailHoldResponse.load())
                    return;
                if(state->tailDropResponse.load())
                    return;
                if(unsigned const delayMs = state->tailReplyDelayMs.load(); delayMs > 0)
                    margo_thread_sleep(mid, delayMs);
                unsigned emptyReplies = state->tailEmptyReplies.load();
                while(emptyReplies > 0 &&
                      !state->tailEmptyReplies.compare_exchange_weak(emptyReplies, emptyReplies - 1))
                {}
                PlaybackQueryResponse response(query);
                response.complete = state->replayComplete.load();
                response.complete_through = state->replayCompleteThrough.load();
                unsigned const eventCount = emptyReplies > 0 ? 0u : std::min(state->tailEventCount.load(), 16u);
                for(unsigned i = 0; i < eventCount; ++i)
                    response.events.emplace_back(150 + i, 1, i, "ev-" + std::to_string(i));
                unsigned const hbCount = std::min(state->replayHoldingBackCount.load(), 8u);
                for(unsigned i = 0; i < hbCount; ++i)
                {
                    HoldingBack entry;
                    entry.keeper = state->replayHoldingBack[i].keeper;
                    entry.reason = static_cast<HoldingBackReason>(state->replayHoldingBack[i].reason);
                    response.holding_back.push_back(std::move(entry));
                }
                response.status = state->tailStatus.load();
                response.frontier = state->tailFrontier.load();
                response.next.time = state->tailNextTime.load();
                response.next.has_id = state->tailNextHasId.load();
                response.next.client_id = state->tailNextClient.load();
                response.next.index = state->tailNextIndex.load();
                if(emptyReplies > 0)
                    response.next = TailPosition::FromTime(state->tailEmptyNextTime.load());
                try
                {
                    std::string destination;
                    receiver.get_service_as_string(destination);
                    auto target = thallium::provider_handle(engine.lookup(destination), receiver.getProviderId());
                    auto send_page = [&](PlaybackQueryResponse& page)
                    {
                        auto bytes = rpc::serializeBulk(page);
                        auto bulk = engine.expose({{bytes.data(), bytes.size()}}, thallium::bulk_mode::read_only);
                        receiveQueryResponse.on(target)(bulk);
                    };
                    if(state->tailSendStalePageFirst.load())
                    {
                        auto old = query;
                        old.session[0] ^= 1;
                        PlaybackQueryResponse stale(old);
                        stale.events.emplace_back(9000, 13, 0, "page from the old reader session");
                        stale.next = TailPosition::FromTime(9001);
                        stale.frontier = 9001;
                        send_page(stale);
                    }
                    send_page(response);
                }
                catch(...)
                {}
            },
            provider));
    auto acquire = [state, mid, roster, clock, protocol, port, provider](std::atomic<unsigned>& count)
    {
        return [&count, state, mid, roster, clock, protocol, port, provider](thallium::request const& req,
                                                                             ClientId,
                                                                             std::string const&,
                                                                             std::string const& story)
        {
            ++count;
            while(state->blockAcquires.load()) margo_thread_sleep(mid, 1);
            if(!gilGateOpen(state, mid))
            {
                req.respond(AcquireStoryResponseMsg(CL_ERR_UNKNOWN, 0, {}, ServiceId(), 0));
                return;
            }
            if(state->delay.load())
                margo_thread_sleep(mid, 150);
            if(state->registryFaithful.load() && state->acquireStatus.load() == CL_SUCCESS && state->roster.load())
                ++state->liveAcquisitions;
            auto assigned = roster;
            if(clock && state->keeperCount.load() < assigned.size())
                assigned.resize(state->keeperCount.load());
            ServiceId const player =
                    state->replayEnabled.load() ? ServiceId(protocol, "127.0.0.1", port, provider) : ServiceId();
            req.respond(AcquireStoryResponseMsg(state->acquireStatus.load(),
                                                clock && story != "a" ? 2 : 1,
                                                clock || state->roster.load() ? assigned : std::vector<ServiceId>{},
                                                player,
                                                state->leaseSecs.load()));
        };
    };
    calls.push_back(engine.define("AcquireStory", acquire(state->acquisitions), provider));
    calls.push_back(engine.define("AcquireExistingStory", acquire(state->existingAcquisitions), provider));
    if(write(199, &port, sizeof(port)) != sizeof(port))
        return 4;
    close(199);
    while(!state->stop.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    state->blockRecords = false;
    // Margo drains delayed handlers before freeing their registration data.
    // Deregistering now would invalidate serialization inside a late respond.
    for(auto keeper: keepers)
        if(keeper != MARGO_INSTANCE_NULL)
            margo_finalize_and_wait(keeper);
    keeperWrappers.clear();
    margo_finalize_and_wait(mid);
    calls.clear();
    munmap(state, sizeof(test::PeerState));
    return 0;
}
