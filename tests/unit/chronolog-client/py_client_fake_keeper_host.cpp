// Minimal stdin/stdout controller wrapping test::NativePeer so Python client
// unit tests can run py_chronolog_client against a real fake keeper without
// sharing C++ struct layouts across languages.
#include "ClientNativePeer.h"
#include "EventFields.h"
#include <charconv>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>
#include <utility>

namespace
{
using chronolog::test::PeerState;
using chronolog::test::TaskClaimRpc;

void taskClaimCommand(PeerState& state, std::string const& command, std::istream& in)
{
    std::string method;
    in >> method;
    constexpr std::pair<char const*, TaskClaimRpc> methods[] = {{"ClaimTask", TaskClaimRpc::Claim},
                                                                {"ExtendTaskClaim", TaskClaimRpc::Extend},
                                                                {"FinishTaskClaim", TaskClaimRpc::Finish},
                                                                {"ReleaseTaskClaim", TaskClaimRpc::Release},
                                                                {"TakeOverTaskClaim", TaskClaimRpc::TakeOver},
                                                                {"ListTaskClaims", TaskClaimRpc::List}};
    for(auto const& [name, rpcId]: methods)
    {
        if(method != name)
            continue;
        auto& rpc = state.taskClaim(rpcId);
        if(command == "task_claim_request")
        {
            static constexpr char hex[] = "0123456789abcdef";
            for(unsigned char byte: rpc.lastRequest()) std::cout << hex[byte >> 4] << hex[byte & 15];
            std::cout << std::endl;
            return;
        }
        if(command == "task_claim_calls")
        {
            std::cout << rpc.calls.load() << std::endl;
            return;
        }
        if(command == "task_claim_delay")
        {
            unsigned ms;
            if(!(in >> ms))
                break;
            rpc.delayMs = ms;
            std::cout << "OK" << std::endl;
            return;
        }
        std::string encoded;
        if(!(in >> encoded))
            break;
        if(encoded == "-")
            encoded.clear();
        if(encoded.size() % 2 != 0 || encoded.size() > 2 * 8192)
            break;
        std::string decoded;
        decoded.reserve(encoded.size() / 2);
        for(std::size_t offset = 0; offset < encoded.size(); offset += 2)
        {
            unsigned byte;
            auto const end = encoded.data() + offset + 2;
            auto const parsed = std::from_chars(end - 2, end, byte, 16);
            if(parsed.ec != std::errc{} || parsed.ptr != end)
                break;
            decoded.push_back(static_cast<char>(byte));
        }
        if(decoded.size() * 2 != encoded.size())
            break;
        rpc.replyOverride.store(decoded);
        std::cout << "OK" << std::endl;
        return;
    }
    std::cout << "ERR" << std::endl;
}
} // namespace

int main(int argc, char** argv)
{
    std::string protocol = argc > 1 ? argv[1] : "ofi+tcp";
    chronolog::test::NativePeer peer(protocol, true);
    peer.state().keeperCount = 1;
    std::cout << "READY " << peer.portal.PORT << " " << peer.portal.PROVIDER_ID << std::endl;

    std::string line;
    while(std::getline(std::cin, line))
    {
        std::istringstream in(line);
        std::string cmd;
        if(!(in >> cmd))
            continue;
        if(cmd == "record_status")
        {
            int status = 0;
            if(!(in >> status))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().recordStatus = status;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "durable_status")
        {
            int status = 0;
            if(!(in >> status))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().durableStatus = status;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "durable_drop")
        {
            unsigned drops = 0;
            if(!(in >> drops))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().durableDropReplies = drops;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "counts")
        {
            std::cout << "COUNTS " << peer.state().records.load() << " " << peer.state().durableCalls.load() << " "
                      << peer.state().eventCount.load() << std::endl;
        }
        else if(cmd == "event")
        {
            unsigned index = 0;
            if(in >> index && index < peer.state().eventCount.load() && index < 16)
            {
                auto const& ev = peer.state().events[index];
                std::cout << "EVENT " << ev.time << " " << ev.clientId << " " << ev.eventIndex << " " << int(ev.durable)
                          << std::endl;
            }
            else
            {
                std::cout << "ERR" << std::endl;
            }
        }
        else if(cmd == "playback_saved")
        {
            int enabled = 0;
            if(!(in >> enabled))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().playbackSaved = enabled != 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_enabled")
        {
            int enabled = 0;
            if(!(in >> enabled))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().replayEnabled = enabled != 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_complete")
        {
            int complete = 0;
            if(!(in >> complete))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().replayComplete = complete != 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_complete_through")
        {
            unsigned long long through = 0;
            if(!(in >> through))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().replayCompleteThrough = through;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_events")
        {
            unsigned count = 0;
            if(!(in >> count))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().replayEventCount = count;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "capture_predicates")
        {
            peer.state().captureReadPredicates = true;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_links")
        {
            unsigned enabled = 0;
            if(!(in >> enabled) || enabled > 1)
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            using namespace chronolog;
            auto store = [&](unsigned index, std::vector<EventLink> links)
            {
                EventFields fields;
                fields.links = std::move(links);
                auto const encoded = encodeEventFields(fields);
                auto& slot = peer.state().replayFields[index];
                std::memcpy(slot.bytes, encoded.data(), encoded.size());
                slot.size = encoded.size();
            };
            EventId const first{"chron", "old", 10, 3, 1}, second{"other", "old", 20, 4, 2};
            if(enabled)
            {
                store(0, {{"replaces", second}, {"references", first}, {"replaces", first}});
                store(1, {{"replaces", first}});
            }
            else
            {
                store(0, {});
                store(1, {});
            }
            peer.state().replayEventCount = enabled ? 2 : 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "replay_predicate" || cmd == "tail_predicate")
        {
            auto const& state = peer.state();
            bool const replay = cmd == "replay_predicate";
            auto const bytes = (replay ? state.replayPredicate : state.tailPredicate).snapshot();
            std::cout << (replay ? state.replayCalls.load() : state.tailCalls.load()) << " ";
            if(bytes.empty())
                std::cout << "-";
            static constexpr char hex[] = "0123456789abcdef";
            for(unsigned char byte: bytes) std::cout << hex[byte >> 4] << hex[byte & 15];
            std::cout << std::endl;
        }
        else if(cmd == "holding_back_clear")
        {
            peer.state().replayHoldingBackCount = 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "holding_back")
        {
            unsigned reason = 0;
            if(!(in >> reason) || reason > 255)
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            std::string keeper;
            std::getline(in, keeper);
            auto const begin = keeper.find_first_not_of(" \t");
            if(begin == std::string::npos)
                keeper.clear();
            else
            {
                auto const end = keeper.find_last_not_of(" \t");
                keeper = keeper.substr(begin, end - begin + 1);
            }
            unsigned const count = peer.state().replayHoldingBackCount.load();
            if(count >= 8 || keeper.size() >= sizeof(peer.state().replayHoldingBack[0].keeper))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            auto& slot = peer.state().replayHoldingBack[count];
            std::memset(slot.keeper, 0, sizeof(slot.keeper));
            std::strncpy(slot.keeper, keeper.c_str(), sizeof(slot.keeper) - 1);
            slot.reason = static_cast<uint8_t>(reason);
            peer.state().replayHoldingBackCount = count + 1;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_events")
        {
            unsigned count = 0;
            if(!(in >> count))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailEventCount = count;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_status")
        {
            int status = 0;
            if(!(in >> status))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailStatus = status;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_frontier")
        {
            unsigned long long frontier = 0;
            if(!(in >> frontier))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailFrontier = frontier;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_next")
        {
            unsigned long long event_time = 0;
            unsigned has_id = 0;
            unsigned long long client_id = 0;
            unsigned index = 0;
            if(!(in >> event_time >> has_id >> client_id >> index) || has_id > 1)
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailNextTime = event_time;
            peer.state().tailNextHasId = has_id != 0;
            peer.state().tailNextClient = client_id;
            peer.state().tailNextIndex = index;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_delay_ms")
        {
            unsigned delay_ms = 0;
            if(!(in >> delay_ms))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailReplyDelayMs = delay_ms;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_empty_replies")
        {
            unsigned count = 0;
            unsigned long long next_time = 0;
            if(!(in >> count >> next_time))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().tailEmptyNextTime = next_time;
            peer.state().tailEmptyReplies = count;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "tail_query")
        {
            std::cout << "TAIL " << peer.state().tailCalls.load() << " " << peer.state().tailMaxEvents.load() << " "
                      << peer.state().tailAfterTime.load() << " " << (peer.state().tailAfterHasId.load() ? 1 : 0) << " "
                      << peer.state().tailAfterClient.load() << " " << peer.state().tailAfterIndex.load() << std::endl;
        }
        else if(cmd == "task_claim_request" || cmd == "task_claim_reply" || cmd == "task_claim_delay" ||
                cmd == "task_claim_calls")
        {
            taskClaimCommand(peer.state(), cmd, in);
        }
        else if(cmd == "gil_gate")
        {
            unsigned ticks = 0;
            unsigned timeout_ms = 0;
            if(!(in >> ticks >> timeout_ms))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().gilGateTicks = ticks;
            peer.state().gilGateTimeoutMs = timeout_ms;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "gil_beat")
        {
            peer.state().gilBeats.fetch_add(1, std::memory_order_acq_rel);
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "acquisitions")
        {
            std::cout << "ACQ " << peer.state().acquisitions.load() << " " << peer.state().existingAcquisitions.load()
                      << std::endl;
        }
        else if(cmd == "acquire_status")
        {
            int status = 0;
            if(!(in >> status))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            peer.state().acquireStatus = status;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "connect_delay_ms" || cmd == "disconnect_delay_ms")
        {
            // For how long delay_connect and delay_disconnect hold a call.
            unsigned ms = 0;
            if(!(in >> ms))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            (cmd == "connect_delay_ms" ? peer.state().connectDelayMs : peer.state().disconnectDelayMs) = ms;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "metadata_delay" || cmd == "delay_connect" || cmd == "delay_disconnect")
        {
            int enabled = 0;
            if(!(in >> enabled) || (enabled != 0 && enabled != 1))
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            if(cmd == "metadata_delay")
                peer.state().delay = enabled != 0;
            else if(cmd == "delay_connect")
                peer.state().delayConnect = enabled != 0;
            else
                peer.state().delayDisconnect = enabled != 0;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "record_delay_ms" || cmd == "sequence_delay_ms" || cmd == "durable_delay_ms")
        {
            int delay_ms = 0;
            if(!(in >> delay_ms) || delay_ms < 0)
            {
                std::cout << "ERR" << std::endl;
                continue;
            }
            if(cmd == "record_delay_ms")
                peer.state().recordDelayMs = delay_ms;
            else if(cmd == "durable_delay_ms")
                peer.state().durableDelayMs = delay_ms;
            else
                peer.state().sequenceDelayMs = delay_ms;
            std::cout << "OK" << std::endl;
        }
        else if(cmd == "quit")
        {
            std::cout << "BYE" << std::endl;
            break;
        }
        else
        {
            std::cout << "ERR" << std::endl;
        }
    }
    return 0;
}
