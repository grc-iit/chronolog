// Minimal stdin/stdout controller wrapping test::NativePeer so Python client
// unit tests can run py_chronolog_client against a real fake keeper without
// sharing C++ struct layouts across languages.
#include "ClientNativePeer.h"
#include <cstdint>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>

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
