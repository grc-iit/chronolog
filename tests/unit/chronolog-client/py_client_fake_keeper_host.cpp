// Minimal stdin/stdout controller wrapping test::NativePeer so Python client
// unit tests can run py_chronolog_client against a real fake keeper without
// sharing C++ struct layouts across languages.
#include "ClientNativePeer.h"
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
