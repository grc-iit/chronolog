// Shared address, receiver and log helpers for the player query unit tests.

#ifndef CHRONOLOG_PLAYBACK_QUERY_TEST_SUPPORT_H
#define CHRONOLOG_PLAYBACK_QUERY_TEST_SUPPORT_H

#include <atomic>
#include <cstdint>
#include <string>

#include <thallium.hpp>

#include <ServiceId.h>

namespace chronolog::test
{

inline std::size_t countOccurrences(std::string const& text, std::string const& needle)
{
    std::size_t count = 0;
    for(auto pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) ++count;
    return count;
}

inline ServiceId loopbackServiceOf(thallium::engine& engine, std::string const& protocol, uint16_t providerId)
{
    std::string const self = engine.self();
    auto const port = static_cast<uint16_t>(std::stoul(self.substr(self.rfind(':') + 1)));
    return ServiceId(protocol, "127.0.0.1", port, providerId);
}

// Answers receive_query_response with 0, as ClientQueryService does when the
// session does not match or the pull fails. answers counts those replies.
class ZeroByteQueryReceiver: public thallium::provider<ZeroByteQueryReceiver>
{
public:
    ZeroByteQueryReceiver(thallium::engine& engine, uint16_t providerId)
        : thallium::provider<ZeroByteQueryReceiver>(engine, providerId)
    {
        define("receive_query_response", &ZeroByteQueryReceiver::receive);
    }

    void receive(thallium::request const& request, thallium::bulk&)
    {
        answers.fetch_add(1, std::memory_order_relaxed);
        request.respond(uint64_t{0});
    }

    std::atomic<int> answers{0};
};

} // namespace chronolog::test

#endif
