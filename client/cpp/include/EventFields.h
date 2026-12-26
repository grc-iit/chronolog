#ifndef CHRONOLOG_EVENT_FIELDS_H
#define CHRONOLOG_EVENT_FIELDS_H

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "chronolog_types.h"
#include "client_errcode.h"

namespace chronolog
{
struct EventId
{
    std::string chronicle, story;
    uint64_t time = 0;
    ClientId client_id = 0;
    uint32_t index = 0;

    bool operator==(EventId const& other) const { return members() == other.members(); }
    bool operator!=(EventId const& other) const { return !(*this == other); }
    bool operator<(EventId const& other) const { return members() < other.members(); }

private:
    std::tuple<std::string const&, std::string const&, uint64_t const&, ClientId const&, uint32_t const&>
    members() const
    {
        return std::tie(chronicle, story, time, client_id, index);
    }
};

struct EventLink
{
    std::string type;
    EventId target;

    bool operator==(EventLink const& other) const { return type == other.type && target == other.target; }
    bool operator!=(EventLink const& other) const { return !(*this == other); }
};

struct EventFields
{
    std::string kind, actor;
    std::map<std::string, std::string> attributes;
    std::vector<EventLink> links;

    bool empty() const { return kind.empty() && actor.empty() && attributes.empty() && links.empty(); }

    bool operator==(EventFields const& other) const
    {
        return kind == other.kind && actor == other.actor && attributes == other.attributes && links == other.links;
    }
    bool operator!=(EventFields const& other) const { return !(*this == other); }
};

constexpr std::size_t kMaxFieldsBlockBytes = 65536;

namespace event_fields_detail
{
constexpr uint8_t kVersion = 1;
constexpr std::size_t kMaxKindBytes = 64;
constexpr std::size_t kMaxActorBytes = 256;
constexpr std::size_t kMaxAttributes = 64;
constexpr std::size_t kMaxKeyBytes = 256;
constexpr std::size_t kMaxLinks = 16;
constexpr std::size_t kMaxLinkTypeBytes = 64;
constexpr std::string_view kReservedPrefix = "chronolog.";

inline int invalid(std::string* why, char const* message)
{
    if(why)
    {
        *why = message;
    }
    return CL_ERR_INVALID_ARG;
}

inline bool hasReservedPrefix(std::string_view text)
{
    return text.substr(0, kReservedPrefix.size()) == kReservedPrefix;
}

inline bool isUtf8(std::string_view text)
{
    while(!text.empty())
    {
        auto const lead = static_cast<unsigned char>(text.front());
        text.remove_prefix(1);
        if(lead < 0x80)
        {
            continue;
        }
        if(lead < 0xc2 || lead > 0xf4)
        {
            return false;
        }

        std::size_t continuations = 1;
        if(lead >= 0xf0)
        {
            continuations = 3;
        }
        else if(lead >= 0xe0)
        {
            continuations = 2;
        }
        if(text.size() < continuations)
        {
            return false;
        }

        // The first continuation rules out overlong forms, surrogates, and
        // code points above U+10FFFF.
        auto const first = static_cast<unsigned char>(text.front());
        if((lead == 0xe0 && first < 0xa0) || (lead == 0xed && first > 0x9f) || (lead == 0xf0 && first < 0x90) ||
           (lead == 0xf4 && first > 0x8f))
        {
            return false;
        }
        for(std::size_t i = 0; i < continuations; ++i)
        {
            if((static_cast<unsigned char>(text[i]) & 0xc0) != 0x80)
            {
                return false;
            }
        }
        text.remove_prefix(continuations);
    }
    return true;
}

inline int checkedSize(EventFields const& fields, std::size_t& size, std::string* why)
{
    size = 0;
    if(fields.empty())
    {
        return CL_SUCCESS;
    }

    if(fields.kind.size() > kMaxKindBytes || hasReservedPrefix(fields.kind) || !isUtf8(fields.kind))
    {
        return invalid(why, "invalid kind length, prefix, or UTF-8");
    }
    if(fields.actor.size() > kMaxActorBytes || !isUtf8(fields.actor))
    {
        return invalid(why, "invalid actor length or UTF-8");
    }
    if(fields.attributes.size() > kMaxAttributes)
    {
        return invalid(why, "too many attributes");
    }
    if(fields.links.size() > kMaxLinks)
    {
        return invalid(why, "too many links");
    }

    // Version, kind length, actor length, attribute count, and link count.
    size = 1 + 1 + 2 + 2 + 1 + fields.kind.size() + fields.actor.size();
    for(auto const& [key, value]: fields.attributes)
    {
        if(key.empty() || key.size() > kMaxKeyBytes || !isUtf8(key))
        {
            return invalid(why, "invalid attribute key length or UTF-8");
        }
        size += 2 + key.size() + 4;
        if(size > kMaxFieldsBlockBytes || value.size() > kMaxFieldsBlockBytes - size)
        {
            return invalid(why, "attribute value makes the fields block exceed 65536 bytes");
        }
        if(!isUtf8(value))
        {
            return invalid(why, "invalid attribute value UTF-8");
        }
        size += value.size();
    }
    for(auto const& [type, target]: fields.links)
    {
        if(type.empty() || type.size() > kMaxLinkTypeBytes || hasReservedPrefix(type) || !isUtf8(type))
        {
            return invalid(why, "invalid link type length, prefix, or UTF-8");
        }
        if(target.chronicle.empty() || target.chronicle.size() > UINT16_MAX)
        {
            return invalid(why, "invalid link target chronicle length");
        }
        if(target.story.empty() || target.story.size() > UINT16_MAX)
        {
            return invalid(why, "invalid link target story length");
        }
        if(target.time == 0)
        {
            return invalid(why, "link target time is zero");
        }

        size += 1 + type.size() + 2 + target.chronicle.size() + 2 + target.story.size() + 8 + 8 + 4;
        if(size > kMaxFieldsBlockBytes)
        {
            return invalid(why, "links make the fields block exceed 65536 bytes");
        }
        if(!isUtf8(target.chronicle))
        {
            return invalid(why, "invalid link target chronicle UTF-8");
        }
        if(!isUtf8(target.story))
        {
            return invalid(why, "invalid link target story UTF-8");
        }
    }
    return CL_SUCCESS;
}

inline void putNumber(std::string& block, uint64_t number, int bytes)
{
    for(int i = 0; i < bytes; ++i) { block.push_back(static_cast<char>((number >> (8 * i)) & 0xff)); }
}

inline void putText(std::string& block, std::string const& value, int lengthBytes)
{
    putNumber(block, value.size(), lengthBytes);
    block.append(value);
}

class Reader
{
public:
    explicit Reader(std::string_view block)
        : remaining(block)
    {}

    bool empty() const { return remaining.empty(); }

    template <typename T>
    bool readNumber(T& number)
    {
        if(remaining.size() < sizeof(T))
        {
            return false;
        }
        uint64_t value = 0;
        for(std::size_t i = 0; i < sizeof(T); ++i)
        {
            value |= static_cast<uint64_t>(static_cast<unsigned char>(remaining[i])) << (8 * i);
        }
        remaining.remove_prefix(sizeof(T));
        number = static_cast<T>(value);
        return true;
    }

    template <typename Length>
    bool readText(std::string& text)
    {
        Length length = 0;
        if(!readNumber(length) || length > remaining.size())
        {
            return false;
        }
        text.assign(remaining.data(), length);
        remaining.remove_prefix(length);
        return true;
    }

    template <typename Length>
    bool readText(std::string_view& text)
    {
        Length length = 0;
        if(!readNumber(length) || length > remaining.size())
        {
            return false;
        }
        text = remaining.substr(0, length);
        remaining.remove_prefix(length);
        return true;
    }

private:
    std::string_view remaining;
};

inline int decodeBlock(std::string_view block, EventFields& out, std::string* why)
{
    if(block.empty())
    {
        out = EventFields{};
        return CL_SUCCESS;
    }
    if(block.size() > kMaxFieldsBlockBytes)
    {
        return invalid(why, "fields block exceeds 65536 bytes");
    }

    Reader reader(block);
    uint8_t version = 0;
    if(!reader.readNumber(version) || version != kVersion)
    {
        return invalid(why, "invalid fields block version");
    }

    EventFields fields;
    if(!reader.readText<uint8_t>(fields.kind))
    {
        return invalid(why, "truncated kind");
    }
    if(!reader.readText<uint16_t>(fields.actor))
    {
        return invalid(why, "truncated actor");
    }

    uint16_t attributeCount = 0;
    if(!reader.readNumber(attributeCount) || attributeCount > kMaxAttributes)
    {
        return invalid(why, "invalid attributes count");
    }
    for(std::size_t i = 0; i < attributeCount; ++i)
    {
        std::string key, value;
        if(!reader.readText<uint16_t>(key))
        {
            return invalid(why, "truncated attribute key");
        }
        if(!fields.attributes.empty() && !(fields.attributes.rbegin()->first < key))
        {
            return invalid(why, "attribute keys must be unique and in order");
        }
        if(!reader.readText<uint32_t>(value))
        {
            return invalid(why, "truncated attribute value");
        }
        fields.attributes.emplace_hint(fields.attributes.end(), std::move(key), std::move(value));
    }

    uint8_t linkCount = 0;
    if(!reader.readNumber(linkCount) || linkCount > kMaxLinks)
    {
        return invalid(why, "invalid links count");
    }
    fields.links.reserve(linkCount);
    for(std::size_t i = 0; i < linkCount; ++i)
    {
        EventLink link;
        auto& target = link.target;
        if(!reader.readText<uint8_t>(link.type))
        {
            return invalid(why, "truncated link type");
        }
        if(!reader.readText<uint16_t>(target.chronicle))
        {
            return invalid(why, "truncated link target chronicle");
        }
        if(!reader.readText<uint16_t>(target.story))
        {
            return invalid(why, "truncated link target story");
        }
        if(!reader.readNumber(target.time) || !reader.readNumber(target.client_id) || !reader.readNumber(target.index))
        {
            return invalid(why, "truncated link target identity");
        }
        fields.links.push_back(std::move(link));
    }

    if(!reader.empty())
    {
        return invalid(why, "trailing bytes in fields block");
    }
    if(fields.empty())
    {
        return invalid(why, "empty fields must use a zero-byte block");
    }

    std::size_t size = 0;
    int const result = checkedSize(fields, size, why);
    if(result == CL_SUCCESS)
    {
        out = std::move(fields);
    }
    return result;
}
} // namespace event_fields_detail

inline int checkEventFields(EventFields const& fields, std::string* why = nullptr)
{
    std::size_t size = 0;
    return event_fields_detail::checkedSize(fields, size, why);
}

// Returns an empty string for empty or invalid fields. Call checkEventFields
// first to distinguish invalid fields and get the error reason.
inline std::string encodeEventFields(EventFields const& fields)
{
    using namespace event_fields_detail;
    std::size_t size = 0;
    if(checkedSize(fields, size, nullptr) != CL_SUCCESS || size == 0)
    {
        return {};
    }

    std::string block;
    block.reserve(size);
    putNumber(block, kVersion, 1);
    putText(block, fields.kind, 1);
    putText(block, fields.actor, 2);
    putNumber(block, fields.attributes.size(), 2);
    for(auto const& [key, value]: fields.attributes)
    {
        putText(block, key, 2);
        putText(block, value, 4);
    }

    putNumber(block, fields.links.size(), 1);
    for(auto const& [type, target]: fields.links)
    {
        putText(block, type, 1);
        putText(block, target.chronicle, 2);
        putText(block, target.story, 2);
        putNumber(block, target.time, 8);
        putNumber(block, target.client_id, 8);
        putNumber(block, target.index, 4);
    }
    return block;
}

// Writes out only when the block decodes successfully.
inline int decodeEventFields(std::string_view block, EventFields& out)
{
    return event_fields_detail::decodeBlock(block, out, nullptr);
}

inline int checkFieldsBlock(std::string_view block, std::string* why = nullptr)
{
    EventFields fields;
    return event_fields_detail::decodeBlock(block, fields, why);
}
} // namespace chronolog

#endif
