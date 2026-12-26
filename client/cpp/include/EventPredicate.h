#ifndef CHRONOLOG_EVENT_PREDICATE_H
#define CHRONOLOG_EVENT_PREDICATE_H

#include <algorithm>
#include <bitset>
#include <optional>

#include "EventFields.h"

namespace chronolog
{
struct EventPredicate
{
    struct Attribute
    {
        std::string key, value;

        template <typename A>
        void serialize(A& ar)
        {
            ar & key;
            ar & value;
        }
    };

    struct LinkTerm
    {
        std::string type;
        std::optional<EventId> target;

        template <typename A>
        void serialize(A& ar)
        {
            ar & type;
            uint8_t hasTarget = target ? 1 : 0;
            ar & hasTarget;
            if(hasTarget == 0)
            {
                if(target)
                {
                    target.reset();
                }
                return;
            }
            if(!target)
            {
                target.emplace();
            }
            ar & target->chronicle;
            ar & target->story;
            ar & target->time;
            ar & target->client_id;
            ar & target->index;
        }
    };

    static constexpr std::size_t kMaxValues = 256;
    static constexpr std::size_t kMaxConditionTextBytes = 65536;
    std::vector<std::string> kinds, actors;
    std::vector<Attribute> attributes;
    std::vector<LinkTerm> links;
    std::vector<EventSequence> event_ids;

    bool empty() const { return !hasFieldConditions() && event_ids.empty(); }

    int validate(std::string* why = nullptr) const
    {
        using namespace event_fields_detail;
        if(kinds.size() + actors.size() + attributes.size() + links.size() + event_ids.size() > kMaxValues)
        {
            return invalid(why, "predicate has more than 256 values");
        }
        // Refuse oversized predicates before walking any text for UTF-8 validation.
        std::size_t remaining = kMaxConditionTextBytes;
        auto countText = [&remaining](std::string const& text)
        {
            if(text.size() > remaining)
            {
                return false;
            }
            remaining -= text.size();
            return true;
        };
        for(auto const& [key, value]: attributes)
        {
            if(!countText(key) || !countText(value))
            {
                return invalid(why, "predicate attribute text, link types and link target names exceed 65536 bytes");
            }
        }
        for(auto const& [type, target]: links)
        {
            if(!countText(type) || (target && (!countText(target->chronicle) || !countText(target->story))))
            {
                return invalid(why, "predicate attribute text, link types and link target names exceed 65536 bytes");
            }
        }
        for(auto const& kind: kinds)
        {
            if(kind.empty() || kind.size() > kMaxKindBytes || hasReservedPrefix(kind) || !isUtf8(kind))
            {
                return invalid(why, "invalid predicate kind");
            }
        }
        for(auto const& actor: actors)
        {
            if(actor.empty() || actor.size() > kMaxActorBytes || !isUtf8(actor))
            {
                return invalid(why, "invalid predicate actor");
            }
        }
        for(auto const& [key, value]: attributes)
        {
            if(key.empty() || key.size() > kMaxKeyBytes || !isUtf8(key))
            {
                return invalid(why, "invalid predicate attribute key");
            }
            if(!isUtf8(value))
            {
                return invalid(why, "invalid predicate attribute value");
            }
        }
        for(auto const& [type, target]: links)
        {
            if((type.empty() && !target) || type.size() > kMaxLinkTypeBytes || hasReservedPrefix(type) || !isUtf8(type))
            {
                return invalid(why, "invalid predicate link type or missing target");
            }
            if(target && (target->chronicle.empty() || target->chronicle.size() > UINT16_MAX ||
                          !isUtf8(target->chronicle) || target->story.empty() || target->story.size() > UINT16_MAX ||
                          !isUtf8(target->story) || target->time == 0))
            {
                return invalid(why, "invalid predicate link target");
            }
        }
        for(auto const& id: event_ids)
        {
            if(std::get<0>(id) == 0)
            {
                return invalid(why, "predicate event id has zero time");
            }
        }
        return CL_SUCCESS;
    }

    // Validate the predicate once before scanning. Keepers and archive readers
    // check fields blocks before this call. The matcher checks bounds as it
    // reads and rejects structural errors it encounters. It can stop as soon
    // as it knows the result and does not recheck limits, key order or UTF-8.
    bool matches(EventSequence const& id, std::string_view fields_block) const
    {
        bool const needsFields = hasFieldConditions();
        if(needsFields && fields_block.empty())
        {
            return false;
        }
        if(!event_ids.empty() && std::find(event_ids.begin(), event_ids.end(), id) == event_ids.end())
        {
            return false;
        }
        if(!needsFields)
        {
            return true;
        }

        event_fields_detail::Reader reader(fields_block);
        uint8_t version = 0;
        std::string_view kind;
        if(!reader.readNumber(version) || version != event_fields_detail::kVersion || !reader.readText<uint8_t>(kind) ||
           !matchesText(kinds, kind))
        {
            return false;
        }
        if(actors.empty() && attributes.empty() && links.empty())
        {
            return true;
        }

        std::string_view actor;
        if(!reader.readText<uint16_t>(actor) || !matchesText(actors, actor))
        {
            return false;
        }
        if(attributes.empty() && links.empty())
        {
            return true;
        }
        return matchAttributes(reader) && (links.empty() || matchLinks(reader));
    }

    // The RPC translation unit supplies the archive's string, vector and tuple serializers.
    template <typename A>
    void serialize(A& ar)
    {
        ar & kinds;
        ar & actors;
        ar & attributes;
        ar & links;
        ar & event_ids;
    }

private:
    bool hasFieldConditions() const
    {
        return !kinds.empty() || !actors.empty() || !attributes.empty() || !links.empty();
    }

    static bool matchesText(std::vector<std::string> const& choices, std::string_view value)
    {
        return choices.empty() || (!value.empty() && std::find(choices.begin(), choices.end(), value) != choices.end());
    }

    bool matchAttributes(event_fields_detail::Reader& reader) const
    {
        uint16_t count = 0;
        if(!reader.readNumber(count))
        {
            return false;
        }

        // Terms may repeat a key. Count each term once, including when several
        // terms match the same stored attribute.
        std::bitset<kMaxValues> matched;
        std::size_t remaining = attributes.size();
        for(std::size_t i = 0; i < count; ++i)
        {
            std::string_view key, value;
            if(!reader.readText<uint16_t>(key) || !reader.readText<uint32_t>(value))
            {
                return false;
            }

            if(remaining != 0)
            {
                for(std::size_t term = 0; term < attributes.size(); ++term)
                {
                    auto const& attribute = attributes[term];
                    if(!matched[term] && attribute.key == key)
                    {
                        // Keys are unique in a checked block.
                        if(attribute.value != value)
                        {
                            return false;
                        }
                        matched.set(term);
                        --remaining;
                    }
                }
            }
            if(remaining == 0 && links.empty())
            {
                return true;
            }
        }
        return remaining == 0;
    }

    bool matchLinks(event_fields_detail::Reader& reader) const
    {
        uint8_t count = 0;
        if(!reader.readNumber(count))
        {
            return false;
        }

        std::bitset<kMaxValues> matched;
        std::size_t remaining = links.size();
        for(std::size_t i = 0; i < count; ++i)
        {
            std::string_view type, chronicle, story;
            uint64_t time = 0;
            ClientId client = 0;
            uint32_t index = 0;
            if(!reader.readText<uint8_t>(type) || !reader.readText<uint16_t>(chronicle) ||
               !reader.readText<uint16_t>(story) || !reader.readNumber(time) || !reader.readNumber(client) ||
               !reader.readNumber(index))
            {
                return false;
            }

            for(std::size_t term = 0; term < links.size(); ++term)
            {
                auto const& [wantedType, target] = links[term];
                if(!matched[term] && (wantedType.empty() || wantedType == type) &&
                   (!target || (target->chronicle == chronicle && target->story == story && target->time == time &&
                                target->client_id == client && target->index == index)))
                {
                    matched.set(term);
                    --remaining;
                }
            }
            if(remaining == 0)
            {
                return true;
            }
        }
        return false;
    }
};
} // namespace chronolog

#endif // CHRONOLOG_EVENT_PREDICATE_H
