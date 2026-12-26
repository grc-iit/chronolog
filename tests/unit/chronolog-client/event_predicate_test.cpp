#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <random>

#include <mercury.h>
#include <thallium/serialization/proc_input_archive.hpp>
#include <thallium/serialization/proc_output_archive.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/tuple.hpp>
#include <thallium/serialization/stl/vector.hpp>

#include "EventPredicate.h"

namespace
{
using chronolog::EventFields;
using chronolog::EventId;
using chronolog::EventPredicate;
using chronolog::EventSequence;

EventId const first{"chronicle", "story", 4, 0, UINT32_MAX};
EventId const second{"chronicle", "story", 5, 23, 0};

EventFields exampleFields()
{
    return {"failure", "worker", {{"app", "compute"}, {"fix", ""}}, {{"related", first}, {"replaces", second}}};
}

bool matchesDecoded(EventPredicate const& predicate, EventSequence const& id, EventFields const& fields)
{
    auto contains = [](auto const& alternatives, auto const& value)
    { return std::find(alternatives.begin(), alternatives.end(), value) != alternatives.end(); };

    if((!predicate.kinds.empty() && (fields.kind.empty() || !contains(predicate.kinds, fields.kind))) ||
       (!predicate.actors.empty() && (fields.actor.empty() || !contains(predicate.actors, fields.actor))) ||
       (!predicate.event_ids.empty() && !contains(predicate.event_ids, id)))
    {
        return false;
    }
    for(auto const& term: predicate.attributes)
    {
        auto attribute = fields.attributes.find(term.key);
        if(attribute == fields.attributes.end() || attribute->second != term.value)
        {
            return false;
        }
    }
    for(auto const& term: predicate.links)
    {
        if(std::none_of(fields.links.begin(),
                        fields.links.end(),
                        [&](auto const& link) {
                            return (term.type.empty() || term.type == link.type) &&
                                   (!term.target || *term.target == link.target);
                        }))
        {
            return false;
        }
    }
    return true;
}

TEST(EventPredicate, AllConditionsMustHold)
{
    auto const block = chronolog::encodeEventFields(exampleFields());
    EventSequence const id{10, 0, 0};
    EventPredicate predicate{{"info", "failure"},
                             {"worker"},
                             {{"app", "compute"}, {"fix", ""}},
                             {{"related", first}, {"replaces", second}},
                             {{9, 0, 0}, id}};
    ASSERT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    EXPECT_TRUE(predicate.matches(id, block));
    EXPECT_FALSE(predicate.matches({10, 1, 0}, block));
    EXPECT_FALSE(predicate.matches({10, 0, 1}, block));
    EXPECT_FALSE(predicate.matches({11, 0, 0}, block));

    auto fields = exampleFields();
    fields.kind = "info";
    EXPECT_TRUE(predicate.matches(id, chronolog::encodeEventFields(fields)));
    fields.kind = "debug";
    EXPECT_FALSE(predicate.matches(id, chronolog::encodeEventFields(fields)));
    fields = exampleFields();
    fields.actor = "Worker";
    EXPECT_FALSE(predicate.matches(id, chronolog::encodeEventFields(fields)));
    fields = exampleFields();
    fields.attributes["app"] = "Compute";
    EXPECT_FALSE(predicate.matches(id, chronolog::encodeEventFields(fields)));
    fields = exampleFields();
    fields.attributes.erase("fix");
    EXPECT_FALSE(predicate.matches(id, chronolog::encodeEventFields(fields)));
    fields = exampleFields();
    fields.links.pop_back();
    EXPECT_FALSE(predicate.matches(id, chronolog::encodeEventFields(fields)));
}

TEST(EventPredicate, LinkConditionsUseOneLinkPerTerm)
{
    auto const block = chronolog::encodeEventFields(exampleFields());
    EventPredicate predicate;
    predicate.links = {{"replaces", first}};
    EXPECT_FALSE(predicate.matches({}, block));
    predicate.links = {{"replaces", std::nullopt}, {"", first}};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    EXPECT_TRUE(predicate.matches({}, block));
    predicate.links = {{"replaces", second}, {"", second}};
    EXPECT_TRUE(predicate.matches({}, block));
    predicate.links = {{"missing", std::nullopt}};
    EXPECT_FALSE(predicate.matches({}, block));
    predicate.links = {{"", EventId{"chronicle", "other-story", 4, 0, UINT32_MAX}}};
    EXPECT_FALSE(predicate.matches({}, block));
}

TEST(EventPredicate, MissingFields)
{
    EventPredicate predicate;
    EventSequence const id{10, 0, 0};
    EXPECT_TRUE(predicate.empty());
    EXPECT_TRUE(predicate.matches(id, ""));
    predicate.event_ids = {id};
    EXPECT_FALSE(predicate.empty());
    EXPECT_TRUE(predicate.matches(id, ""));
    EXPECT_FALSE(predicate.matches({11, 0, 0}, ""));
    predicate.kinds = {"failure"};
    EXPECT_FALSE(predicate.matches(id, ""));
    predicate.kinds.clear();
    predicate.actors = {"worker"};
    EXPECT_FALSE(predicate.matches(id, ""));
    predicate.actors.clear();
    predicate.attributes = {{"fix", ""}};
    EXPECT_FALSE(predicate.matches(id, ""));
    predicate.attributes.clear();
    predicate.links = {{"related", std::nullopt}};
    EXPECT_FALSE(predicate.matches(id, ""));

    EventFields fields;
    fields.attributes["other"] = "";
    auto const block = chronolog::encodeEventFields(fields);
    EXPECT_FALSE(predicate.matches(id, block));
    predicate = {};
    predicate.kinds = {"failure"};
    EXPECT_FALSE(predicate.matches(id, block));
    predicate = {};
    predicate.actors = {"worker"};
    EXPECT_FALSE(predicate.matches(id, block));
}

TEST(EventPredicate, ValueLimitCountsAllTerms)
{
    EventPredicate predicate;
    predicate.kinds.assign(252, "failure");
    predicate.actors = {"worker"};
    predicate.attributes = {{"key", ""}};
    predicate.links = {{"related", std::nullopt}};
    predicate.event_ids = {{10, 0, 0}};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    predicate.attributes.push_back({"key", "another"});
    EXPECT_EQ(predicate.validate(), chronolog::CL_ERR_INVALID_ARG);
}

TEST(EventPredicate, AttributeTextByteLimit)
{
    EventPredicate predicate;
    predicate.attributes = {{"key", std::string(65533, 'v')}};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    predicate.attributes.front().value += 'v';
    EXPECT_EQ(predicate.validate(), chronolog::CL_ERR_INVALID_ARG);
}

TEST(EventPredicate, LinkTextByteLimit)
{
    EventPredicate predicate;
    predicate.links = {{"link", EventId{std::string(32766, 'c'), std::string(32766, 's'), 4, 0, 0}}};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    predicate.links.front().target->story += 's';
    EXPECT_EQ(predicate.validate(), chronolog::CL_ERR_INVALID_ARG);
}

TEST(EventPredicate, AttributeAndLinkTextShareByteLimit)
{
    EventPredicate predicate;
    predicate.attributes = {{"key", std::string(65518, 'v')}};
    predicate.links = {{"link", EventId{"chronicle", "st", 4, 0, 0}}};
    predicate.kinds = {"failure"};
    predicate.actors = {"worker"};
    predicate.event_ids = {{10, 0, 0}};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    predicate.links.front().target->story += 's';
    EXPECT_EQ(predicate.validate(), chronolog::CL_ERR_INVALID_ARG);

    predicate.kinds = {"\xff"};
    std::string why;
    EXPECT_EQ(predicate.validate(&why), chronolog::CL_ERR_INVALID_ARG);
    EXPECT_NE(why.find("65536"), std::string::npos) << why;
}

TEST(EventPredicate, RejectsInvalidTerms)
{
    auto expectInvalid = [](EventPredicate const& predicate, std::string_view field)
    {
        std::string why;
        EXPECT_EQ(predicate.validate(&why), chronolog::CL_ERR_INVALID_ARG);
        EXPECT_NE(why.find(field), std::string::npos) << why;
    };

    EventPredicate predicate;
    predicate.attributes = {{"", "value"}};
    expectInvalid(predicate, "attribute");
    predicate = {};
    predicate.links = {{"", std::nullopt}};
    expectInvalid(predicate, "link");
    predicate.links = {{"related", EventId{"", "story", 4, 0, 0}}};
    expectInvalid(predicate, "target");
    predicate.links = {{"related", EventId{"chronicle", "", 4, 0, 0}}};
    expectInvalid(predicate, "target");
    predicate.links = {{"related", EventId{"chronicle", "story", 0, 0, 0}}};
    expectInvalid(predicate, "target");
    predicate.links = {{"chronolog.reserved", first}};
    expectInvalid(predicate, "link");
    predicate = {};
    predicate.event_ids = {{0, 0, 0}};
    expectInvalid(predicate, "event");
    predicate = {};
    predicate.kinds = {"chronolog.reserved"};
    expectInvalid(predicate, "kind");
    predicate.kinds = {""};
    expectInvalid(predicate, "kind");
    predicate.kinds = {std::string(65, 'k')};
    expectInvalid(predicate, "kind");
    predicate = {};
    predicate.actors = {std::string(256, 'a')};
    EXPECT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
    predicate.actors = {std::string(257, 'a')};
    expectInvalid(predicate, "actor");
    predicate.actors = {"\xff"};
    expectInvalid(predicate, "actor");
    predicate = {};
    predicate.attributes = {{"key", "\xff"}};
    expectInvalid(predicate, "attribute");
}

TEST(EventPredicate, ValidatesTextFieldsAndBoundaries)
{
    struct InvalidCase
    {
        char const* name;
        EventPredicate predicate;
        char const* field;
    };
    std::vector<InvalidCase> const invalidCases{
            {"kind UTF-8", EventPredicate{{"\xff"}, {}, {}, {}, {}}, "kind"},
            {"kind length", EventPredicate{{std::string(65, 'k')}, {}, {}, {}, {}}, "kind"},
            {"empty actor", EventPredicate{{}, {""}, {}, {}, {}}, "actor"},
            {"actor UTF-8", EventPredicate{{}, {"\xff"}, {}, {}, {}}, "actor"},
            {"actor length", EventPredicate{{}, {std::string(257, 'a')}, {}, {}, {}}, "actor"},
            {"attribute key UTF-8", EventPredicate{{}, {}, {{"\xff", "value"}}, {}, {}}, "attribute"},
            {"attribute key length", EventPredicate{{}, {}, {{std::string(257, 'k'), "value"}}, {}, {}}, "attribute"},
            {"attribute value UTF-8", EventPredicate{{}, {}, {{"key", "\xff"}}, {}, {}}, "attribute"},
            {"attribute value length", EventPredicate{{}, {}, {{"key", std::string(65537, 'v')}}, {}, {}}, "attribute"},
            {"link type UTF-8", EventPredicate{{}, {}, {}, {{"\xff", std::nullopt}}, {}}, "link"},
            {"link type length", EventPredicate{{}, {}, {}, {{std::string(65, 'l'), std::nullopt}}, {}}, "link"},
            {"target chronicle UTF-8",
             EventPredicate{{}, {}, {}, {{"related", EventId{"\xff", "story", 4, 0, 0}}}, {}},
             "target"},
            {"target chronicle length",
             EventPredicate{{}, {}, {}, {{"related", EventId{std::string(65536, 'c'), "story", 4, 0, 0}}}, {}},
             "target"},
            {"target story UTF-8",
             EventPredicate{{}, {}, {}, {{"related", EventId{"chronicle", "\xff", 4, 0, 0}}}, {}},
             "target"},
            {"target story length",
             EventPredicate{{}, {}, {}, {{"related", EventId{"chronicle", std::string(65536, 's'), 4, 0, 0}}}, {}},
             "target"},
    };

    for(auto const& test: invalidCases)
    {
        SCOPED_TRACE(test.name);
        std::string why;
        EXPECT_EQ(test.predicate.validate(&why), chronolog::CL_ERR_INVALID_ARG);
        EXPECT_NE(why.find(test.field), std::string::npos) << why;
    }

    EventPredicate const largestAccepted{{std::string(64, 'k')},
                                         {},
                                         {{std::string(256, 'a'), std::string(65536 - 256, 'v')}},
                                         {},
                                         {}};
    EXPECT_EQ(largestAccepted.validate(), chronolog::CL_SUCCESS);
}

TEST(EventPredicate, ThalliumRoundTrip)
{
    EventPredicate const original{{"info", "failure"},
                                  {"worker"},
                                  {{"app", "compute"}, {"fix", ""}},
                                  {{"related", first}, {"replaces", std::nullopt}, {"", second}},
                                  {{10, 0, UINT32_MAX}, {11, 23, 0}}};
    EventPredicate decoded;
    std::array<char, 4096> bytes{};
    std::unique_ptr<hg_class_t, decltype(&HG_Finalize)> const hgClass(HG_Init("na+sm", HG_FALSE), HG_Finalize);
    ASSERT_NE(hgClass, nullptr);
    hg_proc_t proc = nullptr;
    ASSERT_EQ(hg_proc_create_set(hgClass.get(), bytes.data(), bytes.size(), HG_ENCODE, HG_NOHASH, &proc), HG_SUCCESS);
    std::unique_ptr<hg_proc, decltype(&hg_proc_free)> const owner(proc, hg_proc_free);
    std::tuple<> context;
    thallium::proc_output_archive<> output(proc, context);
    output(original);

    auto const used = hg_proc_get_size_used(proc);
    ASSERT_GT(used, 0u);
    ASSERT_EQ(hg_proc_reset(proc, bytes.data(), used, HG_DECODE), HG_SUCCESS);
    thallium::proc_input_archive<> input(proc, context);
    input(decoded);
    EXPECT_EQ(hg_proc_get_size_left(proc), 0u);

    EXPECT_EQ(decoded.kinds, original.kinds);
    EXPECT_EQ(decoded.actors, original.actors);
    EXPECT_EQ(decoded.event_ids, original.event_ids);
    ASSERT_EQ(decoded.attributes.size(), original.attributes.size());
    for(std::size_t i = 0; i < original.attributes.size(); ++i)
    {
        EXPECT_EQ(decoded.attributes[i].key, original.attributes[i].key);
        EXPECT_EQ(decoded.attributes[i].value, original.attributes[i].value);
    }
    ASSERT_EQ(decoded.links.size(), original.links.size());
    for(std::size_t i = 0; i < original.links.size(); ++i)
    {
        EXPECT_EQ(decoded.links[i].type, original.links[i].type);
        EXPECT_EQ(decoded.links[i].target, original.links[i].target);
    }
    EXPECT_EQ(decoded.validate(), chronolog::CL_SUCCESS);
    EXPECT_TRUE(decoded.matches(original.event_ids.front(), chronolog::encodeEventFields(exampleFields())));
}

TEST(EventPredicate, AgreesWithDecodedMatcher)
{
    std::mt19937 random(55403);
    auto text = [&]() { return std::to_string(random() % 4); };
    auto target = [&]() { return EventId{text(), text(), 1 + random() % 4, 0, 0}; };
    auto sequence = [&]() { return EventSequence{1 + random() % 4, random() % 2, random() % 2}; };
    auto count = [&]() { return random() % 3; };
    std::size_t matches = 0;
    std::size_t misses = 0;
    for(int i = 0; i < 20000; ++i)
    {
        SCOPED_TRACE(i);
        EventFields fields;
        if(count())
            fields.kind = text();
        if(count())
            fields.actor = text();
        for(auto n = count(); n; --n) fields.attributes[text()] = text();
        for(auto n = count(); n; --n) fields.links.push_back({text(), target()});

        auto const id = sequence();
        EventPredicate predicate;
        if(count())
            predicate.kinds = {text(), fields.kind.empty() ? text() : fields.kind};
        if(count())
            predicate.actors = {count() && !fields.actor.empty() ? fields.actor : text()};
        for(auto const& [key, value]: fields.attributes)
        {
            if(count())
                predicate.attributes.push_back({key, count() ? value : text()});
        }
        for(auto const& link: fields.links)
        {
            if(count())
                predicate.links.push_back({count() ? link.type : "", count() ? link.target : target()});
        }
        if(count())
            predicate.event_ids = {count() ? id : sequence()};
        ASSERT_EQ(predicate.validate(), chronolog::CL_SUCCESS);
        auto const block = chronolog::encodeEventFields(fields);
        EventFields decoded;
        ASSERT_EQ(chronolog::decodeEventFields(block, decoded), chronolog::CL_SUCCESS);
        bool const expected = matchesDecoded(predicate, id, decoded);
        EXPECT_EQ(predicate.matches(id, block), expected);
        matches += expected;
        misses += !expected;
    }
    EXPECT_GT(matches, 1000u);
    EXPECT_GT(misses, 1000u);
}

TEST(EventPredicate, TruncatedAndMutatedBlocks)
{
    auto const block = chronolog::encodeEventFields(exampleFields());
    EventPredicate const predicate{{"failure"},
                                   {"worker"},
                                   {{"app", "compute"}, {"fix", ""}},
                                   {{"related", first}, {"replaces", second}},
                                   {}};
    ASSERT_TRUE(predicate.matches({}, block));
    for(std::size_t size = 0; size < block.size(); ++size)
    {
        SCOPED_TRACE(size);
        auto prefix = std::make_unique<char[]>(size);
        std::memcpy(prefix.get(), block.data(), size);
        EXPECT_FALSE(predicate.matches({}, {prefix.get(), size}));
    }

    auto mutated = std::make_unique<char[]>(block.size());
    std::memcpy(mutated.get(), block.data(), block.size());
    for(std::size_t i = 0; i < block.size(); ++i)
    {
        for(unsigned byte = 0; byte < 256; ++byte)
        {
            if(static_cast<char>(byte) == block[i])
            {
                continue;
            }
            SCOPED_TRACE(i);
            SCOPED_TRACE(byte);
            mutated[i] = static_cast<char>(byte);
            std::string_view const bytes(mutated.get(), block.size());
            bool const matched = predicate.matches({}, bytes);
            EventFields decoded;
            if(chronolog::decodeEventFields(bytes, decoded) == chronolog::CL_SUCCESS)
            {
                EXPECT_EQ(matched, matchesDecoded(predicate, {}, decoded));
            }
        }
        mutated[i] = block[i];
    }
}

TEST(EventPredicate, RejectsUnsupportedVersions)
{
    auto block = chronolog::encodeEventFields(exampleFields());
    ASSERT_FALSE(block.empty());
    EventPredicate const predicate{{"failure"}, {}, {}, {}, {}};
    block[0] = 0;
    EXPECT_FALSE(predicate.matches({}, block));
    block[0] = 2;
    EXPECT_FALSE(predicate.matches({}, block));
}

TEST(EventPredicate, DISABLED_MeasureMatches)
{
    std::size_t constexpr count = 1000000;
    auto const block = chronolog::encodeEventFields(exampleFields());
    std::vector<std::string> const blocks(count, block);
    EventPredicate const predicate{{"failure"}, {"worker"}, {{"app", "compute"}}, {}, {}};

    auto const start = std::chrono::steady_clock::now();
    std::size_t matches = 0;
    for(auto const& fields: blocks) { matches += predicate.matches({}, fields); }
    auto const elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_EQ(matches, count);
    std::cout << std::chrono::duration<double, std::nano>(elapsed).count() / count << " ns/event\n";
}
} // namespace
