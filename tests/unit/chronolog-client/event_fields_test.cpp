#include <gtest/gtest.h>

#include <EventFields.h>

namespace
{
using namespace chronolog;

EventFields sample()
{
    return {"failure",
            "worker",
            {{"app", "solver"}, {"error", "oom"}},
            {{"replaces", {"runs", "first", 17, 42, UINT32_MAX}}, {"refers_to", {"runs", "second", 18, 0, 0}}}};
}

void expectRejected(EventFields const& fields, std::string_view field)
{
    std::string why;
    EXPECT_EQ(checkEventFields(fields, &why), CL_ERR_INVALID_ARG);
    EXPECT_NE(why.find(field), std::string::npos) << why;
}

void expectAccepted(EventFields const& fields)
{
    ASSERT_EQ(checkEventFields(fields), CL_SUCCESS);
    auto const block = encodeEventFields(fields);
    EXPECT_EQ(checkFieldsBlock(block), CL_SUCCESS);
    EventFields decoded;
    ASSERT_EQ(decodeEventFields(block, decoded), CL_SUCCESS);
    EXPECT_EQ(decoded, fields);
}

void expectBadBlock(std::string_view block)
{
    auto out = sample();
    EXPECT_EQ(decodeEventFields(block, out), CL_ERR_INVALID_ARG);
    EXPECT_EQ(out, sample());
    EXPECT_EQ(checkFieldsBlock(block), CL_ERR_INVALID_ARG);
}

TEST(EventFields, RoundTrip)
{
    expectAccepted(sample());

    EventId const target = sample().links.front().target;
    auto later = target;
    ++later.time;
    EXPECT_EQ(target, target);
    EXPECT_NE(target, later);
    EXPECT_LT(target, later);

    auto different = target;
    different.chronicle += "x";
    EXPECT_NE(target, different);
    EXPECT_LT(target, different);
    different = target;
    different.story += "x";
    EXPECT_NE(target, different);
    EXPECT_LT(target, different);
    different = target;
    different.client_id++;
    EXPECT_NE(target, different);
    EXPECT_LT(target, different);
    different = target;
    different.index--;
    EXPECT_NE(target, different);
    EXPECT_LT(different, target);

    EXPECT_EQ(sample().links.front(), sample().links.front());
    auto differentLink = sample().links.front();
    differentLink.type += "x";
    EXPECT_NE(sample().links.front(), differentLink);
    differentLink = sample().links.front();
    differentLink.target.index--;
    EXPECT_NE(sample().links.front(), differentLink);

    EXPECT_EQ(sample(), sample());
    auto differentFields = sample();
    differentFields.kind += "x";
    EXPECT_NE(sample(), differentFields);
    differentFields = sample();
    differentFields.actor += "x";
    EXPECT_NE(sample(), differentFields);
    differentFields = sample();
    differentFields.attributes["app"] += "x";
    EXPECT_NE(sample(), differentFields);
    differentFields = sample();
    differentFields.links.pop_back();
    EXPECT_NE(sample(), differentFields);
}

TEST(EventFields, EmptyFieldsGiveAnEmptyBlock)
{
    EXPECT_EQ(encodeEventFields({}), "");
    auto out = sample();
    EXPECT_EQ(decodeEventFields("", out), CL_SUCCESS);
    EXPECT_TRUE(out.empty());
    EXPECT_EQ(out, EventFields{});
}

TEST(EventFields, LayoutIsFixed)
{
    EventFields const fields{"k",
                             "a",
                             {{"b", "v"}, {"a", ""}},
                             {{"t", {"c", "s", 0x0807060504030201, 0x1817161514131211, 0x24232221}}}};
    char const bytes[] = "\x01" // Version
                         "\x01"
                         "k" // Kind
                         "\x01\x00"
                         "a"        // Actor
                         "\x02\x00" // Attribute count
                         "\x01\x00"
                         "a"
                         "\x00\x00\x00\x00" // First key and value
                         "\x01\x00"
                         "b"
                         "\x01\x00\x00\x00"
                         "v"
                         "\x01" // Link count
                         "\x01"
                         "t"
                         "\x01\x00"
                         "c"
                         "\x01\x00"
                         "s"
                         "\x01\x02\x03\x04\x05\x06\x07\x08"
                         "\x11\x12\x13\x14\x15\x16\x17\x18"
                         "\x21\x22\x23\x24";
    std::string_view const block{bytes, sizeof(bytes) - 1};
    EXPECT_EQ(encodeEventFields(fields), block);
    EventFields decoded;
    ASSERT_EQ(decodeEventFields(block, decoded), CL_SUCCESS);
    EXPECT_EQ(decoded, fields);
}

TEST(EventFields, Limits)
{
    EventFields fields;
    fields.kind.assign(64, 'k');
    expectAccepted(fields);
    fields.kind += 'k';
    expectRejected(fields, "kind");

    fields = {};
    fields.actor.assign(256, 'a');
    expectAccepted(fields);
    fields.actor += 'a';
    expectRejected(fields, "actor");

    fields = {};
    for(int i = 0; i < 64; ++i) fields.attributes.emplace(std::to_string(i), "v");
    expectAccepted(fields);
    fields.attributes.emplace("extra", "v");
    expectRejected(fields, "attributes");

    fields = {};
    fields.attributes.emplace(std::string(256, 'k'), "");
    expectAccepted(fields);
    fields.attributes.emplace(std::string(257, 'k'), "");
    expectRejected(fields, "key");

    fields = {};
    fields.links.assign(16, {"t", {"c", "s", 1, 0, 0}});
    expectAccepted(fields);
    fields.links.push_back(fields.links.front());
    expectRejected(fields, "links");

    fields = {};
    fields.links.push_back({std::string(64, 't'), {"c", "s", 1, 0, 0}});
    expectAccepted(fields);
    fields.links.front().type += 't';
    expectRejected(fields, "type");

    fields = {};
    // Seven fixed bytes, six length bytes, and the one-byte key.
    fields.attributes["k"].assign(65522, 'v');
    expectAccepted(fields);
    auto block = encodeEventFields(fields);
    EXPECT_EQ(block.size(), 65536u);
    block += 'v';
    expectBadBlock(block);
    fields.attributes["k"] += 'v';
    expectRejected(fields, "block");

    fields = {};
    fields.kind = "k";
    fields.actor = "a";
    fields.attributes["k"].assign(65492, 'v');
    fields.links.push_back({"t", {"c", "s", 1, 0, 0}});
    EXPECT_EQ(encodeEventFields(fields).size(), kMaxFieldsBlockBytes);
    expectAccepted(fields);
    fields.kind += 'k';
    expectRejected(fields, "block");
    fields.kind.pop_back();
    fields.actor += 'a';
    expectRejected(fields, "block");
    fields.actor.pop_back();
    fields.links.front().target.story += 's';
    expectRejected(fields, "block");
}

TEST(EventFields, Rules)
{
    auto fields = sample();
    fields.kind = "chronolog.x";
    expectRejected(fields, "kind");

    fields = sample();
    fields.kind = "chronolog";
    expectAccepted(fields);

    fields = sample();
    fields.attributes.emplace("", "");
    expectRejected(fields, "key");

    fields = sample();
    auto& link = fields.links.front();
    link.type = "chronolog.x";
    expectRejected(fields, "type");
    link.type.clear();
    expectRejected(fields, "type");
    link = sample().links.front();
    link.target.chronicle.clear();
    expectRejected(fields, "chronicle");
    link = sample().links.front();
    link.target.story.clear();
    expectRejected(fields, "story");
    link = sample().links.front();
    link.target.time = 0;
    expectRejected(fields, "time");

    for(std::string const invalid: {"\x80",
                                    "\xc0\x80",
                                    "\xe0\x9f\xbf",
                                    "\xed\xa0\x80",
                                    "\xf0\x8f\xbf\xbf",
                                    "\xf4\x90\x80\x80",
                                    "\xf5\x80\x80\x80",
                                    "\xe2\x82",
                                    "\xe2\x82"
                                    "A",
                                    "\xf0\x90"
                                    "A"
                                    "\x80",
                                    "\xf0\x90\x80"
                                    "A",
                                    "\xc1\x80",
                                    "\xc2"
                                    "x"})
    {
        fields = sample();
        fields.kind = invalid;
        expectRejected(fields, "kind");
        fields = sample();
        fields.actor = invalid;
        expectRejected(fields, "actor");
        fields = sample();
        fields.attributes.emplace(invalid, "");
        expectRejected(fields, "key");
        fields = sample();
        fields.attributes["a"] = invalid;
        expectRejected(fields, "value");
        fields = sample();
        fields.links.front().type = invalid;
        expectRejected(fields, "type");
        fields = sample();
        fields.links.front().target.chronicle = invalid;
        expectRejected(fields, "chronicle");
        fields = sample();
        fields.links.front().target.story = invalid;
        expectRejected(fields, "story");
    }

    fields = sample();
    fields.attributes["empty"] = "";
    fields.attributes["with NUL"] = std::string("x\0y", 3);
    fields.attributes["utf8"] = "\xc2\x80\xe0\xa0\x80\xed\x9f\xbf\xee\x80\x80\xf0\x90\x80\x80\xf4\x8f\xbf\xbf";
    expectAccepted(fields);
}

TEST(EventFields, DamagedBlocks)
{
    auto const block = encodeEventFields(sample());
    ASSERT_GT(block.size(), 1u);
    for(std::size_t length = 1; length < block.size(); ++length)
    {
        SCOPED_TRACE(length);
        expectBadBlock(std::string_view(block).substr(0, length));
    }
    // A zero-byte prefix represents an event without fields.
    EventFields out = sample();
    ASSERT_EQ(decodeEventFields(std::string_view(block).substr(0, 0), out), CL_SUCCESS);
    EXPECT_TRUE(out.empty());

    auto changed = block;
    for(std::size_t pos = 0; pos < block.size(); ++pos)
    {
        SCOPED_TRACE(pos);
        for(unsigned byte = 0; byte <= 255; ++byte)
        {
            if(byte == static_cast<unsigned char>(block[pos]))
                continue;
            changed[pos] = static_cast<char>(byte);
            out = sample();
            int const status = decodeEventFields(changed, out);
            if(status == CL_SUCCESS)
            {
                EXPECT_EQ(checkEventFields(out), CL_SUCCESS);
                EXPECT_EQ(encodeEventFields(out), changed);
            }
            else
            {
                EXPECT_EQ(status, CL_ERR_INVALID_ARG);
                EXPECT_EQ(out, sample());
            }
            EXPECT_EQ(checkFieldsBlock(changed), status);
        }
        changed[pos] = block[pos];
    }

    EventFields attributes;
    attributes.attributes = {{"a", ""}, {"b", ""}};
    changed = encodeEventFields(attributes);
    ASSERT_EQ(changed.size(), 21u);
    changed[8] = 'c';
    expectBadBlock(changed);
    changed[8] = 'b';
    expectBadBlock(changed);

    expectBadBlock(block + 'x');
    changed = block;
    changed[0] = 0;
    expectBadBlock(changed);
    changed[0] = 2;
    expectBadBlock(changed);
    expectBadBlock(std::string("\x01\x00\x00\x00\x00\x00\x00", 7));
}
} // namespace
