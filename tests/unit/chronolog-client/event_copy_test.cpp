#include <gtest/gtest.h>

#include <string>
#include <vector>

#include <ChronologEvent.h>
#include <EventFields.h>

namespace chl = chronolog;

namespace
{
const chl::EventFields kFields{"failure",
                               "worker",
                               {{"exit_code", "137"}},
                               {{"replaces", {"chron", "story", 9, 2, 3}}}};
const std::string kBlock = chl::encodeEventFields(kFields);
} // namespace

TEST(EventCopy, CopyConstructionPreservesFieldsBlock)
{
    const chl::Event event(10, 1, 0, "record", kBlock);
    chl::Event copy(event);
    EXPECT_EQ(copy.fields_block(), kBlock);
}

TEST(EventCopy, CopyAssignmentReplacesFieldsBlock)
{
    const chl::Event event(10, 1, 0, "record", kBlock);
    const chl::Event plain(11, 1, 1, "plain");
    chl::Event copy;
    copy = event;
    EXPECT_EQ(copy.fields_block(), kBlock);
    copy = plain;
    EXPECT_TRUE(copy.fields_block().empty());
}

TEST(EventCopy, VectorGrowthPreservesFieldsBlock)
{
    std::vector<chl::Event> events;
    events.emplace_back(10, 1, 0, "record", kBlock);
    events.reserve(events.capacity() + 1);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events.front().fields_block(), kBlock);
}

TEST(EventCopy, FieldsDecodesTheBlock)
{
    const chl::Event event(10, 1, 0, "record", kBlock);
    EXPECT_EQ(event.fields(), kFields);
}

TEST(EventCopy, EmptyAndDamagedBlocksGiveEmptyFields)
{
    EXPECT_TRUE(chl::Event(10, 1, 0, "plain").fields().empty());
    EXPECT_TRUE(chl::Event(10, 1, 0, "record", kBlock.substr(0, kBlock.size() - 1)).fields().empty());
}
