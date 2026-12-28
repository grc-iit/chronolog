#include "ClientNativePeer.h"
#include <chronolog_client.h>
#include <EventPredicate.h>
#include <cereal/types/string.hpp>
#include <cereal/types/tuple.hpp>
#include <cereal/types/vector.hpp>
#include <private/RpcBulkSerialization.h>
#include <gtest/gtest.h>

using namespace chronolog;

namespace
{
class FindLinks: public ::testing::Test
{
protected:
    test::NativePeer peer{"ofi+tcp", true};
    Client client{peer.portal, ClientQueryServiceConf{"ofi+tcp", "127.0.0.1", 0, 75}};
    EventId const first{"chron", "old", 10, 3, 1};
    EventId const second{"other", "old", 20, 4, 2};

    void setLinks(unsigned index, std::vector<EventLink> links)
    {
        EventFields fields;
        fields.links = std::move(links);
        auto const block = encodeEventFields(fields);
        auto& stored = peer.state().replayFields[index];
        ASSERT_FALSE(block.empty());
        ASSERT_LE(block.size(), sizeof(stored.bytes));
        std::memcpy(stored.bytes, block.data(), block.size());
        stored.size = block.size();
    }
};

TEST_F(FindLinks, SendsOneTermAndReportsLinksInEventAndLinkOrderWithReplayCoverage)
{
    auto& state = peer.state();
    state.keeperCount = 1;
    state.replayEnabled = true;
    state.captureReadPredicates = true;
    ASSERT_EQ(client.Connect(), CL_SUCCESS);
    ASSERT_EQ(client.AcquireStory("chron", "a").first, CL_SUCCESS);

    EventId const other{"chron", "old", 10, 3, 2};
    setLinks(0, {{"replaces", second}, {"references", first}, {"replaces", first}, {"replaces", other}});
    setLinks(1, {{"replaces", first}});
    state.replayEventCount = 2;
    state.replayComplete = false;
    state.replayCompleteThrough = 175;
    std::strcpy(state.replayHoldingBack[0].keeper, "keeper");
    state.replayHoldingBack[0].reason = static_cast<uint8_t>(HoldingBackReason::CLAIM);
    state.replayHoldingBackCount = 1;

    std::vector<FoundLink> found{{{}, "stale", {}}};
    ReplayInfo info;
    ASSERT_EQ(client.FindLinksTo("chron", "a", {first, second}, "replaces", 100, 200, found, info),
              CL_ERR_PARTIAL_RESULT);
    EventPredicate expected;
    expected.links.push_back({"replaces", std::nullopt});
    EXPECT_EQ(state.replayPredicate.snapshot(), rpc::serializeBulk(expected));
    EXPECT_EQ(state.replayCalls.load(), 1u);
    EXPECT_EQ(info.status, CL_ERR_PARTIAL_RESULT);
    EXPECT_EQ(info.complete_through, 175u);
    ASSERT_EQ(info.holding_back.size(), 1u);
    EXPECT_EQ(info.holding_back[0].keeper, "keeper");
    EXPECT_EQ(info.holding_back[0].reason, HoldingBackReason::CLAIM);

    EventId const source0{"chron", "a", 150, 1, 0};
    EventId const source1{"chron", "a", 151, 1, 1};
    ASSERT_EQ(found.size(), 3u);
    EXPECT_EQ(found[0].source, source0);
    EXPECT_EQ(found[0].target, second);
    EXPECT_EQ(found[1].source, source0);
    EXPECT_EQ(found[1].target, first);
    EXPECT_EQ(found[2].source, source1);
    EXPECT_EQ(found[2].target, first);
    for(auto const& link: found) EXPECT_EQ(link.type, "replaces");

    ASSERT_EQ(client.FindLinksTo("chron", "a", {first, second, first}, "replaces", 100, 200, found, info),
              CL_ERR_PARTIAL_RESULT);
    ASSERT_EQ(found.size(), 3u);
    EXPECT_EQ(found[0].target, second);
    EXPECT_EQ(found[1].target, first);
    EXPECT_EQ(found[2].source, source1);

    state.replayComplete = true;
    ASSERT_EQ(client.FindLinksTo("chron", "a", {second, second}, "replaces", 100, 200, found, info), CL_SUCCESS);
    expected.links[0].target = second;
    EXPECT_EQ(state.replayPredicate.snapshot(), rpc::serializeBulk(expected));
    EXPECT_EQ(state.replayCalls.load(), 3u);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_EQ(info.complete_through, 175u);
    ASSERT_EQ(found.size(), 1u);
    EXPECT_EQ(found[0].source, source0);
    EXPECT_EQ(found[0].target, second);
    EXPECT_EQ(client.Disconnect(), CL_SUCCESS);
}

TEST_F(FindLinks, ReusesNamesAndTargetsFromTheLastResult)
{
    std::string const chronicle = "chronicle-longer-than-fifteen";
    std::string const story = "source-story-longer-than-fifteen";
    std::string const type = "replaces-an-older-record";
    EventId const sameStory{chronicle, story, 150, 1, 0};
    EventId const otherStory{chronicle, "other-story-longer-than-fifteen", 20, 4, 2};
    auto& state = peer.state();
    state.keeperCount = 1;
    state.replayEnabled = true;
    state.replayEventCount = 1;
    ASSERT_EQ(client.Connect(), CL_SUCCESS);
    ASSERT_EQ(client.AcquireStory(chronicle, story).first, CL_SUCCESS);

    setLinks(0, {{type, otherStory}});
    std::vector<FoundLink> found;
    ReplayInfo info;
    ASSERT_EQ(client.FindLinksTo(chronicle, story, {otherStory}, type, 100, 200, found, info), CL_SUCCESS);
    ASSERT_EQ(found.size(), 1u);

    setLinks(0, {{type, sameStory}, {type, otherStory}});
    ASSERT_EQ(client.FindLinksTo(found[0].source.chronicle,
                                 found[0].source.story,
                                 {found[0].source, found[0].target},
                                 found[0].type,
                                 100,
                                 200,
                                 found,
                                 info),
              CL_SUCCESS);
    ASSERT_EQ(found.size(), 2u);
    EXPECT_EQ(found[0].source, sameStory);
    EXPECT_EQ(found[0].target, sameStory);
    EXPECT_EQ(found[1].source, sameStory);
    EXPECT_EQ(found[1].target, otherStory);
    EXPECT_EQ(found[0].type, type);
    EXPECT_EQ(found[1].type, type);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_EQ(state.replayCalls.load(), 2u);
    EXPECT_EQ(client.Disconnect(), CL_SUCCESS);
}

TEST_F(FindLinks, ReusesNameFromReplayInfo)
{
    std::string const chronicle = "chronicle-longer-than-fifteen";
    auto& state = peer.state();
    state.keeperCount = 1;
    state.replayEnabled = true;
    state.replayEventCount = 1;
    ASSERT_EQ(client.Connect(), CL_SUCCESS);
    ASSERT_EQ(client.AcquireStory(chronicle, "a").first, CL_SUCCESS);
    setLinks(0, {{"replaces", first}});

    std::vector<FoundLink> found;
    ReplayInfo info{CL_ERR_PARTIAL_RESULT, 100, {{chronicle, HoldingBackReason::CLAIM}}};
    ASSERT_EQ(client.FindLinksTo(info.holding_back[0].keeper, "a", {first}, "replaces", 100, 200, found, info),
              CL_SUCCESS);
    ASSERT_EQ(found.size(), 1u);
    EXPECT_EQ(found[0].source.chronicle, chronicle);
    EXPECT_EQ(found[0].target, first);
    EXPECT_EQ(info.status, CL_SUCCESS);
    EXPECT_TRUE(info.holding_back.empty());
    EXPECT_EQ(client.Disconnect(), CL_SUCCESS);
}

TEST_F(FindLinks, InvalidOrEmptyInputReturnsWithNoRequest)
{
    auto check = [&](std::vector<EventId> const& targets, std::string const& type, int status)
    {
        std::vector<FoundLink> found{{{}, "stale", {}}};
        ReplayInfo info{CL_ERR_UNKNOWN, 999, {{"stale keeper", HoldingBackReason::CLAIM}}};
        EXPECT_EQ(client.FindLinksTo("chron", "a", targets, type, 100, 200, found, info), status);
        EXPECT_TRUE(found.empty());
        EXPECT_EQ(info.status, status);
        EXPECT_EQ(info.complete_through, 0u);
        EXPECT_TRUE(info.holding_back.empty());
    };

    check({}, "", CL_ERR_INVALID_ARG);
    check({}, "chronolog.reserved", CL_ERR_INVALID_ARG);
    check({}, std::string(65, 'a'), CL_ERR_INVALID_ARG);
    check({}, "\xff", CL_ERR_INVALID_ARG);
    check({first, EventId{"chron", "", 20, 4, 2}}, "replaces", CL_ERR_INVALID_ARG);
    check({EventId{"chron", "old", 0, 4, 2}}, "replaces", CL_ERR_INVALID_ARG);
    check({EventId{"\xff", "old", 20, 4, 2}}, "replaces", CL_ERR_INVALID_ARG);
    check({EventId{std::string(65535, 'a'), "old", 20, 4, 2}}, "replaces", CL_ERR_INVALID_ARG);
    check({}, "replaces", CL_SUCCESS);
    EXPECT_EQ(peer.state().replayCalls.load(), 0u);
}
} // namespace
