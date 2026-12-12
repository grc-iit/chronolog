// The player keeps every keeper it was given for a story. A later roster
// adds keepers and never drops one, so a replay still fetches from a keeper
// that a newer roster left out.

#include <gtest/gtest.h>

#include <cstdint>
#include <thread>
#include <vector>

#include <thallium.hpp>

#include <chrono_monitor.h>
#include <PlayerDataStore.h>

namespace chl = chronolog;

namespace
{
constexpr chl::StoryId kStory = 11;
constexpr chl::StoryId kOtherStory = 12;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "player_story_keepers_test_logger");
        done = true;
    }
}

chl::ServiceId keeper(uint16_t provider)
{
    return chl::ServiceId("ofi+tcp", "127.0.0.1", static_cast<uint16_t>(40000 + provider), provider);
}

// operator== for ServiceId is declared in the global namespace, so templates
// in gtest and the standard library do not find it. This checks the same
// four fields that operator compares: protocol, address, port, provider id.
bool sameKeeper(chl::ServiceId const& left, chl::ServiceId const& right)
{
    return left.getProtocol() == right.getProtocol() && left.getIPaddr() == right.getIPaddr() &&
           left.getPort() == right.getPort() && left.getProviderId() == right.getProviderId();
}

bool sameRoster(std::vector<chl::ServiceId> const& left, std::vector<chl::ServiceId> const& right)
{
    if(left.size() != right.size())
    {
        return false;
    }
    for(std::size_t index = 0; index < left.size(); ++index)
    {
        if(!sameKeeper(left[index], right[index]))
        {
            return false;
        }
    }
    return true;
}

int countOf(std::vector<chl::ServiceId> const& roster, chl::ServiceId const& id)
{
    int count = 0;
    for(auto const& stored: roster)
    {
        if(sameKeeper(stored, id))
        {
            ++count;
        }
    }
    return count;
}
} // namespace

// A second roster that adds one keeper and omits one already stored yields
// the union, in the order each keeper first appeared.
TEST(PlayerStoryKeepers, SecondRosterUnionsInFirstAppearanceOrder)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue ingestion_queue;
    chl::PlayerDataStore data_store(ingestion_queue);

    auto const first = keeper(1);
    auto const second = keeper(2);
    auto const added = keeper(3);
    data_store.setStoryKeepers(kStory, {first, second});
    data_store.setStoryKeepers(kStory, {second, added});

    auto roster = data_store.getStoryRoster(kStory).keepers;
    ASSERT_EQ(roster.size(), 3u);
    EXPECT_TRUE(sameKeeper(roster[0], first));
    EXPECT_TRUE(sameKeeper(roster[1], second));
    EXPECT_TRUE(sameKeeper(roster[2], added));
}

TEST(PlayerStoryKeepers, RepeatingARosterChangesNothing)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue ingestion_queue;
    chl::PlayerDataStore data_store(ingestion_queue);

    std::vector<chl::ServiceId> roster{keeper(1), keeper(2), keeper(3)};
    data_store.setStoryKeepers(kStory, roster);
    auto stored = data_store.getStoryRoster(kStory).keepers;
    data_store.setStoryKeepers(kStory, roster);

    EXPECT_TRUE(sameRoster(data_store.getStoryRoster(kStory).keepers, stored));
}

// Overlapping rosters applied together keep every keeper once.
TEST(PlayerStoryKeepers, ConcurrentOverlappingRostersLoseNoKeeper)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue ingestion_queue;
    chl::PlayerDataStore data_store(ingestion_queue);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 4;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for(int thread_index = 0; thread_index < kThreads; ++thread_index)
    {
        threads.emplace_back(
                [&data_store, thread_index]()
                {
                    std::vector<chl::ServiceId> roster;
                    roster.push_back(keeper(1));
                    for(int offset = 0; offset < kPerThread; ++offset)
                    {
                        roster.push_back(keeper(static_cast<uint16_t>(10 + thread_index * kPerThread + offset)));
                    }
                    for(int repeat = 0; repeat < 20; ++repeat) { data_store.setStoryKeepers(kStory, roster); }
                });
    }
    for(auto& thread: threads) { thread.join(); }

    auto roster = data_store.getStoryRoster(kStory).keepers;
    std::vector<chl::ServiceId> expected;
    expected.push_back(keeper(1));
    for(int index = 0; index < kThreads * kPerThread; ++index)
    {
        expected.push_back(keeper(static_cast<uint16_t>(10 + index)));
    }
    ASSERT_EQ(roster.size(), expected.size());
    for(auto const& id: expected) { EXPECT_EQ(countOf(roster, id), 1); }
}

TEST(PlayerStoryKeepers, AnotherStoryRosterIsUnaffected)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue ingestion_queue;
    chl::PlayerDataStore data_store(ingestion_queue);

    data_store.setStoryKeepers(kOtherStory, {keeper(7), keeper(8)});
    auto other = data_store.getStoryRoster(kOtherStory).keepers;

    data_store.setStoryKeepers(kStory, {keeper(1), keeper(2)});
    data_store.setStoryKeepers(kStory, {keeper(2), keeper(3)});

    EXPECT_TRUE(sameRoster(data_store.getStoryRoster(kOtherStory).keepers, other));
}

TEST(PlayerStoryKeepers, RecreatedStoryDropsOldKeepersAndRejectsDelayedStart)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue queue;
    chl::PlayerDataStore store(queue);
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(1)}, {"catalog", 7, 1}));
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(2)}, {"catalog", 8, 1}));
    EXPECT_FALSE(store.setStoryKeepers(kStory, {keeper(1)}, {"catalog", 7, 1}));
    EXPECT_TRUE(sameRoster(store.getStoryRoster(kStory).keepers, {keeper(2)}));
}

TEST(PlayerStoryKeepers, ReplacedCatalogCanReuseStoryNumberAndItsPredecessorCannotReturn)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue queue;
    chl::PlayerDataStore store(queue);
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(1)}, {"old", 7, 2}));
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(2)}, {"new", 1, 1}));
    EXPECT_FALSE(store.setStoryKeepers(kStory, {keeper(1)}, {"old", 7, 2}));
    EXPECT_TRUE(sameRoster(store.getStoryRoster(kStory).keepers, {keeper(2)}));
}

TEST(PlayerStoryKeepers, DelayedStartsAddKeepersWithoutReplacingLatestFetchOrder)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkIngestionQueue queue;
    chl::PlayerDataStore store(queue);
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(1), keeper(2)}, {"catalog", 7, 1}, 5));
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(2), keeper(3)}, {"catalog", 7, 2}, 2));
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(1), keeper(4)}, {"catalog", 7, 1}, 6));
    ASSERT_TRUE(store.setStoryKeepers(kStory, {keeper(5)}, {"catalog", 7, 2}, 1));
    auto roster = store.getStoryRoster(kStory);
    EXPECT_TRUE(sameRoster(roster.keepers, {keeper(1), keeper(2), keeper(3), keeper(4), keeper(5)}));
    EXPECT_EQ(roster.fetchOrder, (std::vector<size_t>{1, 2, 0, 3, 4}));
}
