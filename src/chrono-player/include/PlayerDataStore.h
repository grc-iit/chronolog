#ifndef PLAYER_DATA_STORE_H
#define PLAYER_DATA_STORE_H

#include <algorithm>
#include <numeric>
#include <string>
#include <cstdint>
#include <vector>
#include <list>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <mutex>
#include <thallium.hpp>
#include <LifecycleRecord.h>

#include <StoryChunkIngestionQueue.h>
#include <StoryPipeline.h>
#include <StoryIncarnation.h>
#include <ServiceId.h>


namespace chronolog
{


class PlayerDataStore
{

    enum DataStoreState
    {
        UNKNOWN = 0,
        RUNNING = 1,      //  active stories
        SHUTTING_DOWN = 2 // Shutting down services
    };


public:
    PlayerDataStore(StoryChunkIngestionQueue& ingestion_queue,
                    uint32_t max_chunk_size = 4096,
                    uint32_t story_chunk_duration_secs = 60,
                    uint32_t acceptance_window_secs = 300,
                    uint32_t inactive_pipeline_delay_secs = 300)
        : state(UNKNOWN)
        , theIngestionQueue(ingestion_queue)
        , story_chunk_size(max_chunk_size)
        , story_chunk_duration_secs(story_chunk_duration_secs)
        , acceptance_window_secs(acceptance_window_secs)
        , inactive_pipeline_delay_secs(inactive_pipeline_delay_secs)
    {}

    ~PlayerDataStore();
    std::size_t nativeHandleCount() const noexcept { return nativeHandles_.load(std::memory_order_acquire); }

    bool is_running() const { return (RUNNING == state); }

    bool is_shutting_down() const { return (SHUTTING_DOWN == state); }

    int startStoryRecording(ChronicleName const&, StoryName const&, StoryId const&, uint64_t start_time);

    int stopStoryRecording(StoryId const&);

    void collectIngestedEvents();

    void extractDecayedStoryChunks();

    void retireDecayedPipelines();

    void startDataCollection(int stream_count);

    void shutdownDataCollection();

    void dataCollectionTask();

    uint64_t get_active_window_boundary() const;

    int get_active_story_events(StoryId const& story_id,
                                uint64_t start_time,
                                uint64_t end_time,
                                std::vector<Event>& events);

    struct StoryKeeperRoster
    {
        uint64_t incarnation = 0;
        std::pair<uint64_t, uint64_t> latestStart; // visor run and recording generation
        std::vector<ServiceId> keepers;            // first appearance, used for holding_back
        std::vector<size_t> fetchOrder;            // indices of current keepers, then historical ones
    };

    // Add keepers to the story roster. A newer incarnation starts a new roster,
    // and a new catalog clears all rosters. An older incarnation or retired catalog
    // returns false. An empty list for the current incarnation leaves its keepers as they are.
    bool addStoryKeepers(StoryId story_id,
                         std::vector<ServiceId> const& current,
                         StoryIncarnation const& incarnation = {},
                         uint64_t generation = 0)
    {
        std::lock_guard<std::mutex> lock(storyKeeperMutex);
        if(incarnation.catalog != rosterCatalog)
        {
            if(retiredRosterCatalogs.count(incarnation.catalog))
                return false;
            auto replacement = incarnation.catalog;
            retiredRosterCatalogs.insert(rosterCatalog);
            rosterCatalog = std::move(replacement);
            storyKeepers.clear();
        }
        auto& stored = storyKeepers[story_id];
        if(incarnation.number < stored.incarnation)
            return false;

        // Build both vectors before publishing them as one roster.
        auto roster = incarnation.number == stored.incarnation ? stored : StoryKeeperRoster{};
        roster.incarnation = incarnation.number;
        for(auto const& keeper: current)
        {
            auto matches = [&](ServiceId const& entry) { return entry == keeper; };
            if(std::none_of(roster.keepers.begin(), roster.keepers.end(), matches))
            {
                roster.fetchOrder.push_back(roster.keepers.size());
                roster.keepers.push_back(keeper);
            }
        }
        // A delayed start can add a keeper that still holds events. Only the
        // latest recording can change which keepers get the first fetches.
        auto start = std::make_pair(incarnation.visorRun, generation);
        if(start >= roster.latestStart)
        {
            roster.latestStart = start;
            std::iota(roster.fetchOrder.begin(), roster.fetchOrder.end(), size_t{0});
            std::stable_partition(roster.fetchOrder.begin(),
                                  roster.fetchOrder.end(),
                                  [&](size_t index)
                                  {
                                      return std::any_of(current.begin(),
                                                         current.end(),
                                                         [&](ServiceId const& keeper)
                                                         { return keeper == roster.keepers[index]; });
                                  });
        }
        stored = std::move(roster);
        return true;
    }

    StoryKeeperRoster getStoryRoster(StoryId story_id) const
    {
        std::lock_guard<std::mutex> lock(storyKeeperMutex);
        auto it = storyKeepers.find(story_id);
        return it == storyKeepers.end() ? StoryKeeperRoster{} : it->second;
    }

private:
    PlayerDataStore(PlayerDataStore const&) = delete;

    PlayerDataStore& operator=(PlayerDataStore const&) = delete;

    std::atomic<std::size_t> nativeHandles_{0};
    std::atomic<DataStoreState> state;
    rpc::JoinRecord collectionJoin;
    std::mutex dataStoreStateMutex;
    StoryChunkIngestionQueue& theIngestionQueue;
    std::vector<thallium::managed<thallium::xstream>> dataStoreStreams;
    std::vector<thallium::managed<thallium::thread>> dataStoreThreads;

    std::mutex dataStoreMutex;
    std::unordered_map<StoryId, StoryPipeline*> theMapOfStoryPipelines;
    std::unordered_map<StoryId, std::pair<StoryPipeline*, uint64_t>> pipelinesWaitingForExit;

    uint32_t story_chunk_size;
    uint32_t story_chunk_duration_secs;
    uint32_t acceptance_window_secs;
    uint32_t inactive_pipeline_delay_secs;

    mutable std::mutex storyKeeperMutex;
    std::string rosterCatalog;
    std::unordered_set<std::string> retiredRosterCatalogs;
    std::unordered_map<StoryId, StoryKeeperRoster> storyKeepers;
};

} // namespace chronolog
#endif
