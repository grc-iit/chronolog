// A grapher answers destroy_story once the destroy is queued; its destroy
// worker writes the manifest DELETE record and removes the files later. The
// visor keeps a pending row for a group whose grapher was not registered at
// destroy time and clears it only when that grapher reports the destroy
// finished in its stats message. So a story is listed only once its DELETE
// record is synced and its files are gone, and the list is kept until the
// visor answers a stats message carrying it with CL_SUCCESS.

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include <json-c/json.h>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <ArchiveManifest.h>
#include <chronolog_errcode.h>
#include <ChunkIngestionQueue.h>
#include <ExtractionModuleConfiguration.h>
#include <GrapherDataStore.h>
#include <GrapherExtractionChain.h>
#include <GrapherRegClient.h>
#include <GrapherStatsMsg.h>
#include <ServiceId.h>
#include <StoryChunk.h>
#include <StoryChunkExtractionQueue.h>

namespace chl = chronolog;
namespace fs = std::filesystem;

namespace
{
constexpr uint64_t NS = 1000000000ULL;
constexpr chl::StoryId kStory = 5;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "grapher_destroy_report_test_logger");
        done = true;
    }
}

chl::StoryChunk* windowOfStory(uint64_t start_secs)
{
    auto* window = new chl::StoryChunk("C", "S", kStory, start_secs * NS, (start_secs + 30) * NS);
    window->insertEvent(chl::LogEvent(kStory, start_secs * NS + 1, 1, 0, "event"));
    return window;
}

std::size_t filesOfStory(fs::path const& dir)
{
    std::size_t count = 0;
    std::error_code ec;
    for(fs::directory_iterator it(dir / "C" / "S", ec), end; !ec && it != end; it.increment(ec))
    {
        if(it->path().extension() == ".h5")
        {
            ++count;
        }
    }
    return count;
}

bool manifestHoldsDeleteOfStory(fs::path const& dir)
{
    chl::ArchiveManifestTail tail((dir / chl::kArchiveManifestDirName / "4.log").string());
    std::vector<chl::ArchiveManifestRecord> records;
    if(tail.readNew(records) != chl::CL_SUCCESS)
    {
        return false;
    }
    return std::any_of(records.begin(),
                       records.end(),
                       [](chl::ArchiveManifestRecord const& record) {
                           return record.op == chl::ArchiveManifestRecord::Op::DELETE && record.chronicle == "C" &&
                                  record.story == "S";
                       });
}

bool listed(chl::GrapherDataStore const& store, chl::StoryId story_id)
{
    auto const stories = store.finishedDestroys().stories;
    return std::any_of(stories.begin(), stories.end(), [&](auto const& report) { return report.first == story_id; });
}

bool waitListed(chl::GrapherDataStore const& store, chl::StoryId story_id)
{
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!listed(store, story_id) && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return listed(store, story_id);
}

class ArchiveDir
{
public:
    ArchiveDir()
        : path(fs::temp_directory_path() / ("chronolog_grapher_destroy_report_test_" + std::to_string(::getpid())))
    {
        fs::remove_all(path);
        fs::create_directories(path);
    }
    ~ArchiveDir() { fs::remove_all(path); }
    fs::path const path;
};

// Records the stats messages it is asked to start, and answers each with the
// reply the test queued.
class FakeRegistryClient
{
public:
    int start_stats_msg(chl::GrapherStatsMsg const& message)
    {
        if(admit != chl::CL_SUCCESS)
        {
            return admit;
        }
        sent.push_back(message);
        return chl::CL_SUCCESS;
    }
    std::optional<chl::rpc::RegistrySession::Reply> take_stats_reply()
    {
        auto taken = reply;
        reply.reset();
        return taken;
    }
    int start_register_again_msg(int) { return chl::CL_SUCCESS; }
    std::optional<chl::rpc::RegistrySession::Reply> take_register_reply() { return std::nullopt; }

    int admit = chl::CL_SUCCESS;
    std::optional<chl::rpc::RegistrySession::Reply> reply;
    std::vector<chl::GrapherStatsMsg> sent;
};

bool carries(chl::GrapherStatsMsg const& message, chl::StoryId story_id)
{
    auto const& stories = message.getFinishedDestroys();
    return std::any_of(stories.begin(), stories.end(), [&](auto const& report) { return report.first == story_id; });
}
} // namespace

TEST(GrapherDestroyReport, ReportedOnlyAfterDeleteRecordsSynced)
{
    ensureLogger();
    thallium::abt argobots;
    ArchiveDir dir;

    chl::ExtractionModuleConfiguration extraction_conf;
    extraction_conf.extractors["hdf5_extractor"] = json_tokener_parse(
            ("{\"type\": \"hdf5_extractor\", \"hdf5_archive_dir\": \"" + dir.path.string() + "\"}").c_str());
    chl::ChronoGrapherExtractionChain chain;
    ASSERT_EQ(chain.activate(chl::ServiceId(), extraction_conf, nullptr, "4"), chl::CL_SUCCESS);

    chl::StoryChunkExtractionQueue extraction_queue;
    chl::ChunkIngestionQueue ingestion_queue;
    chl::GrapherDataStore data_store(ingestion_queue, extraction_queue, 4096, 30, 60, 300, &chain);
    data_store.startDataCollection(1);

    // one window of the story is archived
    chl::StoryChunk* archived = windowOfStory(30);
    ASSERT_EQ(chain.process_chunk(archived), chl::CL_SUCCESS);
    delete archived;
    ASSERT_EQ(filesOfStory(dir.path), 1u);

    // an extraction stream holds another window: the destroy worker waits for
    // it before it deletes anything
    extraction_queue.stashStoryChunk(windowOfStory(60));
    chl::StoryChunk* taken = extraction_queue.ejectStoryChunk();
    ASSERT_NE(taken, nullptr);

    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_FALSE(listed(data_store, kStory)) << "the destroy was reported before its files were deleted";
    EXPECT_FALSE(manifestHoldsDeleteOfStory(dir.path));

    // the held write completes, and the worker goes on to the delete
    ASSERT_EQ(chain.process_chunk(taken), chl::CL_SUCCESS);
    delete taken;
    extraction_queue.chunkProcessed();

    ASSERT_TRUE(waitListed(data_store, kStory));
    // when it is listed, the DELETE record is in the manifest and the files are gone
    EXPECT_TRUE(manifestHoldsDeleteOfStory(dir.path));
    EXPECT_EQ(filesOfStory(dir.path), 0u);

    data_store.shutdownDataCollection();
}

// A story that never had files here (the grapher was sent a destroy for its
// group's row, but never recorded the story) finishes at once.
TEST(GrapherDestroyReport, DestroyOfAStoryWithNoFilesIsReported)
{
    ensureLogger();
    thallium::abt argobots;
    ArchiveDir dir;

    chl::ExtractionModuleConfiguration extraction_conf;
    extraction_conf.extractors["hdf5_extractor"] = json_tokener_parse(
            ("{\"type\": \"hdf5_extractor\", \"hdf5_archive_dir\": \"" + dir.path.string() + "\"}").c_str());
    chl::ChronoGrapherExtractionChain chain;
    ASSERT_EQ(chain.activate(chl::ServiceId(), extraction_conf, nullptr, "4"), chl::CL_SUCCESS);

    chl::StoryChunkExtractionQueue extraction_queue;
    chl::ChunkIngestionQueue ingestion_queue;
    chl::GrapherDataStore data_store(ingestion_queue, extraction_queue, 4096, 30, 60, 300, &chain);
    data_store.startDataCollection(1);

    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    EXPECT_TRUE(waitListed(data_store, kStory));

    data_store.shutdownDataCollection();
}

// A deletion that fails is not reported: the story's directory is a symlink
// out of the archive, which delete_story_files refuses, leaving the file.
TEST(GrapherDestroyReport, FailedDeletionIsNotReported)
{
    ensureLogger();
    thallium::abt argobots;
    ArchiveDir dir;
    fs::path const root = dir.path / "archive";
    fs::path const foreign = dir.path / "foreign";
    fs::create_directories(root / "C");
    fs::create_directories(foreign / "S");
    fs::create_directory_symlink(foreign / "S", root / "C" / "S");
    fs::path const file = foreign / "S" / "60.vlen.h5";
    std::ofstream(file) << "unrelated data";
    fs::last_write_time(file, fs::file_time_type::clock::now() - std::chrono::minutes(5));

    chl::ExtractionModuleConfiguration extraction_conf;
    extraction_conf.extractors["hdf5_extractor"] = json_tokener_parse(
            ("{\"type\": \"hdf5_extractor\", \"hdf5_archive_dir\": \"" + root.string() + "\"}").c_str());
    chl::ChronoGrapherExtractionChain chain;
    ASSERT_EQ(chain.activate(chl::ServiceId(), extraction_conf, nullptr, "4"), chl::CL_SUCCESS);

    chl::StoryChunkExtractionQueue extraction_queue;
    chl::ChunkIngestionQueue ingestion_queue;
    chl::GrapherDataStore data_store(ingestion_queue, extraction_queue, 4096, 30, 60, 300, &chain);
    data_store.startDataCollection(1);

    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    // the worker runs destroys in order: once the next one is listed, the
    // refused one has been through the worker
    constexpr chl::StoryId kOtherStory = 6;
    ASSERT_EQ(data_store.destroyStory(kOtherStory, "C", "T"), chl::CL_SUCCESS);
    ASSERT_TRUE(waitListed(data_store, kOtherStory));
    EXPECT_FALSE(listed(data_store, kStory)) << "a destroy whose deletion failed was reported finished";
    EXPECT_TRUE(fs::exists(file));

    data_store.shutdownDataCollection();
}

TEST(GrapherDestroyReport, RepeatedDestroyReportsAgain)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkExtractionQueue extraction_queue;
    chl::ChunkIngestionQueue ingestion_queue;
    chl::GrapherDataStore data_store(ingestion_queue, extraction_queue, 4096, 30, 60, 300);
    data_store.startDataCollection(1);

    // destroyed, reported and taken by the visor
    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    ASSERT_TRUE(waitListed(data_store, kStory));
    data_store.acknowledgeFinishedDestroys(data_store.finishedDestroys().upTo);
    EXPECT_TRUE(data_store.finishedDestroys().stories.empty());

    // destroyed again (the visor resent it): reported again
    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    ASSERT_TRUE(waitListed(data_store, kStory));

    // a destroy that finishes again while that report is with the visor stays
    // listed once the visor takes the report
    auto const in_flight = data_store.finishedDestroys();
    ASSERT_EQ(in_flight.stories.size(), 1u);
    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S"), chl::CL_SUCCESS);
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(data_store.finishedDestroys().upTo == in_flight.upTo && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    data_store.acknowledgeFinishedDestroys(in_flight.upTo);
    EXPECT_TRUE(listed(data_store, kStory)) << "a later finish was forgotten with the earlier report";

    data_store.shutdownDataCollection();
}

TEST(GrapherDestroyReport, ListKeptWhenStatsFails)
{
    ensureLogger();
    thallium::abt argobots;
    chl::StoryChunkExtractionQueue extraction_queue;
    chl::ChunkIngestionQueue ingestion_queue;
    chl::GrapherDataStore data_store(ingestion_queue, extraction_queue, 4096, 30, 60, 300);
    data_store.startDataCollection(1);

    ASSERT_EQ(data_store.destroyStory(kStory, "C", "S", "current-destroy"), chl::CL_SUCCESS);
    ASSERT_TRUE(waitListed(data_store, kStory));

    FakeRegistryClient client;
    chl::GrapherStatsReporter<FakeRegistryClient, chl::GrapherDataStore> reporter(client, data_store);
    chl::GrapherStatsMsg const stats(chl::GrapherIdCard(1, chl::ServiceId()), 3);

    // a stats message that could not be started reaches no visor
    client.admit = chl::CL_ERR_RPC_CAPACITY;
    EXPECT_EQ(reporter.start_stats_msg(stats), chl::CL_ERR_RPC_CAPACITY);
    EXPECT_FALSE(reporter.take_stats_reply());
    EXPECT_TRUE(listed(data_store, kStory));
    client.admit = chl::CL_SUCCESS;

    // no answer (a visor that is down, or a call past its deadline), a visor
    // that does not know this grapher, one that is shutting down: kept
    for(auto const& failed: {chl::rpc::RegistrySession::Reply{chl::CL_ERR_DEADLINE_EXCEEDED, false},
                             chl::rpc::RegistrySession::Reply{chl::CL_ERR_NOT_REGISTERED, true},
                             chl::rpc::RegistrySession::Reply{chl::CL_ERR_UNKNOWN, true}})
    {
        ASSERT_EQ(reporter.start_stats_msg(stats), chl::CL_SUCCESS);
        ASSERT_EQ(client.sent.back().getFinishedDestroys().at(0), chl::FinishedDestroy(kStory, "current-destroy"));
        EXPECT_EQ(client.sent.back().getActiveStoryCount(), 3u);
        client.reply = failed;
        ASSERT_TRUE(reporter.take_stats_reply());
        EXPECT_TRUE(listed(data_store, kStory)) << "dropped after a stats reply with status " << failed.status;
    }

    // the visor takes it
    ASSERT_EQ(reporter.start_stats_msg(stats), chl::CL_SUCCESS);
    ASSERT_TRUE(carries(client.sent.back(), kStory));
    client.reply = chl::rpc::RegistrySession::Reply{chl::CL_SUCCESS, true};
    ASSERT_TRUE(reporter.take_stats_reply());
    EXPECT_FALSE(listed(data_store, kStory));

    ASSERT_EQ(reporter.start_stats_msg(stats), chl::CL_SUCCESS);
    EXPECT_TRUE(client.sent.back().getFinishedDestroys().empty());

    data_store.shutdownDataCollection();
}
