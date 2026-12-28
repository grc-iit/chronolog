// Bounded archive reads for tail paging: reads a story's archived ranges in
// start-time order, reading all files sharing a start time together, and stops
// once accepted events reach max_events (never before ranges starting at or
// below start have been read).

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <list>
#include <set>
#include <string>
#include <tuple>
#include <vector>
#include <unistd.h>

#include <H5Cpp.h>
#include <thallium.hpp>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <ArchiveReadingRequestQueue.h>
#include <HDF5ArchiveReadingAgent.h>
#include <HotRangeSplit.h>
#include <ReplayCoverage.h>
#include <StoryChunk.h>
#include <StoryChunkWriter.h>
#include <TailCut.h>

#include "ArchiveTestSupport.h"

namespace chl = chronolog;
namespace fs = std::filesystem;

namespace
{
constexpr uint64_t NS = 1000000000ULL;
constexpr chl::StoryId kStory = 11;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "archive_bounded_read_test_logger");
        done = true;
    }
}

chl::StoryChunk window(uint64_t start_secs,
                       uint64_t end_secs,
                       std::vector<uint64_t> const& event_times,
                       chl::ClientId client_id = 5,
                       uint32_t first_index = 0,
                       std::string const& chronicle = "chron",
                       std::string const& story = "story")
{
    chl::StoryChunk chunk(chronicle, story, kStory, start_secs * NS, end_secs * NS);
    uint32_t index = first_index;
    for(uint64_t const time: event_times)
    {
        chunk.insertEvent(chl::LogEvent(kStory, time, client_id, index++, "payload"));
    }
    return chunk;
}

class ArchiveBoundedRead: public ::testing::Test
{
protected:
    void SetUp() override
    {
        ensureLogger();
        archiveDir =
                fs::temp_directory_path() / ("chronolog_archive_bounded_read_test_" + std::to_string(::getpid()) + "_" +
                                             ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(archiveDir);
        fs::create_directories(archiveDir);
    }

    void TearDown() override { fs::remove_all(archiveDir); }

    std::string publish(chl::StoryChunk chunk, std::string const& writer = "1")
    {
        std::string const file = chl::test::publishWindow(archiveDir, chunk, writer);
        EXPECT_FALSE(file.empty());
        return file;
    }

    struct ReadOutput
    {
        chl::HDF5ArchiveReadingAgent::BoundedReadResult result;
        std::vector<uint64_t> times;
    };

    ReadOutput readBounded(chl::HDF5ArchiveReadingAgent& archive,
                           uint64_t start,
                           uint64_t end,
                           std::size_t max_events,
                           chl::HDF5ArchiveReadingAgent::EventAcceptor const& accept = {},
                           std::string const& chronicle = "chron",
                           std::string const& story = "story",
                           chl::EventPredicate const& filter = {})
    {
        std::list<chl::StoryChunk*> chunks;
        ReadOutput out;
        out.result = archive.readArchivedStoryBounded(chronicle, story, start, end, chunks, max_events, accept, filter);
        for(chl::StoryChunk* chunk: chunks)
        {
            for(auto it = chunk->begin(); it != chunk->end(); ++it) { out.times.push_back(it->second.time()); }
            delete chunk;
        }
        std::sort(out.times.begin(), out.times.end());
        return out;
    }

    // the archive reader logs thallium::thread::self_id(), which needs Argobots
    thallium::abt argobots;
    fs::path archiveDir;
};
} // namespace

TEST_F(ArchiveBoundedRead, BoundedReadStopsAfterTheScanLimit)
{
    for(uint64_t start = 1; start <= 40; ++start) publish(window(start, start + 1, {start * NS + 1}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 16);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate miss;
    miss.kinds = {"missing"};
    uint64_t cursor = NS;
    for(uint64_t next: {17 * NS, 33 * NS, 41 * NS})
    {
        auto const out = readBounded(archive, cursor, 41 * NS, 100, {}, "chron", "story", miss);
        EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
        EXPECT_EQ(out.result.stop_point, next);
        EXPECT_TRUE(out.times.empty());
        cursor = out.result.stop_point;
    }

    std::list<chl::StoryChunk*> chunks;
    EXPECT_EQ(archive.readArchivedStory("chron", "story", NS, 41 * NS, chunks, miss), chl::CL_SUCCESS);
    EXPECT_TRUE(chunks.empty());
    for(auto* chunk: chunks) delete chunk;
}

TEST_F(ArchiveBoundedRead, ScanLimitKeepsStartTimeGroupsWhole)
{
    publish(window(10, 20, {11 * NS, 12 * NS, 13 * NS, 13 * NS + 1}, 1));
    publish(window(10, 20, {14 * NS}, 2));
    publish(window(10, 15, {14 * NS + 1}, 3), "2");
    publish(window(20, 30, {21 * NS}, 1));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 3);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate filter;
    filter.event_ids = {{14 * NS, 2, 0}, {14 * NS + 1, 3, 0}, {21 * NS, 1, 0}};
    // The first file contains the cursor and reaches the scan limit using
    // records before it. Both remaining files at start 10 still contribute.
    auto const out = readBounded(archive, 14 * NS, 30 * NS, 10, {}, "chron", "story", filter);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 20 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{14 * NS, 14 * NS + 1}));
}

TEST_F(ArchiveBoundedRead, ScanLimitKeepsGroupsStartingAfterTheCursorWhole)
{
    publish(window(10, 20, {11 * NS}, 1), "1");
    publish(window(10, 20, {12 * NS}, 2), "2");
    publish(window(10, 20, {13 * NS}, 3), "3");
    publish(window(20, 30, {21 * NS}, 4));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 1);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate filter;
    filter.event_ids = {{11 * NS, 1, 0}, {12 * NS, 2, 0}, {13 * NS, 3, 0}, {21 * NS, 4, 0}};
    auto const out = readBounded(archive, 5 * NS, 30 * NS, 10, {}, "chron", "story", filter);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 20 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{11 * NS, 12 * NS, 13 * NS}));
}

TEST_F(ArchiveBoundedRead, ScanLimitDoesNotApplyWithoutAFilter)
{
    publish(window(10, 30, {11 * NS, 12 * NS, 13 * NS}));
    publish(window(20, 30, {21 * NS}, 2));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 1);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    auto const out = readBounded(archive, 14 * NS, 30 * NS, 2);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 30 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{21 * NS}));
}

TEST_F(ArchiveBoundedRead, EmptyPageAdvancesPastAnOversizedFileContainingTheCursor)
{
    publish(window(5, 15, {6 * NS}));
    publish(window(10, 20, {11 * NS, 12 * NS, 13 * NS}));
    publish(window(20, 30, {21 * NS}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 1);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate miss;
    miss.kinds = {"missing"};
    chl::TailPosition const after{12 * NS, true, 5, 1};
    auto const out = readBounded(archive, after.time, 30 * NS, 10, {}, "chron", "story", miss);
    auto const cut = chl::cutTail(after,
                                  10,
                                  chl::EventOrderPoint::atTime(30 * NS),
                                  false,
                                  {true, out.result.status, out.result.stop_point},
                                  {},
                                  {});
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_TRUE(out.times.empty());
    EXPECT_TRUE(cut.events.empty());
    EXPECT_EQ(cut.next, chl::TailPosition::FromTime(20 * NS));
    EXPECT_GT(chl::eventOrderPoint(cut.next), chl::eventOrderPoint(after));
}

TEST_F(ArchiveBoundedRead, OnlyMatchesAfterTheCursorCountTowardMaxEvents)
{
    publish(window(10, 20, {11 * NS, 12 * NS, 13 * NS}));
    publish(window(20, 30, {21 * NS, 22 * NS}));
    publish(window(30, 40, {31 * NS}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 100);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate filter;
    filter.event_ids = {{12 * NS, 5, 1}, {21 * NS, 5, 0}, {31 * NS, 5, 0}};
    auto const bound = chl::ArchiveReadBound::after({12 * NS, true, 5, 1}, 1);
    auto const out = readBounded(archive, 12 * NS, 40 * NS, 1, bound.accept, "chron", "story", filter);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 30 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{12 * NS, 21 * NS}));
}

TEST_F(ArchiveBoundedRead, AFilterCannotHideAnUnreadableFile)
{
    publish(window(10, 20, {11 * NS}));
    std::string const damaged = publish(window(20, 30, {21 * NS}));
    std::ofstream(damaged, std::ios::trunc) << "invalid HDF5 file";
    publish(window(30, 40, {31 * NS}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 100);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate miss;
    miss.kinds = {"missing"};
    auto const out = readBounded(archive, 10 * NS, 40 * NS, 10, {}, "chron", "story", miss);
    EXPECT_NE(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 10 * NS);
    EXPECT_TRUE(out.times.empty());

    chl::PlaybackQueryResponse response(chl::PlaybackQueryId{1});
    auto const after = chl::TailPosition::FromTime(10 * NS);
    chl::applyTailCut(response,
                      chl::cutTail(after,
                                   10,
                                   chl::EventOrderPoint::atTime(40 * NS),
                                   false,
                                   {true, out.result.status, out.result.stop_point},
                                   {},
                                   {}));
    EXPECT_EQ(response.next, after);
    ASSERT_EQ(response.holding_back.size(), 1u);
    EXPECT_EQ(response.holding_back.front().reason, chl::HoldingBackReason::ARCHIVE_UNREADABLE);
}

TEST_F(ArchiveBoundedRead, AFilterStillChecksFieldsOutsideTheRequestedRange)
{
    auto chunk = window(10, 30, {11 * NS});
    ASSERT_EQ(chunk.insertEvent(chl::LogEvent(kStory, 25 * NS, 5, 1, "damaged fields", "\x02")), 1);
    publish(std::move(chunk));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 1);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate miss;
    miss.kinds = {"missing"};
    auto const out = readBounded(archive, 10 * NS, 20 * NS, 10, {}, "chron", "story", miss);
    EXPECT_NE(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 10 * NS);
    EXPECT_TRUE(out.times.empty());
}

TEST_F(ArchiveBoundedRead, FilterMatchesTheUnfilteredReadAcrossAllThreeLayouts)
{
    std::string const legacy_path = publish(window(10, 20, {11 * NS, 12 * NS}));
    {
        struct LegacyEvent
        {
            uint64_t story_id, time;
            uint32_t client_id, index;
            hvl_t record;
        };
        std::string record = "legacy payload";
        LegacyEvent events[] = {{kStory, 11 * NS, 5, 0, {record.size(), record.data()}},
                                {kStory, 12 * NS, 5, 1, {record.size(), record.data()}}};
        H5::H5File file(legacy_path, H5F_ACC_RDWR);
        char const* path = "/story_chunks/data.vlen_bytes";
        file.unlink(path);
        auto const type = chl::StoryChunkWriter::createLegacyEventCompoundType();
        hsize_t count = 2;
        auto dataset = file.createDataSet(path, type, H5::DataSpace(1, &count));
        dataset.write(events, type);
    }

    publish(window(10, 20, {13 * NS, 14 * NS}, 2));
    auto fields = window(10, 20, {15 * NS}, 3);
    auto const block = chl::encodeEventFields({"failure", "", {}, {}});
    ASSERT_EQ(fields.insertEvent(chl::LogEvent(kStory, 16 * NS, 3, 1, "with fields", block)), 1);
    publish(std::move(fields), "2");
    publish(window(20, 30, {21 * NS}, 4));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 1);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate filter;
    filter.event_ids = {{11 * NS, 5, 0}, {14 * NS, 2, 1}, {16 * NS, 3, 1}, {21 * NS, 4, 0}};
    using Record = std::tuple<chl::EventSequence, std::string, std::string>;
    auto read = [&](chl::EventPredicate const& server_filter, bool filter_in_test)
    {
        std::list<chl::StoryChunk*> chunks;
        EXPECT_EQ(archive.readArchivedStory("chron", "story", 10 * NS, 30 * NS, chunks, server_filter),
                  chl::CL_SUCCESS);
        std::vector<Record> records;
        for(auto const* chunk: chunks)
        {
            for(auto const& [id, event]: *chunk)
            {
                bool const matches = filter.matches(id, event.fieldsBlock);
                if(!filter_in_test)
                {
                    EXPECT_TRUE(matches);
                }
                if(!filter_in_test || matches)
                    records.emplace_back(id, event.logRecord, event.fieldsBlock);
            }
            delete chunk;
        }
        return records;
    };
    auto const expected = read({}, true);
    ASSERT_EQ(expected.size(), 4u);
    EXPECT_EQ(read(filter, false), expected);
}

TEST_F(ArchiveBoundedRead, FiltersOnEachEncodedField)
{
    auto chunk = window(10, 20, {11 * NS});
    chl::EventId const target{"chron", "story", 11 * NS, 5, 0};
    chl::EventId const other_target{"chron", "story", 11 * NS, 5, 1};
    chl::EventFields const match{"failure", "worker", {{"result", "timeout"}}, {{"replaces", target}}};
    std::vector<chl::EventFields> fields(5, match);
    fields[1].kind = "routine";
    fields[2].actor = "scheduler";
    fields[3].attributes.at("result") = "success";
    fields[4].links.front().target = other_target;
    for(std::size_t i = 0; i < fields.size(); ++i)
    {
        ASSERT_EQ(chunk.insertEvent(
                          chl::LogEvent(kStory, 12 * NS + i, 5, i + 1, "fields", chl::encodeEventFields(fields[i]))),
                  1);
    }
    publish(std::move(chunk));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    std::vector<chl::EventPredicate> filters(4);
    filters[0].kinds = {match.kind};
    filters[1].actors = {match.actor};
    filters[2].attributes = {{"result", "timeout"}};
    filters[3].links = {{"replaces", target}};
    for(std::size_t i = 0; i < filters.size(); ++i)
    {
        SCOPED_TRACE(i);
        auto const out = readBounded(archive, 10 * NS, 20 * NS, 10, {}, "chron", "story", filters[i]);
        EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
        std::vector<uint64_t> expected{12 * NS, 12 * NS + 1, 12 * NS + 2, 12 * NS + 3, 12 * NS + 4};
        expected.erase(expected.begin() + i + 1);
        EXPECT_EQ(out.times, expected);
    }
}

TEST_F(ArchiveBoundedRead, RareFilterTailsArchiveAndKeeperThroughTheFrontier)
{
    for(uint64_t start: {10, 20, 30, 40}) publish(window(start, start + 10, {(start + 1) * NS, (start + 2) * NS}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string(), 2);
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    chl::EventPredicate filter;
    filter.event_ids = {{31 * NS, 5, 0}, {55 * NS, 5, 1}};
    // The keeper also has an unconfirmed copy of the archive match.
    chl::LogEvent const duplicate(kStory, 31 * NS, 5, 0, "payload");
    chl::LogEvent const retained[] = {{kStory, 52 * NS, 5, 0, "routine"}, {kStory, 55 * NS, 5, 1, "match"}};
    auto after = chl::TailPosition::FromTime(10 * NS);
    std::vector<chl::EventSequence> seen;
    std::vector<uint64_t> stops;
    for(int call = 0; call < 5 && after.time < 60 * NS; ++call)
    {
        chl::HotRangeResponse keeper;
        keeper.answered = true;
        keeper.known_W = 50 * NS;
        keeper.frontier_state = chl::FrontierState::CLAIM;
        keeper.final_below = 60 * NS;
        auto const bound = chl::ArchiveReadBound::after(after, 3);
        if(bound.accept(duplicate))
            keeper.unconfirmed_events.push_back(duplicate);
        for(auto const& event: retained)
        {
            chl::EventSequence const id{event.time(), event.clientId, event.index()};
            if(bound.accept(event) && filter.matches(id, event.fieldsBlock))
                keeper.events.push_back(event);
        }
        auto const coverage = chl::storyCoverage({{"keeper", &keeper}}, after.time, UINT64_MAX);
        std::vector<chl::HotRangeResponse> replies{std::move(keeper)};
        auto const split = chl::splitHotRange(replies, after.time, UINT64_MAX);
        auto const plan = chl::planTailArchiveRead(after, coverage.bound, split.boundary, false);
        chl::TailArchivePart archive_part;
        std::vector<chl::Event> archived;
        if(plan.needed)
        {
            std::list<chl::StoryChunk*> chunks;
            auto const result = archive.readArchivedStoryBounded("chron",
                                                                 "story",
                                                                 plan.start,
                                                                 plan.end,
                                                                 chunks,
                                                                 bound.max_events,
                                                                 bound.accept,
                                                                 filter);
            archive_part = {true, result.status, result.stop_point};
            for(auto const* chunk: chunks)
            {
                for(auto const& [id, event]: *chunk)
                    archived.emplace_back(event.time(),
                                          event.clientId,
                                          event.index(),
                                          event.logRecord,
                                          event.fieldsBlock);
                delete chunk;
            }
        }
        std::vector<chl::Event> hot;
        for(auto const& event: split.hotEvents)
            hot.emplace_back(event.time(), event.clientId, event.index(), event.logRecord, event.fieldsBlock);
        auto const cut =
                chl::cutTail(after, 3, coverage.bound, false, archive_part, std::move(hot), std::move(archived));
        EXPECT_EQ(cut.status, chl::CL_SUCCESS);
        ASSERT_GT(chl::eventOrderPoint(cut.next), chl::eventOrderPoint(after));
        for(auto const& event: cut.events) seen.push_back(event.sequence());
        after = cut.next;
        stops.push_back(after.time);
    }
    EXPECT_EQ(seen, filter.event_ids);
    EXPECT_EQ(stops, (std::vector<uint64_t>{20 * NS, 30 * NS, 40 * NS, 50 * NS, 60 * NS}));
}

TEST_F(ArchiveBoundedRead, StopsAfterFirstStartTimeReachingMaxEvents)
{
    publish(window(60, 90, {60 * NS + 1, 60 * NS + 2}));
    publish(window(90, 120, {90 * NS + 1, 90 * NS + 2, 90 * NS + 3}));
    publish(window(120, 150, {120 * NS + 1, 120 * NS + 2}));
    publish(window(150, 180, {150 * NS + 1}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // Reaching max_events on the first recorded start time stops before the second.
    ReadOutput const first = readBounded(archive, 0, 200 * NS, 2);
    EXPECT_EQ(first.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(first.result.stop_point, 90 * NS);
    EXPECT_EQ(first.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2}));

    // Reaching max_events across two recorded start times stops before the third.
    ReadOutput const second = readBounded(archive, 0, 200 * NS, 4);
    EXPECT_EQ(second.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(second.result.stop_point, 120 * NS);
    EXPECT_EQ(second.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2, 90 * NS + 1, 90 * NS + 2, 90 * NS + 3}));
}

TEST_F(ArchiveBoundedRead, FilesSharingAStartTimeAreReadTogetherEvenWhenFirstReachesMaxEvents)
{
    // Base file of window [60, 90), a later write of the same window, and a
    // salvage file starting at the same time.
    publish(window(60, 90, {60 * NS + 1, 60 * NS + 2, 60 * NS + 3}, 1, 0));
    publish(window(60, 90, {60 * NS + 4, 60 * NS + 5}, 2, 0));
    publish(window(60, 70, {60 * NS + 6, 60 * NS + 7}, 3, 0), "2");
    publish(window(90, 120, {90 * NS + 1, 90 * NS + 2}, 1, 10));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // The first file alone already holds 3 >= 2 events, yet all three files at
    // start 60 must be read together before stopping at 90.
    ReadOutput const out = readBounded(archive, 0, 200 * NS, 2);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 90 * NS);
    EXPECT_EQ(out.times,
              (std::vector<uint64_t>{60 * NS + 1,
                                     60 * NS + 2,
                                     60 * NS + 3,
                                     60 * NS + 4,
                                     60 * NS + 5,
                                     60 * NS + 6,
                                     60 * NS + 7}));
}

TEST_F(ArchiveBoundedRead, GapBetweenRangesJumpsStopPointToNextRecordedStart)
{
    publish(window(60, 90, {60 * NS + 1, 60 * NS + 2}));
    publish(window(300, 330, {300 * NS + 1, 300 * NS + 2}));
    publish(window(400, 430, {400 * NS + 1}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // After reading [60, 90), the gap [90, 300) costs no reads and stop_point jumps to 300.
    ReadOutput const out = readBounded(archive, 0, 500 * NS, 2);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 300 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2}));

    // Starting inside the gap skips [60, 90) and jumps straight to [300, 330).
    ReadOutput const from_gap = readBounded(archive, 100 * NS, 500 * NS, 2);
    EXPECT_EQ(from_gap.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(from_gap.result.stop_point, 400 * NS);
    EXPECT_EQ(from_gap.times, (std::vector<uint64_t>{300 * NS + 1, 300 * NS + 2}));

    // A query entirely within the gap reads nothing and stops at end.
    ReadOutput const empty_gap = readBounded(archive, 100 * NS, 250 * NS, 2);
    EXPECT_EQ(empty_gap.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(empty_gap.result.stop_point, 250 * NS);
    EXPECT_TRUE(empty_gap.times.empty());
}

TEST_F(ArchiveBoundedRead, NeverStopsBeforeRangesAtOrBelowStartAreRead)
{
    // Two look-back files starting before 60s and reaching into [60, 200), a
    // window starting right at 60s, and a later window at 90s.
    publish(window(40, 80, {45 * NS, 61 * NS, 62 * NS, 63 * NS}));
    publish(window(55, 75, {64 * NS, 65 * NS}));
    publish(window(60, 90, {66 * NS, 67 * NS}));
    publish(window(90, 120, {91 * NS, 92 * NS}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // Even with max_events = 1 and the first look-back file already supplying
    // 3 accepted events, ranges 40, 55, and 60 (all <= start) must be read so
    // stop_point advances past start to 90.
    ReadOutput const out = readBounded(archive, 60 * NS, 200 * NS, 1);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 90 * NS);
    EXPECT_GT(out.result.stop_point, 60 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{61 * NS, 62 * NS, 63 * NS, 64 * NS, 65 * NS, 66 * NS, 67 * NS}));
}

TEST_F(ArchiveBoundedRead, LookBackFileWithNoRangeAtStartStillAdvancesPastStart)
{
    // A long look-back file starting far before start (checks max_span look-back)
    // and no range at 640s itself.
    publish(window(0, 1000, {10 * NS, 645 * NS, 650 * NS}));
    publish(window(30, 60, {35 * NS}));
    publish(window(700, 730, {705 * NS}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // max_events = 1: look-back [0, 1000) is read (30..60 is skipped since end <= 640),
    // stops before 700 with stop_point = 700 > 640.
    ReadOutput const out = readBounded(archive, 640 * NS, 800 * NS, 1);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 700 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{645 * NS, 650 * NS}));

    // When no recorded range starts after start, stop_point is end.
    ReadOutput const to_end = readBounded(archive, 640 * NS, 690 * NS, 1);
    EXPECT_EQ(to_end.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(to_end.result.stop_point, 690 * NS);
    EXPECT_EQ(to_end.times, (std::vector<uint64_t>{645 * NS, 650 * NS}));
}

TEST_F(ArchiveBoundedRead, PredicateRejectionsDoNotCountTowardMaxEvents)
{
    // Window 60 has 3 events at 60*NS+1 with indices 0, 1, 2 (testing equal-time
    // identity filtering like TailPosition::isAfter).
    publish(window(60, 90, {60 * NS + 1, 60 * NS + 1, 60 * NS + 1}, 1, 0));
    publish(window(90, 120, {90 * NS + 1, 90 * NS + 2}, 1, 10));
    publish(window(120, 150, {120 * NS + 1, 120 * NS + 2}, 1, 20));
    publish(window(150, 180, {150 * NS + 1}, 1, 30));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // Reject everything up to (60*NS+1, client=1, index=1): only index 2 in
    // [60, 90) counts (1 < 2), so [90, 120) must also be read (bringing the
    // count to 3 >= 2) and reading stops before 120.
    auto const after_identity = [](chl::LogEvent const& ev)
    { return std::tie(ev.eventTime, ev.clientId, ev.eventIndex) > std::make_tuple(60 * NS + 1, chl::ClientId{1}, 1u); };

    ReadOutput const by_id = readBounded(archive, 60 * NS + 1, 200 * NS, 2, after_identity);
    EXPECT_EQ(by_id.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(by_id.result.stop_point, 120 * NS);
    EXPECT_EQ(by_id.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 1, 60 * NS + 1, 90 * NS + 1, 90 * NS + 2}));

    // Reject all events in [60, 90) and one event in [90, 120):
    // [60, 90) contributes 0 accepted, [90, 120) contributes 1 accepted (< 2),
    // [120, 150) contributes 2 accepted (total 3 >= 2), so we stop before 150.
    auto const predicate = [](chl::LogEvent const& ev) { return ev.time() > 90 * NS + 1; };

    ReadOutput const out = readBounded(archive, 60 * NS, 200 * NS, 2, predicate);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 150 * NS);
    EXPECT_EQ(out.times,
              (std::vector<uint64_t>{60 * NS + 1,
                                     60 * NS + 1,
                                     60 * NS + 1,
                                     90 * NS + 1,
                                     90 * NS + 2,
                                     120 * NS + 1,
                                     120 * NS + 2}));
}

TEST_F(ArchiveBoundedRead, EventsBelowStartInLookBackFileAreNotCountedByPredicate)
{
    publish(window(40, 80, {41 * NS, 42 * NS, 43 * NS}));
    publish(window(90, 120, {91 * NS}));
    publish(window(120, 150, {121 * NS}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    std::size_t predicate_calls = 0;
    auto const predicate = [&predicate_calls](chl::LogEvent const& ev)
    {
        ++predicate_calls;
        EXPECT_GE(ev.time(), 60 * NS);
        EXPECT_LT(ev.time(), 200 * NS);
        return true;
    };

    // [40, 80) has 0 events in [60, 200), so it must not count toward max_events = 1;
    // [90, 120) supplies the 1 accepted event and reading stops before 120.
    ReadOutput const out = readBounded(archive, 60 * NS, 200 * NS, 1, predicate);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 120 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{91 * NS}));
    EXPECT_EQ(predicate_calls, 1u);
}

TEST_F(ArchiveBoundedRead, EveryRangeReadReturnsEndAsStopPoint)
{
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // No ranges recorded at all.
    ReadOutput const none = readBounded(archive, 60 * NS, 200 * NS, 5);
    EXPECT_EQ(none.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(none.result.stop_point, 200 * NS);
    EXPECT_TRUE(none.times.empty());

    publish(window(60, 90, {60 * NS + 1, 60 * NS + 2}));
    publish(window(90, 120, {90 * NS + 1}));

    // Fewer events than max_events: every range read -> stop_point = end.
    ReadOutput const under = readBounded(archive, 60 * NS, 200 * NS, 10);
    EXPECT_EQ(under.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(under.result.stop_point, 200 * NS);
    EXPECT_EQ(under.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2, 90 * NS + 1}));

    // Reaching max_events on the last range still gives stop_point = end.
    ReadOutput const exact = readBounded(archive, 60 * NS, 200 * NS, 3);
    EXPECT_EQ(exact.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(exact.result.stop_point, 200 * NS);
    EXPECT_EQ(exact.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2, 90 * NS + 1}));
}

TEST_F(ArchiveBoundedRead, MissingManifestedFileStallsUntilItReturns)
{
    fs::path const file = publish(window(60, 90, {60 * NS + 1, 60 * NS + 2}));
    publish(window(90, 120, {90 * NS + 1}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    fs::path const hidden = archiveDir / "hidden.h5";
    fs::rename(file, hidden);
    auto const stalled = readBounded(archive, 50 * NS, 200 * NS, 2);
    EXPECT_EQ(stalled.result.status, chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(stalled.result.stop_point, 50 * NS);
    EXPECT_TRUE(stalled.times.empty());

    fs::rename(hidden, file);
    auto const restored = readBounded(archive, 50 * NS, 200 * NS, 2);
    EXPECT_EQ(restored.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(restored.result.stop_point, 90 * NS);
    EXPECT_EQ(restored.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2}));
}

TEST_F(ArchiveBoundedRead, ManifestDeletionUnblocksAMissingFile)
{
    fs::path const file = publish(window(60, 90, {60 * NS + 1}));
    publish(window(90, 120, {90 * NS + 1}), "2");
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    ASSERT_TRUE(fs::remove(file));
    auto const stalled = readBounded(archive, 50 * NS, 200 * NS, 1);
    EXPECT_EQ(stalled.result.status, chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(stalled.result.stop_point, 50 * NS);

    ASSERT_TRUE(chl::test::recordDeletion(archiveDir, "chron", "story", "1"));
    auto const deleted = readBounded(archive, 50 * NS, 200 * NS, 1);
    EXPECT_EQ(deleted.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(deleted.result.stop_point, 200 * NS);
    EXPECT_EQ(deleted.times, (std::vector<uint64_t>{90 * NS + 1}));
}

TEST_F(ArchiveBoundedRead, UnreadableFileReturnsErrorAndStartAsStopPoint)
{
    publish(window(60, 90, {60 * NS + 1, 60 * NS + 2}));
    std::string const bad = publish(window(90, 120, {90 * NS + 1}));
    publish(window(120, 150, {120 * NS + 1}));
    std::ofstream(bad, std::ios::trunc) << "not an HDF5 file";

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // Stopping before the bad range succeeds with stop_point = 90.
    ReadOutput const before_bad = readBounded(archive, 50 * NS, 200 * NS, 2);
    EXPECT_EQ(before_bad.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(before_bad.result.stop_point, 90 * NS);
    EXPECT_EQ(before_bad.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2}));

    // Reading into the bad range returns CL_ERR_UNKNOWN and stop_point = start;
    // chunks from the readable [60, 90) file are still returned and owned by
    // the caller (freed by readBounded).
    ReadOutput const hits_bad = readBounded(archive, 50 * NS, 200 * NS, 5);
    EXPECT_EQ(hits_bad.result.status, chl::CL_ERR_UNKNOWN);
    EXPECT_EQ(hits_bad.result.stop_point, 50 * NS);
    EXPECT_EQ(hits_bad.times, (std::vector<uint64_t>{60 * NS + 1, 60 * NS + 2}));
}

TEST_F(ArchiveBoundedRead, MissingArchiveDirectoryReturnsErrorAndStartAsStopPoint)
{
    chl::HDF5ArchiveReadingAgent archive((archiveDir / "no_such_directory").string());
    archive.initialize();

    ReadOutput const out = readBounded(archive, 75 * NS, 200 * NS, 5);
    EXPECT_NE(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 75 * NS);
    EXPECT_TRUE(out.times.empty());
}

TEST_F(ArchiveBoundedRead, UnreadableManifestLogReturnsErrorAndStartAsStopPoint)
{
    publish(window(60, 90, {60 * NS + 1}));
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    std::string const log = chl::listArchiveManifestLogs(archiveDir.string()).front();
    fs::permissions(log, fs::perms::none);
    if(::access(log.c_str(), R_OK) == 0)
    {
        fs::permissions(log, fs::perms::owner_read | fs::perms::owner_write);
        GTEST_SKIP() << "permissions do not apply (running as root)";
    }

    ReadOutput const out = readBounded(archive, 60 * NS, 200 * NS, 5);
    EXPECT_NE(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 60 * NS);
    fs::permissions(log, fs::perms::owner_read | fs::perms::owner_write);
}

TEST_F(ArchiveBoundedRead, RepeatedBoundedReadsAdvanceAndCoverSameEventsAsFullRead)
{
    publish(window(40, 80, {55 * NS, 65 * NS}, 1, 0));
    publish(window(60, 90, {60 * NS + 1, 70 * NS}, 2, 0));
    publish(window(60, 90, {75 * NS}, 3, 0));
    publish(window(180, 210, {185 * NS, 190 * NS}, 1, 10));
    publish(window(210, 240, {215 * NS}, 1, 20));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    uint64_t const range_start = 60 * NS;
    uint64_t const range_end = 300 * NS;

    std::set<std::tuple<uint64_t, chl::ClientId, uint32_t>> expected;
    {
        std::list<chl::StoryChunk*> chunks;
        ASSERT_EQ(archive.readArchivedStory("chron", "story", range_start, range_end, chunks), chl::CL_SUCCESS);
        for(chl::StoryChunk* chunk: chunks)
        {
            for(auto it = chunk->begin(); it != chunk->end(); ++it)
            {
                expected.emplace(it->second.time(), it->second.clientId, it->second.index());
            }
            delete chunk;
        }
    }

    std::set<std::tuple<uint64_t, chl::ClientId, uint32_t>> paged;
    std::vector<uint64_t> stop_points;
    uint64_t cursor = range_start;
    int iterations = 0;
    while(cursor < range_end)
    {
        ASSERT_LT(++iterations, 20);
        std::list<chl::StoryChunk*> chunks;
        auto const res = archive.readArchivedStoryBounded("chron", "story", cursor, range_end, chunks, 1);
        ASSERT_EQ(res.status, chl::CL_SUCCESS);
        ASSERT_GT(res.stop_point, cursor);
        ASSERT_LE(res.stop_point, range_end);
        stop_points.push_back(res.stop_point);
        for(chl::StoryChunk* chunk: chunks)
        {
            for(auto it = chunk->begin(); it != chunk->end(); ++it)
            {
                if(it->second.time() < res.stop_point)
                {
                    paged.emplace(it->second.time(), it->second.clientId, it->second.index());
                }
            }
            delete chunk;
        }
        cursor = res.stop_point;
    }

    EXPECT_EQ(stop_points, (std::vector<uint64_t>{180 * NS, 210 * NS, 300 * NS}));
    EXPECT_EQ(paged, expected);
}

TEST_F(ArchiveBoundedRead, LaterPlanningBatchesExcludeFilesAddedAfterTheFirstRefresh)
{
    // Covers additions only; manifest deletions still apply to later planning batches.
    for(uint64_t start = 60; start <= 630; start += 30) { publish(window(start, start + 10, {start * NS + 1})); }
    publish(window(540, 550, {540 * NS + 2}), "2");

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);
    bool added = false;
    auto const out = readBounded(archive,
                                 50 * NS,
                                 700 * NS,
                                 17,
                                 [&](chl::LogEvent const&)
                                 {
                                     if(!added)
                                     {
                                         added = true;
                                         publish(window(550, 560, {550 * NS + 1}));
                                         // A second reader refreshes the shared manifest while the
                                         // original read is between planning batches.
                                         auto const newer = readBounded(archive, 550 * NS, 560 * NS, 1);
                                         EXPECT_EQ(newer.result.status, chl::CL_SUCCESS);
                                         EXPECT_EQ(newer.times, (std::vector<uint64_t>{550 * NS + 1}));
                                     }
                                     return true;
                                 });
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 570 * NS);
    ASSERT_EQ(out.times.size(), 18u);
    EXPECT_EQ(out.times.back(), 540 * NS + 2);
}

TEST_F(ArchiveBoundedRead, MaxEventsZeroReadsOnlyRangesAtOrBelowStart)
{
    // Case 1: look-back [40, 80), range [60, 90), and later range [90, 120).
    publish(window(40, 80, {61 * NS}));
    publish(window(60, 90, {62 * NS}));
    publish(window(90, 120, {91 * NS}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    ReadOutput const with_at_or_below = readBounded(archive, 60 * NS, 200 * NS, 0);
    EXPECT_EQ(with_at_or_below.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(with_at_or_below.result.stop_point, 90 * NS);
    EXPECT_EQ(with_at_or_below.times, (std::vector<uint64_t>{61 * NS, 62 * NS}));

    // Case 2: only ranges strictly after start -> reads nothing and stops at
    // the first recorded start.
    publish(window(90, 120, {91 * NS}, 5, 0, "chron", "only_later"));
    publish(window(120, 150, {121 * NS}, 5, 10, "chron", "only_later"));

    ReadOutput const only_later = readBounded(archive, 60 * NS, 200 * NS, 0, {}, "chron", "only_later");
    EXPECT_EQ(only_later.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(only_later.result.stop_point, 90 * NS);
    EXPECT_TRUE(only_later.times.empty());

    // Case 3: only a range at or below start and no later range -> reads it and
    // stops at endTime.
    publish(window(40, 80, {65 * NS}, 5, 0, "chron", "no_later"));

    ReadOutput const no_later = readBounded(archive, 60 * NS, 200 * NS, 0, {}, "chron", "no_later");
    EXPECT_EQ(no_later.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(no_later.result.stop_point, 200 * NS);
    EXPECT_EQ(no_later.times, (std::vector<uint64_t>{65 * NS}));
}

TEST_F(ArchiveBoundedRead, LongRangeSpanningPastStopPointAndEndTimeClipsAtEndAndKeepsStopPoint)
{
    publish(window(40, 250, {55 * NS, 65 * NS, 95 * NS, 199 * NS, 200 * NS, 220 * NS}));
    publish(window(90, 120, {91 * NS}));

    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // [40, 250) is read whole up to endTime = 200s; events >= 200s are clipped,
    // stop_point is still the next unread recorded start (90s), [90, 120) is
    // not read, and events in [90s, 200s) from the long file remain in the list
    // for the caller to clip at stop_point.
    ReadOutput const out = readBounded(archive, 60 * NS, 200 * NS, 1);
    EXPECT_EQ(out.result.status, chl::CL_SUCCESS);
    EXPECT_EQ(out.result.stop_point, 90 * NS);
    EXPECT_EQ(out.times, (std::vector<uint64_t>{65 * NS, 95 * NS, 199 * NS}));
}

TEST_F(ArchiveBoundedRead, InvalidRangeReturnsInvalidArgWithoutReading)
{
    chl::HDF5ArchiveReadingAgent archive(archiveDir.string());
    ASSERT_EQ(archive.initialize(), chl::CL_SUCCESS);

    // Inverted range [90, 60) on an empty archive.
    {
        std::list<chl::StoryChunk*> chunks;
        auto const res = archive.readArchivedStoryBounded("chron", "story", 90 * NS, 60 * NS, chunks, 5);
        EXPECT_EQ(res.status, chl::CL_ERR_INVALID_ARG);
        EXPECT_EQ(res.stop_point, 90 * NS);
        EXPECT_TRUE(chunks.empty());
        for(chl::StoryChunk* chunk: chunks) { delete chunk; }
    }

    // Empty range [65, 65) with a corrupt file recorded at [60, 90): must
    // return CL_ERR_INVALID_ARG without touching the index or opening the file.
    std::string const bad = publish(window(60, 90, {65 * NS}));
    std::ofstream(bad, std::ios::trunc) << "not an HDF5 file";
    {
        std::list<chl::StoryChunk*> chunks;
        auto const res = archive.readArchivedStoryBounded("chron", "story", 65 * NS, 65 * NS, chunks, 5);
        EXPECT_EQ(res.status, chl::CL_ERR_INVALID_ARG);
        EXPECT_EQ(res.stop_point, 65 * NS);
        EXPECT_TRUE(chunks.empty());
        for(chl::StoryChunk* chunk: chunks) { delete chunk; }
    }
}
