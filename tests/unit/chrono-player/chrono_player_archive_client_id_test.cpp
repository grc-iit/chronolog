// A client id is 64 bits wide, but the HDF5 archive stored only its lower 32
// bits. An event replayed from the archive then came back with a different
// client id than the same event held by a keeper, so the two copies could not
// be recognized as one event. Files written before the fix keep their 32-bit
// ids and still have to be readable.

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <list>
#include <string>
#include <unistd.h>

#include <H5Cpp.h>
#include <thallium.hpp>

#include <ArchiveLayout.h>
#include <ArchiveManifest.h>
#include <chrono_monitor.h>
#include <EventFields.h>
#include <HDF5ArchiveReadingAgent.h>
#include <StoryChunk.h>
#include <StoryChunkWriter.h>

#include "ArchiveTestSupport.h"

namespace chl = chronolog;
namespace fs = std::filesystem;

namespace
{
constexpr uint64_t NS = 1000000000ULL;
constexpr chl::StoryId kStory = 7;
// file names carry the window start in whole seconds
constexpr uint64_t kWindowStart = 10 * NS;
constexpr uint64_t kWindowEnd = 11 * NS;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "archive_client_id_test_logger");
        done = true;
    }
}

// The record layout of every archive file written before client ids were
// widened: a 32-bit clientId at offset 16.
struct LegacyEventRecord
{
    uint64_t storyId;
    uint64_t eventTime;
    uint32_t clientId;
    uint32_t eventIndex;
    hvl_t logRecord;
};

struct EventRecordWithFields
{
    uint64_t storyId;
    uint64_t eventTime;
    uint64_t clientId;
    uint32_t eventIndex;
    hvl_t logRecord;
    hvl_t eventFields;
};

std::string encodeFields()
{
    chl::EventFields fields;
    fields.kind = "failure";
    fields.actor = "worker";
    fields.attributes.emplace("error", "out_of_memory");
    fields.links.push_back({"replaces", {"chron", "story", kWindowStart + 1, 5, 0}});
    return chl::encodeEventFields(fields);
}

hvl_t archiveBytes(std::string const& bytes) { return {bytes.size(), const_cast<char*>(bytes.data())}; }

H5::CompType archiveRecordType(bool legacy, bool with_fields = false)
{
    H5::CompType type(legacy ? std::size_t{40} : with_fields ? std::size_t{64} : std::size_t{48});
    type.insertMember("storyId", 0, H5::PredType::NATIVE_UINT64);
    type.insertMember("eventTime", 8, H5::PredType::NATIVE_UINT64);
    type.insertMember("clientId", 16, legacy ? H5::PredType::NATIVE_UINT32 : H5::PredType::NATIVE_UINT64);
    type.insertMember("eventIndex", legacy ? 20 : 24, H5::PredType::NATIVE_UINT32);
    type.insertMember("logRecord", legacy ? 24 : 32, H5::VarLenType(H5::PredType::NATIVE_UINT8));
    if(with_fields)
    {
        type.insertMember("eventFields", 48, H5::VarLenType(H5::PredType::NATIVE_UINT8));
    }
    return type;
}

class ArchiveClientId: public ::testing::Test
{
protected:
    void SetUp() override
    {
        ensureLogger();
        archiveDir =
                fs::temp_directory_path() / ("chronolog_archive_client_id_test_" + std::to_string(::getpid()) + "_" +
                                             ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(archiveDir);
        fs::create_directories(archiveDir);
    }

    void TearDown() override
    {
        for(chl::StoryChunk* chunk: chunks) { delete chunk; }
        fs::remove_all(archiveDir);
    }

    // Everything the archive returns for the test window.
    void readWindow()
    {
        chl::HDF5ArchiveReadingAgent agent(archiveDir.string());
        agent.initialize();
        agent.readArchivedStory("chron", "story", kWindowStart, kWindowEnd, chunks);
        agent.shutdown();
    }

    void publishFile(uint64_t start, H5::CompType const& type, hsize_t count, void const* records)
    {
        fs::path const file_path = chl::storyArchiveDirectory(archiveDir, "chron", "story") /
                                   (std::to_string(start / NS) + ".1.1.0.vlen.h5");
        fs::create_directories(file_path.parent_path());
        {
            H5::H5File file(file_path.string(), H5F_ACC_TRUNC);
            file.createGroup("story_chunks");
            H5::DataSpace space(1, &count);
            H5::DataSet dataset = file.createDataSet("/story_chunks/data.vlen_bytes", type, space);
            dataset.write(records, type);
        }
        chl::ArchiveManifestWriter manifest(archiveDir.string(), "1");
        ASSERT_EQ(manifest.open(), chl::CL_SUCCESS);
        chl::ArchiveManifestRecord published;
        published.op = chl::ArchiveManifestRecord::Op::PUBLISH;
        published.chronicle = "chron";
        published.story = "story";
        published.file = file_path.lexically_relative(archiveDir).string();
        published.start = start;
        published.end = start + NS;
        published.events = count;
        ASSERT_EQ(manifest.append(published), chl::CL_SUCCESS);
    }

    // A read of the range fails, through the replay and through the bounded
    // read, and gives no events.
    void expectUnreadable(uint64_t start, uint64_t end)
    {
        chl::HDF5ArchiveReadingAgent agent(archiveDir.string());
        ASSERT_EQ(agent.initialize(), chl::CL_SUCCESS);
        EXPECT_EQ(agent.readArchivedStory("chron", "story", start, end, chunks), chl::CL_ERR_UNKNOWN);
        EXPECT_TRUE(chunks.empty());

        auto const bounded = agent.readArchivedStoryBounded("chron", "story", start, end, chunks, 10);
        EXPECT_EQ(bounded.status, chl::CL_ERR_UNKNOWN);
        EXPECT_EQ(bounded.stop_point, start);
        EXPECT_TRUE(chunks.empty());
    }

    // Writes a window that reads back whole, inverts one byte in the signature
    // of its first or last heap block, and reads it again. HDF5 keeps records
    // and fields blocks in heap blocks and notices the damage when it converts
    // the first event stored in that one.
    void damageHeapBlock(uint32_t event_count, bool with_fields, bool last_block)
    {
        std::string const fields = with_fields ? encodeFields() : std::string();
        chl::StoryChunk chunk("chron", "story", kStory, kWindowStart, kWindowEnd);
        for(uint32_t i = 0; i < event_count; ++i)
        {
            chunk.insertEvent(
                    chl::LogEvent(kStory, kWindowStart + i, 5, i, "record " + std::to_string(i), i % 2 ? "" : fields));
        }
        std::string const file_name = chl::test::publishWindow(archiveDir, chunk);
        ASSERT_FALSE(file_name.empty());
        readWindow();
        ASSERT_EQ(chunks.size(), 1u);
        ASSERT_EQ(chunks.front()->getEventCount(), event_count);
        delete chunks.front();
        chunks.clear();

        std::fstream file(file_name, std::ios::in | std::ios::out | std::ios::binary);
        std::string const bytes((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
        std::size_t const signature = last_block ? bytes.rfind("GCOL") : bytes.find("GCOL");
        ASSERT_NE(signature, std::string::npos);
        file.seekp(static_cast<std::streamoff>(signature));
        file.put(static_cast<char>(~bytes[signature]));
        file.close();
        ASSERT_TRUE(file.good());

        expectUnreadable(kWindowStart, kWindowEnd);
    }

    // the agent logs thallium::thread::self_id(), which needs Argobots
    thallium::abt argobots;
    fs::path archiveDir;
    std::list<chl::StoryChunk*> chunks;
};
} // namespace

TEST_F(ArchiveClientId, ArchivedEventKeepsItsFullClientId)
{
    constexpr chl::ClientId kWideClientId = 0x7F00000012345678ULL;
    chl::StoryChunk chunk("chron", "story", kStory, kWindowStart, kWindowEnd);
    chunk.insertEvent(chl::LogEvent(kStory, kWindowStart + 1, kWideClientId, 3, "payload"));
    ASSERT_FALSE(chl::test::publishWindow(archiveDir, chunk).empty());

    readWindow();
    ASSERT_EQ(chunks.size(), 1u);
    ASSERT_EQ(chunks.front()->getEventCount(), 1);
    EXPECT_EQ(chunks.front()->begin()->second.clientId, kWideClientId);
}

TEST_F(ArchiveClientId, FileWithThe32BitLayoutStillReads)
{
    std::string const payload = "payload";
    LegacyEventRecord record{kStory, kWindowStart + 1, 0x12345678u, 3, {payload.size(), (void*)payload.data()}};
    H5::CompType type(sizeof(LegacyEventRecord));
    type.insertMember("storyId", HOFFSET(LegacyEventRecord, storyId), H5::PredType::NATIVE_UINT64);
    type.insertMember("eventTime", HOFFSET(LegacyEventRecord, eventTime), H5::PredType::NATIVE_UINT64);
    type.insertMember("clientId", HOFFSET(LegacyEventRecord, clientId), H5::PredType::NATIVE_UINT32);
    type.insertMember("eventIndex", HOFFSET(LegacyEventRecord, eventIndex), H5::PredType::NATIVE_UINT32);
    type.insertMember("logRecord", HOFFSET(LegacyEventRecord, logRecord), H5::VarLenType(H5::PredType::NATIVE_UINT8));
    // the file in its story's directory, recorded in the manifest like any other
    fs::path const file_path = chl::storyArchiveDirectory(archiveDir, "chron", "story") / "10.1.1.0.vlen.h5";
    fs::create_directories(file_path.parent_path());
    {
        H5::H5File file(file_path.string(), H5F_ACC_TRUNC);
        H5::Group group = file.createGroup("story_chunks");
        hsize_t dims = 1;
        H5::DataSpace space(1, &dims);
        H5::DataSet dataset = file.createDataSet("/story_chunks/data.vlen_bytes", type, space);
        dataset.write(&record, type);
    }
    chl::ArchiveManifestWriter manifest(archiveDir.string(), "1");
    ASSERT_EQ(manifest.open(), chl::CL_SUCCESS);
    chl::ArchiveManifestRecord published;
    published.op = chl::ArchiveManifestRecord::Op::PUBLISH;
    published.chronicle = "chron";
    published.story = "story";
    published.file = file_path.lexically_relative(archiveDir).string();
    published.start = kWindowStart;
    published.end = kWindowEnd;
    published.events = 1;
    ASSERT_EQ(manifest.append(published), chl::CL_SUCCESS);

    readWindow();
    ASSERT_EQ(chunks.size(), 1u);
    ASSERT_EQ(chunks.front()->getEventCount(), 1);
    EXPECT_EQ(chunks.front()->begin()->second.clientId, 0x12345678u);
    EXPECT_EQ(chunks.front()->begin()->second.getRecord(), payload);
}

TEST_F(ArchiveClientId, ChunkWithOneEventWithFields)
{
    std::string const payloads[] = {"first", std::string("second\0record", 13), "third"};
    std::string const fields = encodeFields();
    chl::StoryChunk chunk("chron", "story", kStory, kWindowStart, kWindowEnd);
    for(uint32_t i = 0; i < 3; ++i)
    {
        chunk.insertEvent(chl::LogEvent(kStory, kWindowStart + 1 + i, 5 + i, i, payloads[i], i == 1 ? fields : ""));
    }
    std::string const file_name = chl::test::publishWindow(archiveDir, chunk);
    ASSERT_FALSE(file_name.empty());
    {
        H5::H5File file(file_name, H5F_ACC_RDONLY);
        H5::CompType const type = file.openDataSet("/story_chunks/data.vlen_bytes").getCompType();
        EXPECT_EQ(type.getNmembers(), 6);
        EXPECT_TRUE(type == archiveRecordType(false, true));
    }

    chl::HDF5ArchiveReadingAgent agent(archiveDir.string());
    ASSERT_EQ(agent.initialize(), chl::CL_SUCCESS);
    ASSERT_EQ(agent.readArchivedStory("chron", "story", kWindowStart, kWindowEnd, chunks), chl::CL_SUCCESS);
    ASSERT_EQ(chunks.size(), 1u);
    ASSERT_EQ(chunks.front()->getEventCount(), 3);
    uint32_t i = 0;
    for(auto const& entry: *chunks.front())
    {
        auto const& event = entry.second;
        EXPECT_EQ(event.getStoryId(), kStory);
        EXPECT_EQ(event.time(), kWindowStart + 1 + i);
        EXPECT_EQ(event.getClientId(), 5 + i);
        EXPECT_EQ(event.index(), i);
        EXPECT_EQ(event.getRecord(), payloads[i]);
        EXPECT_EQ(event.fieldsBlock, i == 1 ? fields : "");
        ++i;
    }
}

TEST_F(ArchiveClientId, ReaderTakesAllThreeLayouts)
{
    std::string const payloads[] = {"legacy", "plain", "with fields"};
    std::string const fields = encodeFields();
    constexpr chl::ClientId wide_id = 0x7F00000012345678ULL;
    LegacyEventRecord const legacy{kStory, kWindowStart + 1, 5, 0, archiveBytes(payloads[0])};
    EventRecordWithFields const plain{kStory, kWindowStart + NS + 1, wide_id, 1, archiveBytes(payloads[1]), {}};
    EventRecordWithFields const with_fields{kStory,
                                            kWindowStart + 2 * NS + 1,
                                            wide_id,
                                            2,
                                            archiveBytes(payloads[2]),
                                            archiveBytes(fields)};
    ASSERT_NO_FATAL_FAILURE(publishFile(kWindowStart, archiveRecordType(true), 1, &legacy));
    ASSERT_NO_FATAL_FAILURE(publishFile(kWindowStart + NS, archiveRecordType(false), 1, &plain));
    ASSERT_NO_FATAL_FAILURE(publishFile(kWindowStart + 2 * NS, archiveRecordType(false, true), 1, &with_fields));

    chl::HDF5ArchiveReadingAgent agent(archiveDir.string());
    ASSERT_EQ(agent.initialize(), chl::CL_SUCCESS);
    ASSERT_EQ(agent.readArchivedStory("chron", "story", kWindowStart, kWindowStart + 3 * NS, chunks), chl::CL_SUCCESS);
    ASSERT_EQ(chunks.size(), 3u);
    uint32_t i = 0;
    for(auto const* chunk: chunks)
    {
        ASSERT_EQ(chunk->getEventCount(), 1);
        auto const& event = chunk->begin()->second;
        EXPECT_EQ(event.time(), kWindowStart + i * NS + 1);
        EXPECT_EQ(event.getClientId(), i == 0 ? 5 : wide_id);
        EXPECT_EQ(event.index(), i);
        EXPECT_EQ(event.getRecord(), payloads[i]);
        EXPECT_EQ(event.fieldsBlock, i == 2 ? fields : "");
        ++i;
    }
}

TEST_F(ArchiveClientId, DamagedBlockIsAnUnreadableFile)
{
    std::string const payload = "record";
    std::string const fields = encodeFields();
    std::string const damaged = fields.substr(0, fields.size() - 1);
    ASSERT_NE(chl::checkFieldsBlock(damaged), chl::CL_SUCCESS);
    EventRecordWithFields const events[] = {
            {kStory, kWindowStart + 1, 5, 0, archiveBytes(payload), archiveBytes(fields)},
            {kStory, kWindowStart + 2, 5, 1, archiveBytes(payload), archiveBytes(fields)},
            {kStory, kWindowStart + 3, 5, 2, archiveBytes(payload), archiveBytes(damaged)},
            {kStory, kWindowStart + 4, 5, 3, archiveBytes(payload), archiveBytes(fields)}};
    ASSERT_NO_FATAL_FAILURE(publishFile(kWindowStart, archiveRecordType(false, true), 4, events));

    {
        SCOPED_TRACE("the damaged event is in the range");
        expectUnreadable(kWindowStart, kWindowEnd);
    }
    {
        SCOPED_TRACE("the damaged event is the first one past the range");
        expectUnreadable(kWindowStart, kWindowStart + 3);
    }
    {
        SCOPED_TRACE("the damaged event is the second one past the range");
        expectUnreadable(kWindowStart, kWindowStart + 2);
    }
    {
        SCOPED_TRACE("the damaged event is before the range");
        expectUnreadable(kWindowStart + 4, kWindowEnd);
    }
}

// HDF5 fails these reads after it has filled some of the records. It frees
// buffers of the piece it was converting and leaves their addresses in the
// records, so a reader that frees what the records point to crashes.
TEST_F(ArchiveClientId, PlainFileWithADamagedHeapBlock) { damageHeapBlock(3, false, false); }

TEST_F(ArchiveClientId, FileWithFieldsAndADamagedHeapBlock) { damageHeapBlock(3, true, false); }

// HDF5 converts 16384 records at a time. With the damage at the end of 40000
// events, the buffers of the first two pieces are still allocated when the
// read fails.
TEST_F(ArchiveClientId, PlainFileWithALateDamagedHeapBlock) { damageHeapBlock(40000, false, true); }

TEST_F(ArchiveClientId, FileWithFieldsAndALateDamagedHeapBlock) { damageHeapBlock(40000, true, true); }
