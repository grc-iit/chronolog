// Unit tests for the KeeperChunkRetentionStore retention cap
// (retention_cap_mb). The cap is an alarm, not a limit: when the grapher's
// persisted watermark W lags (an outage), retained chunks pile up past it, and
// the store must WARN once per crossing while keeping every chunk -- a sealed
// chunk that W does not cover yet may exist nowhere else.
//
// Separate from the main retention store test binary: the chrono logger is
// process-wide, its level is fixed by the first initialize(), and these tests
// need warnings on while the main test runs errors-only.

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include <chrono_monitor.h>
#include <StoryChunk.h>

#include <KeeperChunkRetentionStore.h>
#include <StoryChunkExtractionQueue.h>

namespace chl = chronolog;

namespace
{
constexpr chl::StoryId kStory = 7;
constexpr std::size_t kCapMb = 1;
// 4 events x 100 KB: ~400 KB per chunk as the store counts it, so the third
// retained chunk crosses a 1 MB cap
constexpr int kEventsPerChunk = 4;
constexpr std::size_t kPayloadBytes = 100 * 1000;
constexpr char kCapWarning[] = "exceeds retention_cap_mb";

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::warn, "retention_cap_test_logger");
        done = true;
    }
}

// chunk i spans [i*100, (i+1)*100)
chl::StoryChunk*
makeLargeChunk(int i, std::string const& record = std::string(kPayloadBytes, 'x'), std::string const& fields_block = {})
{
    uint64_t const start = 100 * (uint64_t)i;
    auto* chunk = new chl::StoryChunk("chron", "story", kStory, start, start + 100, 64);
    for(int e = 0; e < kEventsPerChunk; e++)
    {
        chunk->insertEvent(chl::LogEvent(kStory, start + (uint64_t)e, 1, (chl::chrono_index)e, record, fields_block));
    }
    return chunk;
}

// Drain every stashed chunk as acked by the grapher: shipped, W not reported.
void shipAll(chl::StoryChunkExtractionQueue& q, chl::KeeperChunkRetentionStore& store)
{
    while(chl::StoryChunk* chunk = q.ejectStoryChunk()) { store.markShipped(chunk); }
}

std::size_t countOccurrences(std::string const& text, std::string const& needle)
{
    std::size_t count = 0;
    for(auto pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size()))
    {
        count++;
    }
    return count;
}
} // namespace

TEST(KeeperChunkRetentionCap, ExceededCapRetainsEveryChunk)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    // tail capacity 0: the tail releases at ingest, so only W holds the chunks
    chl::KeeperChunkRetentionStore store(q, 0, kCapMb);
    for(int i = 0; i < 4; i++) { store.ingestSealedChunk(kStory, makeLargeChunk(i)); }

    // the grapher acked every chunk, but its W never arrived
    shipAll(q, store);
    EXPECT_EQ(store.retainedChunkCount(kStory), 4u);

    auto response = store.fetchRange(kStory, 0, UINT64_MAX, 1000);
    EXPECT_EQ(response.events.size(), 4u * kEventsPerChunk);
    EXPECT_EQ(response.hot_floor, 0u);
    EXPECT_FALSE(response.truncated);
}

TEST(KeeperChunkRetentionCap, WarnsOncePerCrossing)
{
    ensureLogger();
    chl::StoryChunkExtractionQueue q;
    chl::KeeperChunkRetentionStore store(q, 0, kCapMb);

    // crosses at the third chunk, stays above at the fourth
    testing::internal::CaptureStdout();
    for(int i = 0; i < 4; i++) { store.ingestSealedChunk(kStory, makeLargeChunk(i)); }
    std::string const first_crossing = testing::internal::GetCapturedStdout();
    EXPECT_EQ(countOccurrences(first_crossing, kCapWarning), 1u);

    // W catches up and frees everything: back under the cap
    shipAll(q, store);
    store.confirmPersisted(kStory, 400);
    ASSERT_EQ(store.retainedChunkCount(kStory), 0u);

    // a new outage crosses again at the third chunk and warns again
    testing::internal::CaptureStdout();
    for(int i = 4; i < 7; i++) { store.ingestSealedChunk(kStory, makeLargeChunk(i)); }
    std::string const second_crossing = testing::internal::GetCapturedStdout();
    EXPECT_EQ(countOccurrences(second_crossing, kCapWarning), 1u);
}

TEST(KeeperChunkRetentionCap, CountsFieldsBlockBytesTowardCap)
{
    ensureLogger();
    constexpr std::size_t block_bytes = 60 * 1024;
    const std::string record(10, 'r');
    chl::EventFields fields{"", "", {{"payload", ""}}, {}};
    fields.attributes.at("payload").resize(block_bytes - chl::encodeEventFields(fields).size(), 'x');
    const std::string block = chl::encodeEventFields(fields);
    ASSERT_EQ(block.size(), block_bytes);
    const std::string large_record(record.size() + block.size(), 'r');

    chl::StoryChunkExtractionQueue plain_queue, fields_queue;
    chl::KeeperChunkRetentionStore plain_store(plain_queue, 0, kCapMb), fields_store(fields_queue, 0, kCapMb);
    for(int i = 0; i < 6; ++i)
    {
        SCOPED_TRACE(i);
        testing::internal::CaptureStdout();
        plain_store.ingestSealedChunk(kStory, makeLargeChunk(i, large_record));
        const std::string plain_log = testing::internal::GetCapturedStdout();
        testing::internal::CaptureStdout();
        fields_store.ingestSealedChunk(kStory, makeLargeChunk(i, record, block));
        const std::string fields_log = testing::internal::GetCapturedStdout();
        EXPECT_EQ(fields_store.retainedByteCount(), plain_store.retainedByteCount());
        EXPECT_EQ(countOccurrences(plain_log, kCapWarning), i == 4 ? 1u : 0u);
        EXPECT_EQ(countOccurrences(fields_log, kCapWarning), i == 4 ? 1u : 0u);
    }
    shipAll(plain_queue, plain_store);
    shipAll(fields_queue, fields_store);
}
