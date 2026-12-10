// The keeper's durable write path: the order of its checks, that nothing is
// ingested unless the WAL took the event, and the pipeline a durable write
// starts for a story the keeper does not record yet.
//
// The WAL is a fake DurableLog that records its calls; the keeper data path
// runs in-process (no daemons, no network), as in
// chrono_keeper_wal_replay_test.cpp.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <abt.h>
#include <thallium.hpp>
#include <thallium/serialization/stl/string.hpp>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>

#include <AdmissionWindow.h>
#include <ChunkReceipt.h>
#include <IngestionQueue.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperDataStore.h>
#include <KeeperDurableWriter.h>
#include <KeeperRecordingService.h>
#include <KeeperWal.h>
#include <StoryChunk.h>
#include <StoryChunkExtractionQueue.h>
#include <StoryIdOf.h>
#include <StoryIngestionHandle.h>
#include <WalObserver.h>

namespace chl = chronolog;
namespace tl = thallium;

namespace
{
void ensureLogger() // and Argobots
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_writer_test_logger");
        // the data store logs Argobots thread ids. Never finalized, so margo
        // leaves Argobots alone at engine finalize.
        ABT_init(0, nullptr);
        done = true;
    }
}

constexpr uint32_t kChunkDurationSecs = 30;
constexpr std::size_t kTailCapacity = 1024;
constexpr uint64_t kNoCap = UINT64_MAX;
constexpr uint64_t kSecond = 1000000000ull;
constexpr uint64_t kLateNs = 5 * kSecond;
constexpr uint64_t kEarlyNs = 30 * kSecond;
// the id the visor gives ("chron", "story"); the writer refuses any other
chl::StoryId const kStory = chl::storyIdOf("chron", "story");

uint64_t now()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
}

// The keeper's data store and the queues it works on, with no services. Live
// tail reads are on so an event a pipeline collected is visible before its
// chunk seals. The acceptance window is 0 so the pipelines a test leaves
// behind retire at once when the Keeper goes away.
struct Keeper
{
    explicit Keeper(uint32_t acceptance_window_secs = 0)
        : data_store(ingestion_queue,
                     extraction_queue,
                     retention_store,
                     /*max_chunk_size=*/4096,
                     /*story_chunk_duration_secs=*/kChunkDurationSecs,
                     acceptance_window_secs,
                     /*inactive_pipeline_delay_secs=*/300)
    {}

    // The keeper's shutdown puts every pipeline on the waiting-for-exit list
    // and its collection threads retire them, which deletes them. No
    // collection thread runs here, so retire them the way one would.
    ~Keeper()
    {
        data_store.shutdownDataCollection();
        data_store.retireDecayedPipelines();
    }

    // the template's window on the system clock: every event a test stamps
    // with now() is admitted
    chl::AdmissionWindow window{chl::IngestWindowMode::Reject, kLateNs, kEarlyNs};
    chl::IngestionQueue ingestion_queue;
    chl::StoryChunkExtractionQueue extraction_queue;
    chl::KeeperChunkRetentionStore retention_store{extraction_queue, kTailCapacity, 0, /*live_tail_read=*/true};
    chl::KeeperDataStore data_store;

    // The events the keeper took in for the story: collected into its
    // pipeline, or waiting as orphans when it has none.
    std::size_t ingested(chl::StoryId story_id)
    {
        data_store.collectIngestedEvents();
        std::size_t count = retention_store.getTailSequences(story_id, kTailCapacity).size();
        if(ingestion_queue.orphanStoryIds().count(story_id) != 0)
        {
            count += ingestion_queue.extractOrphansForStory(story_id).size();
        }
        return count;
    }
};

chl::EventSequence identityOf(chl::LogEvent const& event)
{
    return chl::EventSequence{event.time(), event.getClientId(), event.index()};
}

chl::LogEvent makeEvent(uint32_t index, std::string const& record = "payload")
{
    return chl::LogEvent(kStory, now(), /*client=*/9, index, record);
}

// A DurableLog that answers as told and records every call, in order. Its
// claims behave as KeeperWal's: a claim of an identity another attempt holds
// waits for that attempt and returns its answer.
class FakeDurableLog: public chl::DurableLog
{
public:
    chl::WalAdmit admit() const override
    {
        record("admit");
        return admitAnswer;
    }

    bool isDurable(chl::StoryId story_id, chl::EventSequence const& identity) const
    {
        std::lock_guard<std::mutex> lock(mutex);
        return durable.count({story_id, identity}) != 0;
    }

    std::optional<int>
    claimDurable(chl::StoryId story_id, chl::EventSequence const& identity, chl::DurableClaim& claim) override
    {
        record("claim");
        if(lookupAnswer.has_value())
        {
            return lookupAnswer;
        }
        std::unique_lock<std::mutex> lock(mutex);
        if(durable.count({story_id, identity}) != 0)
        {
            return chl::CL_SUCCESS;
        }
        auto held = claims.find({story_id, identity});
        if(held != claims.end())
        {
            std::shared_ptr<Answer> const earlier = held->second;
            ++joined;
            changed.notify_all();
            changed.wait(lock, [&]() { return earlier->status.has_value(); });
            return *earlier->status;
        }
        auto answer = std::make_shared<Answer>();
        claims.emplace(std::make_pair(story_id, identity), answer);
        hold(claim, story_id, identity, answer);
        return std::nullopt;
    }

    int appendClaimed(chl::ChronicleName const& chronicle,
                      chl::StoryName const& story,
                      chl::LogEvent const& event,
                      chl::DurableClaim& claim) override
    {
        record("append");
        if(beforeAppend)
        {
            // the claim is still held: the record is not in the WAL yet
            beforeAppend();
        }
        std::shared_ptr<Answer> const answer =
                std::static_pointer_cast<Answer>(take(claim, event.getStoryId(), identityOf(event)));
        EXPECT_NE(answer, nullptr);
        if(onAppend)
        {
            onAppend();
        }
        std::lock_guard<std::mutex> lock(mutex);
        appended.push_back({chronicle, story});
        if(appendAnswer == chl::CL_SUCCESS)
        {
            durable.insert({event.getStoryId(), identityOf(event)});
        }
        claims.erase({event.getStoryId(), identityOf(event)});
        if(answer)
        {
            answer->status = appendAnswer;
        }
        changed.notify_all();
        return appendAnswer;
    }

    // The attempts that joined a claim, waiting or answered.
    std::size_t joinedCount() const
    {
        std::lock_guard<std::mutex> lock(mutex);
        return joined;
    }

    std::vector<std::string> callList() const
    {
        std::lock_guard<std::mutex> lock(mutex);
        return calls;
    }

    chl::WalAdmit admitAnswer = chl::WalAdmit::Ok;
    // when set, claimDurable returns it for every identity: the result of an
    // earlier attempt the request waited for
    std::optional<int> lookupAnswer;
    int appendAnswer = chl::CL_SUCCESS;
    std::function<void()> beforeAppend;
    std::function<void()> onAppend;

    std::set<std::pair<chl::StoryId, chl::EventSequence>> durable;
    mutable std::vector<std::string> calls;
    std::vector<std::pair<chl::ChronicleName, chl::StoryName>> appended;
    // the status of every claim released without an append, in order
    std::vector<int> released;

private:
    struct Answer
    {
        std::optional<int> status;
    };

    void releaseClaim(chl::StoryId story_id,
                      chl::EventSequence const& identity,
                      std::shared_ptr<void> token,
                      int status) noexcept override
    {
        record("release");
        std::lock_guard<std::mutex> lock(mutex);
        claims.erase({story_id, identity});
        std::static_pointer_cast<Answer>(token)->status = status;
        released.push_back(status);
        changed.notify_all();
    }

    void record(char const* call) const
    {
        std::lock_guard<std::mutex> lock(mutex);
        calls.push_back(call);
    }

    mutable std::mutex mutex;
    std::condition_variable changed;
    std::map<std::pair<chl::StoryId, chl::EventSequence>, std::shared_ptr<Answer>> claims;
    std::size_t joined = 0;
};

// Records the chunks the retention store discards for a destroyed story.
class DiscardObserver: public chl::WalObserver
{
public:
    void chunkWritten(chl::StoryId, chl::StoryChunk const&) override {}
    void chunkDiscarded(chl::StoryId story_id, chl::StoryChunk const&) override { discarded.push_back(story_id); }
    void eventDiscarded(chl::StoryId, chl::EventSequence const&) override {}
    void storyDropped(chl::StoryId) override {}

    std::vector<chl::StoryId> discarded;
};

chl::StoryChunk* sealedChunk(chl::StoryId story_id, uint64_t start)
{
    auto* chunk = new chl::StoryChunk("chron", "story", story_id, start, start + 1000);
    chunk->insertEvent(chl::LogEvent(story_id, start, /*client=*/3, /*index=*/0, "sealed"));
    return chunk;
}
} // namespace

TEST(KeeperDurableWriter, WalOffIsUnavailable)
{
    ensureLogger();
    Keeper keeper;
    chl::KeeperDurableWriter writer(nullptr,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// A retry of an event the WAL already holds is answered from the WAL before
// any other check, so a full or failed WAL does not refuse an event that is on
// disk, and the event is not taken in again. The WAL holds the event from an
// earlier attempt and the story has no pipeline, so an ingest here would show
// as an orphan.
TEST(KeeperDurableWriter, LookupPrecedesEveryOtherCheck)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    chl::LogEvent const event = makeEvent(0);
    wal.durable.insert({kStory, identityOf(event)});

    for(chl::WalAdmit answer: {chl::WalAdmit::Full, chl::WalAdmit::Unavailable})
    {
        wal.admitAnswer = answer;
        wal.calls.clear();
        EXPECT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);
        EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim"}));
    }

    // the same for a cap the retained data exceeds
    keeper.retention_store.ingestSealedChunk(77, sealedChunk(77, 1000));
    chl::KeeperDurableWriter capped(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    0);
    wal.calls.clear();
    EXPECT_EQ(capped.write("chron", "story", event), chl::CL_SUCCESS);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim"}));

    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// An earlier attempt with the same identity failed while this request waited
// for it: its answer is this request's answer, and nothing is admitted,
// appended or ingested.
TEST(KeeperDurableWriter, FailedEarlierAttemptIsReturned)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    wal.lookupAnswer = chl::CL_ERR_DURABILITY_UNAVAILABLE;
    EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim"}));
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// Today the pipeline drops an empty record after answering, which would be a
// false durable answer; the lookup still comes first, and the claim it took
// is released with the refusal.
TEST(KeeperDurableWriter, EmptyRecordIsRefusedAfterTheLookup)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    EXPECT_EQ(writer.write("chron", "story", makeEvent(0, "")), chl::CL_ERR_INVALID_ARG);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "release"}));
    EXPECT_EQ(wal.released, (std::vector<int>{chl::CL_ERR_INVALID_ARG}));
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// The WAL's N record keeps the names and recovery recomputes the id from them,
// so an event whose id is not the names' would be acknowledged under one id
// and recovered under another. It is refused before the lookup, and a retry
// of a stored event with the right id is still answered from the WAL.
TEST(KeeperDurableWriter, StoryIdThatIsNotTheNamesIsRefused)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    chl::StoryId const other = chl::storyIdOf("chron", "other");
    ASSERT_NE(other, kStory);
    chl::LogEvent const mismatched(other, now(), /*client=*/9, /*index=*/0, "payload");
    EXPECT_EQ(writer.write("chron", "story", mismatched), chl::CL_ERR_INVALID_ARG);
    // the same names and id, with the names swapped between the two arguments
    EXPECT_EQ(writer.write("story", "chron", makeEvent(1)), chl::CL_ERR_INVALID_ARG);
    EXPECT_TRUE(wal.calls.empty());
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(other), 0u);
    EXPECT_EQ(keeper.ingested(kStory), 0u);

    chl::LogEvent const event = makeEvent(2);
    ASSERT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "admit", "append"}));

    wal.calls.clear();
    EXPECT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim"}));
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

TEST(KeeperDurableWriter, FullAndCapAreFullAndNothingIngested)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    wal.admitAnswer = chl::WalAdmit::Full;
    EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_ERR_DURABILITY_FULL);
    wal.admitAnswer = chl::WalAdmit::Unavailable;
    EXPECT_EQ(writer.write("chron", "story", makeEvent(1)), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);

    // the retention store holds more than the cap: full, though the WAL admits
    wal.admitAnswer = chl::WalAdmit::Ok;
    keeper.retention_store.ingestSealedChunk(77, sealedChunk(77, 1000));
    uint64_t const retained = keeper.retention_store.retainedByteCount();
    ASSERT_GT(retained, 0u);
    chl::KeeperDurableWriter capped(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    retained - 1);
    EXPECT_EQ(capped.write("chron", "story", makeEvent(2)), chl::CL_ERR_DURABILITY_FULL);
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);

    // at the cap the write goes through
    chl::KeeperDurableWriter at_cap(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    retained);
    EXPECT_EQ(at_cap.write("chron", "story", makeEvent(3)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

// Over the cap the writer refuses until the unconfirmed bytes are down to
// three quarters of it, not just under it, so the answer does not flip on
// every chunk at the limit.
TEST(KeeperDurableWriter, OverTheCapRefusesUntilThreeQuartersOfIt)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::vector<chl::StoryId> const stories{71, 72, 73, 74};
    for(chl::StoryId story: stories) { keeper.retention_store.ingestSealedChunk(story, sealedChunk(story, 1000)); }
    std::size_t const four = keeper.retention_store.unconfirmedByteCount();
    ASSERT_GT(four, 0u);
    ASSERT_EQ(four % 4, 0u);
    std::size_t const one = four / 4;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    four - 1);

    EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_ERR_DURABILITY_FULL);

    // three chunks: under the cap, but above three quarters of it
    keeper.retention_store.applyReport(71, chl::StoryWatermarkReport{chl::kStoryDroppedWatermark, 0, 0, {}});
    ASSERT_EQ(keeper.retention_store.unconfirmedByteCount(), 3 * one);
    ASSERT_GT(3 * one, (four - 1) / 4 * 3);
    EXPECT_EQ(writer.write("chron", "story", makeEvent(1)), chl::CL_ERR_DURABILITY_FULL);
    EXPECT_TRUE(wal.appended.empty());

    // two chunks: admitted again
    keeper.retention_store.applyReport(72, chl::StoryWatermarkReport{chl::kStoryDroppedWatermark, 0, 0, {}});
    ASSERT_EQ(keeper.retention_store.unconfirmedByteCount(), 2 * one);
    EXPECT_EQ(writer.write("chron", "story", makeEvent(2)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended.size(), 1u);
}

TEST(KeeperDurableWriter, FailedAppendIsNotIngested)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    // -21: the WAL could not erase the failed group, so the event may be on
    // disk, but it was not synced and is not ingested either
    for(int answer: {chl::CL_ERR_DURABILITY_UNAVAILABLE, chl::CL_ERR_INVALID_ARG, chl::CL_ERR_DURABILITY_UNKNOWN})
    {
        wal.appendAnswer = answer;
        EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), answer);
    }
    EXPECT_EQ(wal.appended.size(), 3u);
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// No visor start for the story has reached this keeper (it restarted while
// the client held the story): the durable write starts the pipeline, so the
// event is collected into it instead of waiting as an orphan.
TEST(KeeperDurableWriter, UnknownStoryGetsAPipeline)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    chl::LogEvent const event = makeEvent(0);
    ASSERT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended, (std::vector<std::pair<chl::ChronicleName, chl::StoryName>>{{"chron", "story"}}));

    EXPECT_TRUE(keeper.ingestion_queue.orphanStoryIds().empty());
    keeper.data_store.collectIngestedEvents();
    EXPECT_EQ(keeper.retention_store.getTailSequences(kStory, kTailCapacity),
              (std::vector<chl::EventSequence>{identityOf(event)}));

    // a second write uses the same pipeline; a visor start that arrives later
    // finds it too
    ASSERT_EQ(writer.write("chron", "story", makeEvent(1)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.data_store.startStoryRecording("chron", "story", kStory, now()), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.ingested(kStory), 2u);
}

// Nothing on the keeper stops a story whose pipeline a durable write started,
// so it decays as a stopped story's does: it retires an acceptance window
// later (0 here), unless a visor start takes it over first.
TEST(KeeperDurableWriter, DurablePipelineRetiresUnlessAStartKeepsIt)
{
    ensureLogger();
    chl::StoryId const kKept = kStory + 1;
    Keeper keeper(/*acceptance_window_secs=*/0);

    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "story", kStory), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "kept", kKept), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.startStoryRecording("chron", "kept", kKept, now()), chl::CL_SUCCESS);
    keeper.data_store.retireDecayedPipelines();

    // the retired story has no ingestion handle, so its next event is an
    // orphan; the kept story's goes into its pipeline
    keeper.ingestion_queue.ingestLogEvent(makeEvent(0));
    keeper.ingestion_queue.ingestLogEvent(chl::LogEvent(kKept, now(), /*client=*/9, 0, "payload"));
    EXPECT_EQ(keeper.ingestion_queue.orphanStoryIds(), (std::unordered_set<chl::StoryId>{kStory}));

    // a durable write for the retired story starts a new pipeline, which takes
    // the orphan in at the next collection
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);
    ASSERT_EQ(writer.write("chron", "story", makeEvent(1)), chl::CL_SUCCESS);
    EXPECT_EQ(keeper.ingested(kStory), 2u);
    EXPECT_EQ(keeper.ingested(kKept), 1u);
}

// ensureStoryPipeline leaves a pipeline that exists as it is: a stop that put
// it on the waiting-for-exit list still retires it (here at once, with a zero
// acceptance window), and a pipeline a visor start owns is not put on that
// list.
TEST(KeeperDurableWriter, EnsureStoryPipelineLeavesAnExistingPipelineAlone)
{
    ensureLogger();
    chl::StoryId const kStopped = kStory;
    chl::StoryId const kRecorded = kStory + 1;
    Keeper keeper(/*acceptance_window_secs=*/0);

    ASSERT_EQ(keeper.data_store.startStoryRecording("chron", "stopped", kStopped, now()), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.stopStoryRecording(kStopped), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "stopped", kStopped), chl::CL_SUCCESS);

    ASSERT_EQ(keeper.data_store.startStoryRecording("chron", "recorded", kRecorded, now()), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "recorded", kRecorded), chl::CL_SUCCESS);

    keeper.data_store.retireDecayedPipelines();

    // the stopped story's pipeline is gone, so its next event is an orphan;
    // the recorded story's event reaches its pipeline
    keeper.ingestion_queue.ingestLogEvent(chl::LogEvent(kStopped, now(), /*client=*/9, 0, "payload"));
    keeper.ingestion_queue.ingestLogEvent(chl::LogEvent(kRecorded, now(), /*client=*/9, 0, "payload"));
    EXPECT_EQ(keeper.ingestion_queue.orphanStoryIds(), (std::unordered_set<chl::StoryId>{kStopped}));
    EXPECT_EQ(keeper.ingested(kRecorded), 1u);
}

// Once data collection shuts down its threads may have exited, and nothing
// would collect, seal or retire a pipeline started after that: its event
// would stay pending in the WAL. A durable write already admitted when the
// keeper began to stop, for a story with no pipeline, is refused with nothing
// stored, so the client can send it to a keeper that is running.
TEST(KeeperDurableWriter, NoPipelineStartsAfterDataCollectionShutsDown)
{
    ensureLogger();
    Keeper keeper(/*acceptance_window_secs=*/0);
    keeper.data_store.shutdownDataCollection();

    EXPECT_NE(keeper.data_store.ensureStoryPipeline("chron", "story", kStory), chl::CL_SUCCESS);

    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);
    EXPECT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_FALSE(keeper.ingestion_queue.hasStoryIngestionHandle(kStory));
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// The writer asks the ingestion queue, not the data store, whether the story
// has a pipeline, so a durable write for a recorded story never waits on the
// data store's mutex, which the collector holds for a whole tick. Here the
// story has an ingestion handle and no pipeline: the write must not start one.
// If it did, that pipeline would retire at once (zero acceptance window) and
// take the handle out of the ingestion queue with it.
TEST(KeeperDurableWriter, StoryWithAnIngestionHandleSkipsTheDataStore)
{
    ensureLogger();
    Keeper keeper(/*acceptance_window_secs=*/0);
    std::mutex handle_mutex;
    chl::EventDeque active;
    chl::EventDeque passive;
    chl::StoryIngestionHandle handle(handle_mutex, &active, &passive);
    keeper.ingestion_queue.addStoryIngestionHandle(kStory, &handle);

    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);
    ASSERT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_SUCCESS);
    EXPECT_EQ(active.size(), 1u);

    keeper.data_store.retireDecayedPipelines();
    keeper.ingestion_queue.ingestLogEvent(makeEvent(1));
    EXPECT_TRUE(keeper.ingestion_queue.orphanStoryIds().empty());
    EXPECT_EQ(active.size(), 2u);

    keeper.ingestion_queue.removeIngestionHandle(kStory);
}

// A stale writer must not undo a destroy: the pipeline a durable write starts
// leaves the retention store's drop mark, so a chunk of the destroyed story
// that seals afterwards is still discarded (and its WAL records released).
// A visor start, by contrast, clears it.
TEST(KeeperDurableWriter, EnsureStoryPipelineKeepsTheDropMark)
{
    ensureLogger();
    Keeper keeper;
    DiscardObserver observer;
    keeper.retention_store.setWalObserver(&observer);

    keeper.data_store.applyWatermarkReport(kStory, chl::kStoryDroppedWatermark);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "story", kStory), chl::CL_SUCCESS);
    keeper.retention_store.ingestSealedChunk(kStory, sealedChunk(kStory, 1000));
    EXPECT_EQ(observer.discarded, (std::vector<chl::StoryId>{kStory}));
    EXPECT_EQ(keeper.retention_store.retainedChunkCount(kStory), 0u);

    // through the writer as well
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);
    ASSERT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_SUCCESS);
    keeper.retention_store.ingestSealedChunk(kStory, sealedChunk(kStory, 2000));
    EXPECT_EQ(observer.discarded, (std::vector<chl::StoryId>{kStory, kStory}));
    EXPECT_EQ(keeper.retention_store.retainedChunkCount(kStory), 0u);

    // startStoryRecording means the id is in use again
    ASSERT_EQ(keeper.data_store.startStoryRecording("chron", "story", kStory, now()), chl::CL_SUCCESS);
    keeper.retention_store.ingestSealedChunk(kStory, sealedChunk(kStory, 3000));
    EXPECT_EQ(observer.discarded.size(), 2u);
    EXPECT_EQ(keeper.retention_store.retainedChunkCount(kStory), 1u);

    keeper.retention_store.setWalObserver(nullptr);
}

// record_event_durable is defined on the recording service whether the WAL is
// on or off, so a client of a keeper without a WAL gets UNAVAILABLE instead of
// "not registered". Over ofi+sockets on 127.0.0.1.
TEST(KeeperDurableWriter, RecordEventDurableAnswersWithTheWalOff)
{
    ensureLogger();
    constexpr uint16_t kProvider = 31;
    Keeper keeper;
    chl::KeeperDurableWriter writer(nullptr,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);
    chl::AdmissionWindow window(chl::IngestWindowMode::Off, 0, 0);
    tl::engine keeper_engine("ofi+sockets://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    tl::engine client_engine("ofi+sockets://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    chl::KeeperRecordingService::CreateKeeperRecordingService(
            keeper_engine,
            kProvider,
            keeper.ingestion_queue,
            keeper.retention_store,
            window,
            [&writer](chl::ChronicleName const& chronicle, chl::StoryName const& story, chl::LogEvent const& event)
            { return writer.write(chronicle, story, event); });

    {
        tl::remote_procedure record_event_durable = client_engine.define("record_event_durable");
        tl::provider_handle keeper_handle(client_engine.lookup(keeper_engine.self()), kProvider);
        chl::ChronicleName const chronicle = "chron";
        chl::StoryName const story = "story";
        int const answer = record_event_durable.on(keeper_handle)(chronicle, story, makeEvent(0));
        EXPECT_EQ(answer, chl::CL_ERR_DURABILITY_UNAVAILABLE);
    }
    EXPECT_EQ(keeper.ingested(kStory), 0u);

    client_engine.finalize();
    // deletes the recording service before the writer and the stores it uses
    keeper_engine.finalize();
}

// A pipeline a durable write started (the visor's start never reached this
// keeper) is kept while events keep reaching it: each retirement pass moves
// its exit an acceptance window past the last event, instead of retiring it,
// and dropping its tail, every window. Once the events stop it retires.
TEST(KeeperDurableWriter, DurablePipelineStaysWhileEventsKeepArriving)
{
    ensureLogger();
    Keeper keeper(/*acceptance_window_secs=*/1);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "story", kStory), chl::CL_SUCCESS);
    for(uint32_t i = 0; i < 3; ++i)
    {
        keeper.ingestion_queue.ingestLogEvent(makeEvent(i));
        keeper.data_store.collectIngestedEvents();
        std::this_thread::sleep_for(std::chrono::milliseconds(600));
        keeper.data_store.retireDecayedPipelines();
        // 0.6 s after the last event, more than a window after the start
        EXPECT_TRUE(keeper.ingestion_queue.hasStoryIngestionHandle(kStory)) << "pass " << i;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    keeper.data_store.retireDecayedPipelines();
    EXPECT_FALSE(keeper.ingestion_queue.hasStoryIngestionHandle(kStory));
}

// A visor stop hands the pipeline back to the normal decay: it retires an
// acceptance window after the stop even while events keep arriving.
TEST(KeeperDurableWriter, StoppedStoryRetiresWhileEventsKeepArriving)
{
    ensureLogger();
    Keeper keeper(/*acceptance_window_secs=*/1);
    ASSERT_EQ(keeper.data_store.ensureStoryPipeline("chron", "story", kStory), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.startStoryRecording("chron", "story", kStory, now()), chl::CL_SUCCESS);
    ASSERT_EQ(keeper.data_store.stopStoryRecording(kStory), chl::CL_SUCCESS);
    for(uint32_t i = 0; i < 3; ++i)
    {
        keeper.ingestion_queue.ingestLogEvent(makeEvent(i));
        keeper.data_store.collectIngestedEvents();
        std::this_thread::sleep_for(std::chrono::milliseconds(400));
    }
    keeper.data_store.retireDecayedPipelines();
    EXPECT_FALSE(keeper.ingestion_queue.hasStoryIngestionHandle(kStory));
}

TEST(KeeperDurableWriter, IngestHappensAfterAppendReturns)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    keeper.window,
                                    kNoCap);

    std::optional<std::size_t> ingested_during_append;
    wal.onAppend = [&]() { ingested_during_append = keeper.ingested(kStory); };

    ASSERT_EQ(writer.write("chron", "story", makeEvent(0)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "admit", "append"}));
    ASSERT_TRUE(ingested_during_append.has_value());
    EXPECT_EQ(*ingested_during_append, 0u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

// The admission window. The tests below run it on a clock they set, which
// starts at the time the test starts, so the pipeline a write starts (at the
// system clock) holds the events without prepending chunks for years.
namespace
{
uint64_t const kClockStart = now();

chl::LogEvent eventAt(uint64_t time, uint32_t index = 0)
{
    return chl::LogEvent(kStory, time, /*client=*/9, index, "payload");
}

// Opens once; wait() returns at once after that.
class Gate
{
public:
    void open()
    {
        std::lock_guard<std::mutex> lock(mutex);
        opened = true;
        changed.notify_all();
    }
    void wait()
    {
        std::unique_lock<std::mutex> lock(mutex);
        changed.wait(lock, [this]() { return opened; });
    }

private:
    std::mutex mutex;
    std::condition_variable changed;
    bool opened = false;
};

bool waitUntil(std::function<bool()> const& done)
{
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!done())
    {
        if(std::chrono::steady_clock::now() > deadline)
        {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}
} // namespace

// A new event below the floor is refused before admit(): the WAL gets no
// append, the claim the lookup took is released with the refusal, and nothing
// is ingested. The claim does not outlive the refusal: the same event sent
// again is checked again, not left waiting. An event at the floor is admitted.
TEST(KeeperDurableWriter, LateEventIsRefusedAndNothingAppended)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    chl::LogEvent const late = eventAt(kClockStart - kLateNs - 1);
    EXPECT_EQ(writer.write("chron", "story", late), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(writer.write("chron", "story", late), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "admit", "release", "claim", "admit", "release"}));
    EXPECT_EQ(wal.released, (std::vector<int>{chl::CL_ERR_EVENT_TOO_LATE, chl::CL_ERR_EVENT_TOO_LATE}));
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_FALSE(wal.isDurable(kStory, identityOf(late)));
    EXPECT_EQ(keeper.ingested(kStory), 0u);
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 2u);
    EXPECT_EQ(window.lowestRegistered(), UINT64_MAX);

    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart - kLateNs, 1)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

TEST(KeeperDurableWriter, EarlyEventIsRefusedAndNothingAppended)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart + kEarlyNs + 1)), chl::CL_ERR_EVENT_TOO_EARLY);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "admit", "release"}));
    EXPECT_EQ(wal.released, (std::vector<int>{chl::CL_ERR_EVENT_TOO_EARLY}));
    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_early, 1u);

    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart + kEarlyNs, 1)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

// A retry of a stored event is answered from the WAL whatever its age: here
// the floor has passed the event's time, and the retry still gets CL_SUCCESS
// without reaching the window, and the keeper holds one copy. A new event at
// the same time is refused.
TEST(KeeperDurableWriter, RetryOfAStoredEventBelowTheFloorGetsItsStoredAnswer)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    // Counts every read of the window's clock. Nothing else reads it: only
    // AdmissionWindow::check() and raiseToClock() do, and this writer's data
    // store has no window.
    std::atomic<unsigned> clockReads{0};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject,
                                kLateNs,
                                kEarlyNs,
                                [&clock, &clockReads]()
                                {
                                    ++clockReads;
                                    return clock.load();
                                });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    chl::LogEvent const event = eventAt(kClockStart);
    ASSERT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);

    clock = kClockStart + 100 * kSecond;
    ASSERT_GT(window.raiseToClock(), event.time());
    wal.calls.clear();
    unsigned const reads_before_retry = clockReads.load();
    EXPECT_EQ(writer.write("chron", "story", event), chl::CL_SUCCESS);
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim"}));
    EXPECT_EQ(clockReads.load(), reads_before_retry); // the retry never called check()
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 0u);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);

    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart, 1)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(wal.appended.size(), 1u);
}

// An admitted write keeps its registration through the WAL append and sync
// and until the event is queued, so a seal pass cannot pass the event's time
// meanwhile. The story's ingestion handle is locked by the test, so the
// writer stops inside the enqueue; the registration is still there, at the
// floor the check saw, and goes once the event is queued.
TEST(KeeperDurableWriter, RegistrationIsHeldThroughTheAppendUntilTheEventIsQueued)
{
    ensureLogger();
    Keeper keeper;
    std::mutex handle_mutex;
    chl::EventDeque active;
    chl::EventDeque passive;
    chl::StoryIngestionHandle handle(handle_mutex, &active, &passive);
    keeper.ingestion_queue.addStoryIngestionHandle(kStory, &handle);

    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);
    uint64_t const floor = window.floor();

    std::atomic<uint64_t> registered_during_append{0};
    std::atomic<bool> appended{false};
    wal.onAppend = [&]()
    {
        registered_during_append = window.lowestRegistered();
        appended = true;
    };

    std::atomic<int> status{1};
    std::atomic<bool> done{false};
    std::thread attempt;
    {
        std::lock_guard<std::mutex> hold_the_enqueue(handle_mutex);
        attempt = std::thread(
                [&]()
                {
                    status = writer.write("chron", "story", eventAt(kClockStart));
                    done = true;
                });
        EXPECT_TRUE(waitUntil([&]() { return appended.load(); }));
        // the writer is past the append and waits for the handle's mutex
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        EXPECT_FALSE(done.load());
        EXPECT_TRUE(active.empty());
        EXPECT_EQ(window.lowestRegistered(), floor);
    }
    attempt.join();
    EXPECT_EQ(status.load(), chl::CL_SUCCESS);
    EXPECT_EQ(registered_during_append.load(), floor);
    EXPECT_EQ(active.size(), 1u);
    EXPECT_EQ(window.lowestRegistered(), UINT64_MAX);

    keeper.ingestion_queue.removeIngestionHandle(kStory);
}

// A retry racing its first attempt. The first attempt passed the window and
// is held before the WAL has its record (here on its way into it); the floor then
// passes the event's time. A retry arriving now must not be refused as too
// late while the first attempt goes on to store the event: it joins the first
// attempt's claim, never reaches the window, and gets its answer. One copy is
// appended and ingested.
TEST(KeeperDurableWriter, RetryJoinsAnAttemptHeldBetweenItsCheckAndItsAppend)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    // Counts every read of the window's clock. Nothing else reads it: only
    // AdmissionWindow::check() and raiseToClock() do, and this writer's data
    // store has no window.
    std::atomic<unsigned> clockReads{0};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject,
                                kLateNs,
                                kEarlyNs,
                                [&clock, &clockReads]()
                                {
                                    ++clockReads;
                                    return clock.load();
                                });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    Gate in_append;
    Gate leave_append;
    wal.beforeAppend = [&]()
    {
        in_append.open();
        leave_append.wait();
    };

    chl::LogEvent const event = eventAt(kClockStart - 3 * kSecond);
    std::atomic<int> first{1};
    std::atomic<int> retry{1};
    std::atomic<bool> retry_done{false};
    std::thread first_attempt([&]() { first = writer.write("chron", "story", event); });
    in_append.wait();

    clock = kClockStart + 100 * kSecond;
    EXPECT_GT(window.raiseToClock(), event.time());
    unsigned const reads_before_retry = clockReads.load();
    std::thread retry_attempt(
            [&]()
            {
                retry = writer.write("chron", "story", event);
                retry_done = true;
            });
    // not ASSERT: the threads must still be joined
    EXPECT_TRUE(waitUntil([&]() { return wal.joinedCount() == 1; }));
    EXPECT_FALSE(retry_done.load());
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 0u);

    leave_append.open();
    first_attempt.join();
    retry_attempt.join();
    EXPECT_EQ(first.load(), chl::CL_SUCCESS);
    EXPECT_EQ(retry.load(), chl::CL_SUCCESS);
    EXPECT_EQ(wal.callList(), (std::vector<std::string>{"claim", "admit", "append", "claim"}));
    EXPECT_EQ(clockReads.load(), reads_before_retry); // the joined retry never called check()
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 0u);
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).admitted, 1u);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 1u);
}

// The same, with the held first attempt failing in the WAL after its check:
// the retry that joined gets the same answer, nothing is stored, and the
// identity is free again, so a later attempt is checked on its own, now
// against the raised floor, instead of waiting for a claim nobody holds.
TEST(KeeperDurableWriter, RetryJoinedToAFailedAttemptGetsItsAnswer)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    Gate in_append;
    Gate leave_append;
    wal.appendAnswer = chl::CL_ERR_DURABILITY_UNAVAILABLE;
    wal.beforeAppend = [&]()
    {
        in_append.open();
        leave_append.wait();
    };

    chl::LogEvent const event = eventAt(kClockStart - 3 * kSecond);
    std::atomic<int> first{1};
    std::atomic<int> retry{1};
    std::thread first_attempt([&]() { first = writer.write("chron", "story", event); });
    in_append.wait();

    clock = kClockStart + 100 * kSecond;
    std::thread retry_attempt([&]() { retry = writer.write("chron", "story", event); });
    // not ASSERT: the threads must still be joined
    EXPECT_TRUE(waitUntil([&]() { return wal.joinedCount() == 1; }));
    leave_append.open();
    first_attempt.join();
    retry_attempt.join();
    EXPECT_EQ(first.load(), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_EQ(retry.load(), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_FALSE(wal.isDurable(kStory, identityOf(event)));

    wal.beforeAppend = nullptr;
    wal.appendAnswer = chl::CL_SUCCESS;
    EXPECT_EQ(writer.write("chron", "story", event), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(wal.joinedCount(), 1u);
    EXPECT_EQ(wal.appended.size(), 1u);
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}

// With ingest_window_mode off every event is admitted, as in v3.6.0, and
// counted; no registration is held while the WAL syncs.
TEST(KeeperDurableWriter, OffAdmitsEverything)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Off, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    std::vector<uint64_t> registered_during_append;
    wal.onAppend = [&]() { registered_during_append.push_back(window.lowestRegistered()); };

    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart - 60 * kSecond)), chl::CL_SUCCESS);
    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart, 1)), chl::CL_SUCCESS);
    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart + kEarlyNs + 1, 2)), chl::CL_SUCCESS);
    EXPECT_EQ(wal.appended.size(), 3u);
    EXPECT_TRUE(wal.released.empty());
    EXPECT_EQ(keeper.ingested(kStory), 3u);
    EXPECT_EQ(registered_during_append, (std::vector<uint64_t>{UINT64_MAX, UINT64_MAX, UINT64_MAX}));
    auto const story_counts = keeper.ingestion_queue.ingestCounters().counts(kStory);
    EXPECT_EQ(story_counts.admitted, 3u);
    EXPECT_EQ(story_counts.too_late, 1u);
    EXPECT_EQ(story_counts.too_early, 1u);
}

// A WAL that failed answers before the window: a late retry to it gets
// CL_ERR_DURABILITY_UNAVAILABLE, never CL_ERR_EVENT_TOO_LATE, because a group
// whose sync and erase failed may have left an earlier attempt on disk that
// the WAL no longer knows. The window is not asked.
TEST(KeeperDurableWriter, FailedWalAnswersBeforeTheWindow)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    // Counts every read of the window's clock. Nothing else reads it: only
    // AdmissionWindow::check() and raiseToClock() do, and this writer's data
    // store has no window.
    std::atomic<unsigned> clockReads{0};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject,
                                kLateNs,
                                kEarlyNs,
                                [&clock, &clockReads]()
                                {
                                    ++clockReads;
                                    return clock.load();
                                });
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);

    wal.admitAnswer = chl::WalAdmit::Unavailable;
    unsigned const reads_before_write = clockReads.load();
    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart - kLateNs - 1)), chl::CL_ERR_DURABILITY_UNAVAILABLE);
    EXPECT_EQ(clockReads.load(), reads_before_write); // an unavailable WAL never reaches check()
    EXPECT_EQ(wal.calls, (std::vector<std::string>{"claim", "admit", "release"}));
    EXPECT_EQ(wal.released, (std::vector<int>{chl::CL_ERR_DURABILITY_UNAVAILABLE}));
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 0u);
    EXPECT_TRUE(wal.appended.empty());
}

// A WAL below its free-space reserve and a retention store over the cap
// refuse only after the window, as before it: a late event is still answered
// CL_ERR_EVENT_TOO_LATE and counted as late, and an event inside the window
// gets CL_ERR_DURABILITY_FULL. Nothing is appended.
TEST(KeeperDurableWriter, FullWalOrCapRefusesAfterTheWindow)
{
    ensureLogger();
    Keeper keeper;
    FakeDurableLog wal;
    std::atomic<uint64_t> clock{kClockStart};
    chl::AdmissionWindow window(chl::IngestWindowMode::Reject, kLateNs, kEarlyNs, [&clock]() { return clock.load(); });

    // the disk reserve
    chl::KeeperDurableWriter writer(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    kNoCap);
    wal.admitAnswer = chl::WalAdmit::Full;
    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart - kLateNs - 1, 0)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 1u);
    EXPECT_EQ(writer.write("chron", "story", eventAt(kClockStart, 1)), chl::CL_ERR_DURABILITY_FULL);
    EXPECT_EQ(wal.released, (std::vector<int>{chl::CL_ERR_EVENT_TOO_LATE, chl::CL_ERR_DURABILITY_FULL}));

    // the retained-data cap
    wal.admitAnswer = chl::WalAdmit::Ok;
    keeper.retention_store.ingestSealedChunk(77, sealedChunk(77, 1000));
    uint64_t const retained = keeper.retention_store.unconfirmedByteCount();
    ASSERT_GT(retained, 0u);
    chl::KeeperDurableWriter capped(&wal,
                                    keeper.ingestion_queue,
                                    keeper.retention_store,
                                    keeper.data_store,
                                    window,
                                    retained - 1);
    EXPECT_EQ(capped.write("chron", "story", eventAt(kClockStart - kLateNs - 1, 2)), chl::CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(keeper.ingestion_queue.ingestCounters().counts(kStory).too_late, 2u);
    EXPECT_EQ(capped.write("chron", "story", eventAt(kClockStart, 3)), chl::CL_ERR_DURABILITY_FULL);

    EXPECT_TRUE(wal.appended.empty());
    EXPECT_EQ(keeper.ingested(kStory), 0u);
}
