// The keeper's durable write path against the real KeeperWal: the claim a
// durable write takes on its identity before the admission window, so a
// retry joins its first attempt instead of being refused while that attempt
// stores the event; the WAL left without a record when the window refuses an
// event; a failed WAL answering a late retry before the window; a claimed
// append that throws leaving nothing queued; and the window's registration
// held across the group's sync. Runs in a temporary directory through the
// fault-injecting sink, with requests made from ULTs, as
// chrono_keeper_wal_test.cpp does. This binary replaces the global operator
// new and delete so a test can make one allocation on its own thread fail.

#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <thallium.hpp>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>

#include <AdmissionWindow.h>
#include <ChronoKeeperConfiguration.h>
#include <IngestionQueue.h>
#include <KeeperChunkRetentionStore.h>
#include <KeeperDataStore.h>
#include <KeeperDurableWriter.h>
#include <KeeperRecordingService.h>
#include <KeeperWal.h>
#include <StoryChunkExtractionQueue.h>
#include <StoryIdOf.h>
#include <WalFileSink.h>
#include <WalFormat.h>

// Every form of the global operator new and delete is replaced, so all of
// them allocate with malloc and free with free (AddressSanitizer reports a
// mismatch when only some are).
namespace
{
// When not 0, the allocation on this thread that brings it to 0 throws
// std::bad_alloc. Counts the throwing forms only.
thread_local uint64_t allocationsUntilFailure = 0;

void* allocate(std::size_t size, std::size_t alignment, bool counted)
{
    if(counted && allocationsUntilFailure != 0 && --allocationsUntilFailure == 0)
    {
        throw std::bad_alloc();
    }
    size = size == 0 ? 1 : size;
    void* memory = nullptr;
    if(alignment <= alignof(std::max_align_t))
    {
        memory = std::malloc(size);
    }
    else
    {
        memory = std::aligned_alloc(alignment, (size + alignment - 1) / alignment * alignment);
    }
    if(memory == nullptr)
    {
        throw std::bad_alloc();
    }
    return memory;
}

void* allocateNoThrow(std::size_t size, std::size_t alignment) noexcept
{
    try
    {
        return allocate(size, alignment, false);
    }
    catch(std::bad_alloc const&)
    {
        return nullptr;
    }
}

constexpr std::size_t kDefault = alignof(std::max_align_t);
} // namespace

void* operator new(std::size_t size) { return allocate(size, kDefault, true); }
void* operator new[](std::size_t size) { return allocate(size, kDefault, true); }
void* operator new(std::size_t size, std::align_val_t alignment)
{
    return allocate(size, static_cast<std::size_t>(alignment), true);
}
void* operator new[](std::size_t size, std::align_val_t alignment)
{
    return allocate(size, static_cast<std::size_t>(alignment), true);
}
void* operator new(std::size_t size, std::nothrow_t const&) noexcept { return allocateNoThrow(size, kDefault); }
void* operator new[](std::size_t size, std::nothrow_t const&) noexcept { return allocateNoThrow(size, kDefault); }
void* operator new(std::size_t size, std::align_val_t alignment, std::nothrow_t const&) noexcept
{
    return allocateNoThrow(size, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t size, std::align_val_t alignment, std::nothrow_t const&) noexcept
{
    return allocateNoThrow(size, static_cast<std::size_t>(alignment));
}
void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete[](void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { std::free(memory); }
void operator delete[](void* memory, std::size_t) noexcept { std::free(memory); }
void operator delete(void* memory, std::align_val_t) noexcept { std::free(memory); }
void operator delete[](void* memory, std::align_val_t) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t, std::align_val_t) noexcept { std::free(memory); }
void operator delete[](void* memory, std::size_t, std::align_val_t) noexcept { std::free(memory); }
void operator delete(void* memory, std::nothrow_t const&) noexcept { std::free(memory); }
void operator delete[](void* memory, std::nothrow_t const&) noexcept { std::free(memory); }
void operator delete(void* memory, std::align_val_t, std::nothrow_t const&) noexcept { std::free(memory); }
void operator delete[](void* memory, std::align_val_t, std::nothrow_t const&) noexcept { std::free(memory); }

namespace chl = chronolog;
namespace fs = std::filesystem;
namespace tl = thallium;

using namespace std::chrono_literals;

namespace
{

constexpr uint64_t kMiB = 1u << 20;
constexpr uint64_t kSecond = 1000000000ull;
constexpr uint64_t kLateNs = 5 * kSecond;
constexpr uint64_t kEarlyNs = 30 * kSecond;
// the window's clock starts at the time the test starts, so the pipeline a
// write starts (at the system clock) holds the events without prepending
uint64_t const kClockStart =
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                .count();
constexpr uint64_t kNoCap = UINT64_MAX;
std::string const kEndpoint = "ofi+sockets://127.0.0.1:6666";
chl::StoryId const kStory = chl::storyIdOf("chron", "story");

chl::LogEvent eventAt(uint64_t time, uint32_t index = 0)
{
    return chl::LogEvent(kStory, time, /*client=*/9, index, "payload");
}

chl::EventSequence identityOf(chl::LogEvent const& event)
{
    return chl::EventSequence{event.time(), event.getClientId(), event.index()};
}

bool waitFor(std::function<bool()> const& done, std::chrono::milliseconds timeout = 5s)
{
    auto const deadline = std::chrono::steady_clock::now() + timeout;
    while(!done())
    {
        if(std::chrono::steady_clock::now() > deadline)
        {
            return false;
        }
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

// Four streams sharing one pool, like the keeper's RPC pool.
class UltPool
{
public:
    UltPool()
    {
        pool = tl::pool::create(tl::pool::access::mpmc);
        for(int i = 0; i < 4; ++i)
        {
            xstreams.push_back(tl::xstream::create(tl::scheduler::predef::basic_wait, *pool));
        }
    }

    ~UltPool()
    {
        join();
        for(auto& stream: xstreams) { stream->join(); }
    }

    void run(std::function<void()> work) { threads.push_back(pool->make_thread(std::move(work))); }

    void join()
    {
        for(auto& thread: threads) { thread->join(); }
        threads.clear();
    }

private:
    tl::managed<tl::pool> pool;
    std::vector<tl::managed<tl::xstream>> xstreams;
    std::vector<tl::managed<tl::thread>> threads;
};

// Runs its action when the scope ends, also when an assertion returns early:
// declared after a UltPool, it unblocks the ULTs before the pool joins them.
class OnExit
{
public:
    explicit OnExit(std::function<void()> action)
        : action(std::move(action))
    {}
    ~OnExit() { action(); }
    OnExit(OnExit const&) = delete;
    OnExit& operator=(OnExit const&) = delete;

private:
    std::function<void()> action;
};

// One call made from a ULT, and its answer once it has one.
struct Answer
{
    std::atomic<bool> done{false};
    std::optional<int> status;
};

class KeeperDurableWriterWalTest: public ::testing::Test
{
protected:
    void SetUp() override
    {
        static bool logger = false;
        if(!logger)
        {
            chl::chrono_monitor::initialize("console", "", chronolog::LogLevel::err, "durable_writer_wal_test_logger");
            logger = true;
        }
        std::string pattern = (fs::temp_directory_path() / "keeper_durable_writer_wal_XXXXXX").string();
        ASSERT_NE(mkdtemp(pattern.data()), nullptr);
        root = pattern;
        conf.enabled = true;
        conf.dir = (fs::path(root) / "wal").string();
        conf.segment_bytes = kMiB;

        auto owned = std::make_unique<chl::FaultInjectingWalFileSink>(chl::makePosixWalFileSink());
        sink = owned.get();
        sink->setFreeSpace(1000 * kMiB * 1024, 2000 * kMiB * 1024);
        wal = std::make_unique<chl::KeeperWal>(conf, kEndpoint, std::move(owned));
        ASSERT_EQ(wal->start(chl::RecoveredState{}, {}), chl::CL_SUCCESS);
        // the preparer's spare, so its sync is not one of the held syncs
        ASSERT_TRUE(waitFor([this]() { return segmentCount() == 2; }));
        writer = std::make_unique<chl::KeeperDurableWriter>(wal.get(),
                                                            ingestion_queue,
                                                            retention_store,
                                                            data_store,
                                                            window,
                                                            kNoCap);
    }

    // The keeper's shutdown puts every pipeline on the waiting-for-exit list
    // and its collection threads retire them; none runs here.
    void TearDown() override
    {
        data_store.shutdownDataCollection();
        data_store.retireDecayedPipelines();
        writer.reset();
        wal.reset();
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    std::size_t segmentCount()
    {
        std::size_t count = 0;
        for(auto const& entry: fs::directory_iterator(conf.dir))
        {
            if(chl::wal::parseSegmentFileName(entry.path().filename().string()))
            {
                ++count;
            }
        }
        return count;
    }

    // Starts a claimDurable of the event on a ULT; a claim it gets is
    // released with CL_ERR_DURABILITY_UNAVAILABLE when the ULT ends.
    void claimOn(UltPool& pool, chl::LogEvent const& event, Answer& answer)
    {
        pool.run(
                [this, &event, &answer]()
                {
                    chl::DurableClaim claim;
                    answer.status = wal->claimDurable(event.getStoryId(), identityOf(event), claim);
                    answer.done = true;
                });
    }

    // An unclaimed durable write from a ULT; its answer.
    int appendOnce(chl::LogEvent const& event)
    {
        Answer answer;
        {
            UltPool pool;
            pool.run(
                    [&]()
                    {
                        bool wrote = false;
                        answer.status = wal->appendDurable("chron", "story", event, wrote);
                        answer.done = true;
                    });
        }
        return answer.status.value_or(1);
    }

    // The events the keeper took in for the story.
    std::size_t ingested(chl::StoryId story_id)
    {
        data_store.collectIngestedEvents();
        std::size_t count = retention_store.getTailSequences(story_id, 1024).size();
        if(ingestion_queue.orphanStoryIds().count(story_id) != 0)
        {
            count += ingestion_queue.extractOrphansForStory(story_id).size();
        }
        return count;
    }

    // declared first: Argobots outlives the WAL, the pools and the data store
    tl::abt argobots;
    std::string root;
    chl::WalConf conf;
    chl::FaultInjectingWalFileSink* sink = nullptr; // owned by wal
    std::unique_ptr<chl::KeeperWal> wal;

    std::atomic<uint64_t> clock{kClockStart};
    // Counts every read of the window's clock. Nothing else reads it: only
    // AdmissionWindow::check() and raiseToClock() do, and data_store has no window.
    std::atomic<unsigned> clockReads{0};
    chl::AdmissionWindow window{chl::IngestWindowMode::Reject,
                                kLateNs,
                                kEarlyNs,
                                [this]()
                                {
                                    ++clockReads;
                                    return clock.load();
                                }};
    chl::IngestionQueue ingestion_queue;
    chl::StoryChunkExtractionQueue extraction_queue;
    chl::KeeperChunkRetentionStore retention_store{extraction_queue, 1024, 0, /*live_tail_read=*/true};
    chl::KeeperDataStore data_store{ingestion_queue,
                                    extraction_queue,
                                    retention_store,
                                    /*max_chunk_size=*/4096,
                                    /*story_chunk_duration_secs=*/30,
                                    /*acceptance_window_secs=*/0,
                                    /*inactive_pipeline_delay_secs=*/300};
    std::unique_ptr<chl::KeeperDurableWriter> writer;
};

} // namespace

// While a claim is held, every other way into the WAL with the same identity
// waits for it: a second claim, a lookup and an unclaimed append. Releasing
// the claim answers them all with its status and writes nothing; the identity
// is then free, and a later claim gets it at once.
TEST_F(KeeperDurableWriterWalTest, ReleasedClaimAnswersEveryAttemptThatJoinedIt)
{
    chl::LogEvent const event = eventAt(kClockStart);
    std::optional<chl::DurableClaim> claim(std::in_place);
    ASSERT_EQ(wal->claimDurable(kStory, identityOf(event), *claim), std::nullopt);
    ASSERT_TRUE(claim->held());

    Answer second;
    Answer lookup;
    Answer append;
    std::atomic<bool> appended_wrote{true};
    {
        UltPool pool;
        OnExit unblock([&]() { claim.reset(); });
        claimOn(pool, event, second);
        pool.run(
                [&]()
                {
                    lookup.status = wal->lookupDurable(kStory, identityOf(event));
                    lookup.done = true;
                });
        pool.run(
                [&]()
                {
                    bool wrote = true;
                    append.status = wal->appendDurable("chron", "story", event, wrote);
                    appended_wrote = wrote;
                    append.done = true;
                });
        ASSERT_TRUE(waitFor([&]() { return wal->stats().joined_waiting == 3; }));
        EXPECT_FALSE(second.done.load());
        EXPECT_FALSE(lookup.done.load());
        EXPECT_FALSE(append.done.load());
        EXPECT_EQ(wal->stats().queued_events, 0u); // a claim is not a queued write

        claim->release(chl::CL_ERR_EVENT_TOO_LATE);
        EXPECT_FALSE(claim->held());
        ASSERT_TRUE(waitFor([&]() { return second.done && lookup.done && append.done; }));
    }
    EXPECT_EQ(wal->stats().joined_waiting, 0u);
    EXPECT_EQ(second.status, std::optional<int>(chl::CL_ERR_EVENT_TOO_LATE));
    EXPECT_EQ(lookup.status, std::optional<int>(chl::CL_ERR_EVENT_TOO_LATE));
    EXPECT_EQ(append.status, std::optional<int>(chl::CL_ERR_EVENT_TOO_LATE));
    EXPECT_FALSE(appended_wrote.load());
    EXPECT_EQ(wal->stats().events, 0u);
    EXPECT_FALSE(wal->isDurable(kStory, identityOf(event)));

    claim.emplace();
    ASSERT_EQ(wal->claimDurable(kStory, identityOf(event), *claim), std::nullopt);
    ASSERT_TRUE(claim->held());
    claim.reset(); // released unanswered: nothing was stored
    EXPECT_EQ(wal->lookupDurable(kStory, identityOf(event)), std::nullopt);
}

// A claimed append queues the record under the claim, so an attempt that
// joined the claim is answered by the group's sync, like a retry that joins a
// queued write, and only one record is written.
TEST_F(KeeperDurableWriterWalTest, ClaimedAppendAnswersEveryAttemptThatJoinedIt)
{
    chl::LogEvent const event = eventAt(kClockStart);
    chl::DurableClaim claim;
    ASSERT_EQ(wal->claimDurable(kStory, identityOf(event), claim), std::nullopt);
    sink->holdSyncs();
    Answer first;
    Answer second;
    uint64_t const syncs_before = sink->syncCount();
    {
        // Torn down in reverse, also after a failed assertion: open the sync
        // gate, join the append (which ends the claim if it ran), release the
        // claim if it did not, and only then join the attempt waiting on it.
        UltPool joiner_pool;
        OnExit release_claim([&]() { claim.release(chl::CL_ERR_DURABILITY_UNAVAILABLE); });
        UltPool append_pool;
        OnExit open_syncs([&]() { sink->releaseSyncs(); });
        claimOn(joiner_pool, event, second);
        // waiting on the claim: nothing is queued yet
        ASSERT_TRUE(waitFor([&]() { return wal->stats().joined_waiting == 1; }));
        EXPECT_FALSE(second.done.load());
        EXPECT_EQ(wal->stats().queued_events, 0u);
        append_pool.run(
                [&]()
                {
                    first.status = wal->appendClaimed("chron", "story", event, claim);
                    first.done = true;
                });
        // the group is in its held sync
        ASSERT_TRUE(waitFor([&]() { return sink->syncCount() > syncs_before; }));
        EXPECT_FALSE(claim.held());
        EXPECT_FALSE(first.done.load());
        EXPECT_FALSE(second.done.load());
        EXPECT_EQ(wal->stats().events, 0u);
        sink->releaseSyncs();
    }
    EXPECT_EQ(first.status, std::optional<int>(chl::CL_SUCCESS));
    EXPECT_EQ(second.status, std::optional<int>(chl::CL_SUCCESS));
    EXPECT_EQ(wal->stats().events, 1u);
    EXPECT_TRUE(wal->isDurable(kStory, identityOf(event)));
}

// A claim held across stop: the claimed append is refused, and so is the
// attempt that joined it; neither waits forever.
TEST_F(KeeperDurableWriterWalTest, ClaimedAppendAfterStopIsUnavailable)
{
    chl::LogEvent const event = eventAt(kClockStart);
    chl::DurableClaim claim;
    ASSERT_EQ(wal->claimDurable(kStory, identityOf(event), claim), std::nullopt);
    Answer second;
    {
        UltPool pool;
        OnExit unblock([&]() { claim.release(chl::CL_ERR_DURABILITY_UNAVAILABLE); });
        claimOn(pool, event, second);
        ASSERT_TRUE(waitFor([&]() { return wal->stats().joined_waiting == 1; }));
        wal->stop();
        EXPECT_FALSE(second.done.load());
        EXPECT_EQ(wal->appendClaimed("chron", "story", event, claim), chl::CL_ERR_DURABILITY_UNAVAILABLE);
        EXPECT_FALSE(claim.held());
        ASSERT_TRUE(waitFor([&]() { return second.done.load(); }));
    }
    EXPECT_EQ(second.status, std::optional<int>(chl::CL_ERR_DURABILITY_UNAVAILABLE));
    EXPECT_EQ(wal->stats().events, 0u);
}

// The window refuses a late event after the writer's claim: the WAL gets no
// record, nothing waits on the identity afterwards, and nothing is ingested.
TEST_F(KeeperDurableWriterWalTest, LateEventLeavesNoRecordInTheWal)
{
    chl::LogEvent const late = eventAt(kClockStart - kLateNs - 1);
    uint64_t const syncs_before = sink->syncCount();
    Answer answer;
    {
        UltPool pool;
        pool.run(
                [&]()
                {
                    answer.status = writer->write("chron", "story", late);
                    answer.done = true;
                });
    }
    EXPECT_EQ(answer.status, std::optional<int>(chl::CL_ERR_EVENT_TOO_LATE));
    chl::WalStats const stats = wal->stats();
    EXPECT_EQ(stats.events, 0u);
    EXPECT_EQ(stats.groups, 0u);
    EXPECT_EQ(stats.queued_events, 0u);
    EXPECT_EQ(sink->syncCount(), syncs_before);
    EXPECT_EQ(wal->lookupDurable(kStory, identityOf(late)), std::nullopt);
    EXPECT_EQ(ingested(kStory), 0u);
    EXPECT_EQ(window.lowestRegistered(), UINT64_MAX);
}

TEST_F(KeeperDurableWriterWalTest, InvalidFieldsBlockLeavesNoRecordInTheWal)
{
    constexpr uint16_t provider = 31;
    tl::engine keeper_engine("ofi+sockets://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    tl::engine client_engine("ofi+sockets://127.0.0.1", THALLIUM_SERVER_MODE, true, 1);
    chl::KeeperRecordingService::CreateKeeperRecordingService(
            keeper_engine,
            provider,
            ingestion_queue,
            retention_store,
            window,
            [this](chl::ChronicleName const& chronicle, chl::StoryName const& story, chl::LogEvent const& event)
            { return writer->write(chronicle, story, event); });

    auto event = eventAt(kClockStart);
    event.fieldsBlock = "\x01"; // version byte without any fields
    auto const reads_before = clockReads.load();
    {
        auto record = client_engine.define("record_event_durable");
        tl::provider_handle keeper(client_engine.lookup(keeper_engine.self()), provider);
        int const answer = record.on(keeper)(chl::ChronicleName("chron"), chl::StoryName("story"), event);
        EXPECT_EQ(answer, chl::CL_ERR_INVALID_ARG);
    }
    client_engine.finalize();
    keeper_engine.finalize();

    EXPECT_EQ(clockReads.load(), reads_before);
    EXPECT_EQ(wal->stats().events, 0u);
    EXPECT_EQ(wal->stats().groups, 0u);
    EXPECT_EQ(wal->lookupDurable(kStory, identityOf(event)), std::nullopt);
    EXPECT_EQ(ingested(kStory), 0u);
}

// An admitted durable write holds its window registration while its group's
// sync is held, so a seal pass then cannot pass the event's time; once the
// sync returns, the event is queued and the registration goes.
TEST_F(KeeperDurableWriterWalTest, RegistrationIsHeldAcrossAHeldSync)
{
    chl::LogEvent const event = eventAt(kClockStart - kSecond);
    uint64_t const floor = window.floor();
    sink->holdSyncs();
    uint64_t const syncs_before = sink->syncCount();
    Answer answer;
    {
        UltPool pool;
        OnExit unblock([&]() { sink->releaseSyncs(); });
        pool.run(
                [&]()
                {
                    answer.status = writer->write("chron", "story", event);
                    answer.done = true;
                });
        // the group is in its held sync
        ASSERT_TRUE(waitFor([&]() { return sink->syncCount() > syncs_before; }));
        EXPECT_FALSE(answer.done.load());
        EXPECT_EQ(window.lowestRegistered(), floor);
        // a seal pass now raises the floor past the event, but its bound
        // stays at the registration
        clock = kClockStart + 100 * kSecond;
        EXPECT_GT(window.raiseToClock(), event.time());
        EXPECT_EQ(window.lowestRegistered(), floor);
        EXPECT_EQ(ingested(kStory), 0u);
        sink->releaseSyncs();
    }
    EXPECT_EQ(answer.status, std::optional<int>(chl::CL_SUCCESS));
    EXPECT_EQ(window.lowestRegistered(), UINT64_MAX);
    EXPECT_TRUE(wal->isDurable(kStory, identityOf(event)));
    EXPECT_EQ(ingested(kStory), 1u);
}

// A group whose sync fails and whose erase fails too may stay on disk, and
// the WAL forgets its identities: the attempt gets CL_ERR_DURABILITY_UNKNOWN.
// Its retry, once the floor has passed the event's time, is answered by the
// failed WAL (CL_ERR_DURABILITY_UNAVAILABLE, as without the window), never
// CL_ERR_EVENT_TOO_LATE, which would say nothing was stored.
TEST_F(KeeperDurableWriterWalTest, RetryToAFailedWalIsNotRefusedAsTooLate)
{
    chl::LogEvent const event = eventAt(kClockStart - kSecond);
    sink->holdSyncs();
    uint64_t const syncs_before = sink->syncCount();
    Answer first;
    {
        UltPool pool;
        OnExit unblock([&]() { sink->releaseSyncs(); });
        pool.run(
                [&]()
                {
                    first.status = writer->write("chron", "story", event);
                    first.done = true;
                });
        // written, in its held sync: the sync fails, and so does the erase
        ASSERT_TRUE(waitFor([&]() { return sink->syncCount() > syncs_before; }));
        sink->failSyncsWith(EIO);
        sink->failWritesWith(EIO);
        sink->releaseSyncs();
        ASSERT_TRUE(waitFor([&]() { return first.done.load(); }));
    }
    EXPECT_EQ(first.status, std::optional<int>(chl::CL_ERR_DURABILITY_UNKNOWN));
    EXPECT_EQ(wal->lookupDurable(kStory, identityOf(event)), std::nullopt);

    clock = kClockStart + 100 * kSecond;
    ASSERT_GT(window.raiseToClock(), event.time());
    unsigned const reads_before_retry = clockReads.load();
    Answer retry;
    {
        UltPool pool;
        pool.run(
                [&]()
                {
                    retry.status = writer->write("chron", "story", event);
                    retry.done = true;
                });
    }
    EXPECT_NE(retry.status, std::optional<int>(chl::CL_ERR_EVENT_TOO_LATE));
    EXPECT_EQ(retry.status, std::optional<int>(chl::CL_ERR_DURABILITY_UNAVAILABLE));
    EXPECT_EQ(ingestion_queue.ingestCounters().counts(kStory).too_late, 0u);
    EXPECT_EQ(clockReads.load(), reads_before_retry); // the retry never called check()
}

// A claimed append that throws (here an allocation fails, at each allocation
// it makes in turn) leaves nothing queued and its claim held, so the claim's
// release, which the writer's claim does as the exception leaves write(),
// wakes the attempt that joined it with CL_ERR_DURABILITY_UNAVAILABLE. The
// identity is free afterwards: the same event is then stored once. The rounds
// start after 0 to 3 extra writes, so a throw also lands in the queue's own
// allocation, which comes only with some writes.
TEST_F(KeeperDurableWriterWalTest, ClaimedAppendThatThrowsAnswersTheAttemptThatJoinedIt)
{
    uint32_t index = 0;
    std::size_t throws = 0;
    for(uint32_t extra = 0; extra < 4; ++extra)
    {
        for(uint32_t i = 0; i < extra; ++i) { ASSERT_EQ(appendOnce(eventAt(kClockStart, index++)), chl::CL_SUCCESS); }
        for(uint64_t failing = 1; failing <= 10; ++failing)
        {
            chl::LogEvent const event = eventAt(kClockStart, index++);
            std::optional<chl::DurableClaim> claim(std::in_place);
            ASSERT_EQ(wal->claimDurable(kStory, identityOf(event), *claim), std::nullopt);
            Answer joined;
            bool threw = false;
            int status = 1;
            {
                UltPool pool;
                OnExit unblock([&]() { claim.reset(); });
                claimOn(pool, event, joined);
                ASSERT_TRUE(waitFor([&]() { return wal->stats().joined_waiting == 1; }));
                allocationsUntilFailure = failing;
                try
                {
                    status = wal->appendClaimed("chron", "story", event, *claim);
                }
                catch(std::bad_alloc const&)
                {
                    threw = true;
                }
                allocationsUntilFailure = 0;
                if(threw)
                {
                    ++throws;
                    EXPECT_TRUE(claim->held());
                    EXPECT_EQ(wal->stats().queued_events, 0u);
                    EXPECT_FALSE(joined.done.load());
                    claim.reset();
                }
                ASSERT_TRUE(waitFor([&]() { return joined.done.load(); }));
            }
            if(threw)
            {
                EXPECT_EQ(joined.status, std::optional<int>(chl::CL_ERR_DURABILITY_UNAVAILABLE));
                EXPECT_FALSE(wal->isDurable(kStory, identityOf(event)));
                // nothing stale under the identity: a retry is written and synced
                EXPECT_EQ(appendOnce(event), chl::CL_SUCCESS);
            }
            else
            {
                EXPECT_EQ(status, chl::CL_SUCCESS);
                EXPECT_EQ(joined.status, std::optional<int>(chl::CL_SUCCESS));
            }
            EXPECT_TRUE(wal->isDurable(kStory, identityOf(event)));
        }
    }
    EXPECT_GT(throws, 0u);
    chl::WalStats const stats = wal->stats();
    EXPECT_EQ(stats.queued_events, 0u);
    EXPECT_EQ(stats.events, index);
    EXPECT_EQ(stats.pending_events, index);
}
