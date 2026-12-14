#include <AdmissionFloorFile.h>
#include <AdmissionWindow.h>
#include <KeeperDataStore.h>
#include <WalFileSink.h>
#include <chronolog_errcode.h>

#include <gtest/gtest.h>

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <optional>
#include <thread>
#include <unistd.h>

namespace
{
using namespace chronolog;
using namespace std::chrono_literals;

constexpr uint64_t second = 1'000'000'000;
constexpr uint64_t reservedFloor = 100 * second;
auto const start = AdmissionFloorFile::Clock::time_point{};
auto const gateEnd = start + 5s;

class AdmissionFloorFileTest: public testing::Test
{
protected:
    void SetUp() override
    {
        auto* created = ::mkdtemp(pathTemplate);
        ASSERT_NE(created, nullptr);
        directory = created;
        path = directory / "admission_floor";
        ASSERT_EQ(sink->openDirectory(directory.string()), 0);
        ASSERT_EQ(sink->lockDirectory(), 0);
    }

    void TearDown() override
    {
        sink.reset();
        if(!directory.empty())
            std::filesystem::remove_all(directory);
    }

    std::string readRaw(std::filesystem::path const& file)
    {
        std::ifstream input(file, std::ios::binary);
        return {std::istreambuf_iterator<char>(input), {}};
    }

    int reserveAt(AdmissionFloorFile& file, WalFileSink& writer, uint64_t floor)
    {
        AdmissionWindow window(IngestWindowMode::Reject, 0, 0, [floor] { return floor; });
        return file.reserve(writer, window);
    }

    // The reservation the file holds, without checking its CRC32C.
    uint64_t savedReservation()
    {
        auto const bytes = readRaw(path);
        EXPECT_EQ(bytes.size(), 12u);
        uint64_t value = 0;
        for(std::size_t i = 0; i < 8 && i < bytes.size(); ++i)
            value |= static_cast<uint64_t>(static_cast<unsigned char>(bytes[i])) << (8 * i);
        return value;
    }

    char pathTemplate[64] = "/tmp/chronolog-admission-floor.XXXXXX";
    std::filesystem::path directory, path;
    std::unique_ptr<WalFileSink> sink = makePosixWalFileSink();
};

TEST_F(AdmissionFloorFileTest, WritesAndReadsBackReservation)
{
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *sink, 98 * second), 0);
    // Eight little-endian bytes for P, then the CRC32C of those bytes.
    EXPECT_EQ(readRaw(path).size(), 12u);
    EXPECT_FALSE(std::filesystem::exists(directory / "admission_floor.partial"));

    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 104 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    EXPECT_EQ(window.floor(), reservedFloor);
    EXPECT_EQ(restart.ceiling(start), reservedFloor);
}

TEST_F(AdmissionFloorFileTest, RestartRejectsBelowReservationAfterClockMovesBack)
{
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *sink, 98 * second), 0);

    uint64_t now = 43 * second; // The pre-restart clock was 103 s.
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [&] { return now; });
    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    EXPECT_EQ(restart.ceiling(start), reservedFloor);
    EXPECT_EQ(window.check(44 * second).first, Admission::TooLate);
    now = 72 * second;
    EXPECT_EQ(window.check(reservedFloor - 1).first, Admission::TooLate);
    EXPECT_EQ(window.check(reservedFloor).first, Admission::Admitted);
}

TEST_F(AdmissionFloorFileTest, BadCrcIsMovedAsideAndFreshReservationWaitsForGate)
{
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *sink, 98 * second), 0);
    auto bytes = readRaw(path);
    ASSERT_EQ(bytes.size(), 12u);
    bytes.back() ^= 1;
    std::ofstream(path, std::ios::binary).write(bytes.data(), bytes.size());

    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_EQ(readRaw(directory / "admission_floor.corrupt"), bytes);
    EXPECT_EQ(window.floor(), 45 * second);

    ASSERT_EQ(restart.reserve(*sink, window), 0);
    EXPECT_EQ(restart.ceiling(gateEnd - 1ns), 0u);
    EXPECT_EQ(restart.ceiling(gateEnd), 47 * second);
}

TEST_F(AdmissionFloorFileTest, ShortFileIsMovedAsideAndGateWaitsForReservation)
{
    std::ofstream(path) << "short";
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_EQ(readRaw(directory / "admission_floor.corrupt"), "short");
    EXPECT_EQ(restart.ceiling(gateEnd), 0u);
}

TEST_F(AdmissionFloorFileTest, MissingFileKeepsGateClosedForLateBound)
{
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile fresh(true, gateEnd);
    ASSERT_TRUE(fresh.restore(*sink, window));
    EXPECT_EQ(window.floor(), 45 * second);
    EXPECT_EQ(fresh.ceiling(start), 0u);
    ASSERT_EQ(fresh.reserve(*sink, window), 0);
    EXPECT_EQ(fresh.ceiling(gateEnd - 1ns), 0u);
    EXPECT_EQ(fresh.ceiling(gateEnd), 47 * second);
}

TEST_F(AdmissionFloorFileTest, WalOffOpensGateWithoutAFile)
{
    AdmissionFloorFile off(false, gateEnd);
    EXPECT_EQ(off.ceiling(start), 0u);
    EXPECT_EQ(off.ceiling(gateEnd - 1ns), 0u);
    EXPECT_EQ(off.ceiling(gateEnd), std::numeric_limits<uint64_t>::max());
    EXPECT_FALSE(std::filesystem::exists(path));
}

TEST_F(AdmissionFloorFileTest, ReservationMovesAheadOfTheFloorWithoutRaisingIt)
{
    uint64_t now = 51 * second;
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [&] { return now; });
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(writer.reserve(*sink, window), 0);
    EXPECT_EQ(writer.ceiling(gateEnd), 48 * second);

    now += second;
    EXPECT_EQ(window.floor(), 46 * second);
    ASSERT_EQ(writer.reserve(*sink, window), 0);
    EXPECT_EQ(writer.ceiling(gateEnd + 1s), 49 * second);
    EXPECT_EQ(window.floor(), 47 * second);
    EXPECT_EQ(window.check(47 * second).first, Admission::Admitted);
}

// A restart makes the saved reservation its floor. Reserving 2 s ahead of that
// floor, rather than of the clock-based one, saved 97, 99, 101 and 103 s on
// restarts at one clock reading of 100 s, and a write stamped 100 s was
// refused as too late from the third restart on.
TEST_F(AdmissionFloorFileTest, RepeatedRestartsAtOneClockKeepTheReservation)
{
    uint64_t now = 100 * second;
    AdmissionWindow first(IngestWindowMode::Reject, 5 * second, 30 * second, [&now] { return now; });
    AdmissionFloorFile fresh(true, gateEnd);
    ASSERT_TRUE(fresh.restore(*sink, first));
    ASSERT_EQ(fresh.reserve(*sink, first), 0);
    ASSERT_EQ(savedReservation(), 97 * second);
    ASSERT_EQ(fresh.ceiling(gateEnd), 97 * second);

    // The ceiling must equal the synced file: below it the frontier drops, above
    // it the keeper could report a value a restart does not protect.
    for(int restart = 1; restart <= 4; ++restart)
    {
        SCOPED_TRACE(restart);
        AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [&now] { return now; });
        AdmissionFloorFile file(true, gateEnd);
        ASSERT_TRUE(file.restore(*sink, window));
        EXPECT_EQ(file.ceiling(start), 97 * second);
        // The writer's first pass after start().
        ASSERT_EQ(file.reserve(*sink, window), 0);
        EXPECT_EQ(savedReservation(), 97 * second);
        EXPECT_EQ(file.ceiling(start), 97 * second);
        EXPECT_EQ(window.floor(), 97 * second);
        EXPECT_EQ(window.check(now).first, Admission::Admitted);
    }

    // The reservation moves again once the clock-based floor plus 2 s passes it.
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [&now] { return now; });
    AdmissionFloorFile file(true, gateEnd);
    ASSERT_TRUE(file.restore(*sink, window));
    EXPECT_EQ(file.ceiling(start), 97 * second);
    now = 101 * second;
    ASSERT_EQ(file.reserve(*sink, window), 0);
    EXPECT_EQ(savedReservation(), 98 * second);
    EXPECT_EQ(file.ceiling(start), 98 * second);
    EXPECT_EQ(window.check(97 * second - 1).first, Admission::TooLate);
    EXPECT_EQ(window.check(97 * second).first, Admission::Admitted);
}

TEST_F(AdmissionFloorFileTest, DirectorySyncFailureKeepsThePreviousCeiling)
{
    auto fault = std::make_unique<FaultInjectingWalFileSink>(std::move(sink));
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *fault, 98 * second), 0);

    fault->failDirectorySyncsWith(EIO);
    EXPECT_EQ(reserveAt(writer, *fault, 101 * second), EIO);
    EXPECT_EQ(writer.ceiling(gateEnd), reservedFloor);

    fault->failDirectorySyncsWith(0);
    ASSERT_EQ(reserveAt(writer, *fault, 102 * second), 0);
    EXPECT_EQ(writer.ceiling(gateEnd), 104 * second);
}

TEST_F(AdmissionFloorFileTest, RestoreRefusesAReadError)
{
    class UnreadableFloorFile: public FaultInjectingWalFileSink
    {
    public:
        using FaultInjectingWalFileSink::FaultInjectingWalFileSink;
        int readFile(std::string const&, std::string&) override { return EACCES; }
    };
    UnreadableFloorFile fault(std::move(sink));
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    EXPECT_FALSE(restart.restore(fault, window));
    EXPECT_EQ(window.floor(), 45 * second);
    EXPECT_EQ(restart.ceiling(gateEnd), 0u);
}

TEST_F(AdmissionFloorFileTest, RestoreRefusesWhenCorruptFileCannotMoveAside)
{
    ASSERT_TRUE(std::filesystem::create_directory(directory / "admission_floor.corrupt"));
    std::ofstream(path) << "short";
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    EXPECT_FALSE(restart.restore(*sink, window));
    EXPECT_EQ(readRaw(path), "short");
    EXPECT_EQ(window.floor(), 45 * second);
    EXPECT_EQ(restart.ceiling(gateEnd), 0u);
}

TEST_F(AdmissionFloorFileTest, RestoreRefusesWhenDirectorySyncFailsAfterARename)
{
    FaultInjectingWalFileSink fault(std::move(sink));
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, fault, 98 * second), 0);
    fault.failDirectorySyncsWith(EIO);
    ASSERT_EQ(reserveAt(writer, fault, 101 * second), EIO);

    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    EXPECT_FALSE(restart.restore(fault, window));
    EXPECT_EQ(window.floor(), 45 * second);
    EXPECT_EQ(restart.ceiling(start), 0u);
    EXPECT_EQ(restart.ceiling(gateEnd), 0u);

    fault.failDirectorySyncsWith(0);
    ASSERT_TRUE(restart.restore(fault, window));
    EXPECT_EQ(window.floor(), 103 * second);
    EXPECT_EQ(restart.ceiling(start), 103 * second);
}

TEST_F(AdmissionFloorFileTest, FailedWritePreservesThePreviousReservation)
{
    FaultInjectingWalFileSink fault(std::move(sink));
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, fault, 98 * second), 0);
    auto const bytes = readRaw(path);
    fault.failWritesWith(ENOSPC);
    EXPECT_EQ(reserveAt(writer, fault, 101 * second), ENOSPC);
    EXPECT_EQ(writer.ceiling(gateEnd), reservedFloor);
    EXPECT_EQ(readRaw(path), bytes);
}

TEST_F(AdmissionFloorFileTest, FailedFileSyncPreservesThePreviousReservation)
{
    FaultInjectingWalFileSink fault(std::move(sink));
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, fault, 98 * second), 0);
    auto const bytes = readRaw(path);
    fault.failSyncsWith(EIO);
    EXPECT_EQ(reserveAt(writer, fault, 101 * second), EIO);
    EXPECT_EQ(writer.ceiling(gateEnd), reservedFloor);
    EXPECT_EQ(readRaw(path), bytes);
}

TEST_F(AdmissionFloorFileTest, NativeWriterKeepsOldCeilingWhileFileSyncIsHeld)
{
    FaultInjectingWalFileSink fault(std::move(sink));
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, fault, 98 * second), 0);
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [] { return 106 * second; });
    ASSERT_TRUE(writer.restore(fault, window));
    ASSERT_EQ(writer.ceiling(start), reservedFloor);

    // Join even after a failed assertion or a stalled sync.
    struct ReleaseWriter
    {
        FaultInjectingWalFileSink& sink;
        AdmissionFloorFile& writer;
        ~ReleaseWriter()
        {
            sink.releaseSyncs();
            writer.stop();
        }
    } release{fault, writer};
    auto const before = fault.syncCount();
    fault.holdSyncs();
    writer.start(fault, window, directory.string());
    auto deadline = AdmissionFloorFile::Clock::now() + 2s;
    while(fault.syncCount() == before && AdmissionFloorFile::Clock::now() < deadline) std::this_thread::sleep_for(1ms);
    ASSERT_GT(fault.syncCount(), before);
    EXPECT_EQ(window.floor(), 101 * second);
    EXPECT_EQ(writer.ceiling(start), reservedFloor);

    fault.releaseSyncs();
    writer.stop();
    EXPECT_EQ(writer.ceiling(start), 103 * second);
}

TEST_F(AdmissionFloorFileTest, IngestModeOffSkipsFloorFile)
{
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *sink, 98 * second), 0);
    auto const bytes = readRaw(path);

    AdmissionWindow window(IngestWindowMode::Off, 5 * second, 30 * second, [] { return 50 * second; });
    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    EXPECT_EQ(window.floor(), 45 * second);
    EXPECT_EQ(restart.ceiling(gateEnd), 0u);

    window.raiseFloor(101 * second);
    EXPECT_EQ(restart.reserve(*sink, window), 0);
    EXPECT_EQ(readRaw(path), bytes);
    ASSERT_TRUE(std::filesystem::remove(path));
    EXPECT_EQ(restart.reserve(*sink, window), 0);
    EXPECT_FALSE(std::filesystem::exists(path));
}

TEST_F(AdmissionFloorFileTest, SealedFrontierUsesTheRestoredCeilingAndRestartGate)
{
    AdmissionFloorFile writer(true, gateEnd);
    ASSERT_EQ(reserveAt(writer, *sink, 98 * second), 0);

    thallium::abt argobots;
    uint64_t now = 104 * second;
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second, [&now] { return now; });
    IngestionQueue ingress;
    StoryChunkExtractionQueue extraction;
    KeeperChunkRetentionStore retention(extraction, 1);
    KeeperDataStore store(ingress, extraction, retention, 4096, 10, 0, 300, 300, &window, [&now] { return now; });
    constexpr StoryId story = 42;
    constexpr StoryId neverRecorded = 43;

    AdmissionFloorFile restart(true, gateEnd);
    ASSERT_TRUE(restart.restore(*sink, window));
    store.setFrontierCeiling(restart.ceiling(start));
    ASSERT_EQ(store.startStoryRecording("chronicle", "story", story, reservedFloor), CL_SUCCESS);
    now = 145 * second;
    store.extractDecayedStoryChunks();
    EXPECT_EQ(store.sealedFrontier(story).value, reservedFloor);
    EXPECT_EQ(store.sealedFrontier(story).state, FrontierState::CLAIM);
    EXPECT_EQ(store.sealedFrontier(neverRecorded).value, reservedFloor);

    ASSERT_EQ(store.stopStoryRecording(story), CL_SUCCESS);
    now = 181 * second;
    store.retireDecayedPipelines();
    ASSERT_FALSE(ingress.hasStoryIngestionHandle(story));
    ASSERT_EQ(window.floor(), 176 * second);

    AdmissionFloorFile walOff(false, gateEnd);
    store.setFrontierCeiling(walOff.ceiling(gateEnd - 1ns));
    now = 200 * second;
    EXPECT_EQ(store.sealedFrontier(story).value, 0u);
    EXPECT_EQ(store.sealedFrontier(story).state, FrontierState::RESTART_GATE);
    EXPECT_EQ(store.sealedFrontier(neverRecorded).value, 0u);
    EXPECT_EQ(store.sealedFrontier(neverRecorded).state, FrontierState::RESTART_GATE);
    EXPECT_EQ(window.floor(), 176 * second);

    // An unreported bound from the closed gate must not survive this rollback.
    now = 181 * second;
    store.setFrontierCeiling(walOff.ceiling(gateEnd));
    EXPECT_EQ(store.sealedFrontier(story).value, 176 * second);
    EXPECT_EQ(store.sealedFrontier(neverRecorded).value, 176 * second);
}

class KeeperClockOffsetTest: public testing::Test
{
protected:
    void TearDown() override
    {
        ::unsetenv("CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS");
        std::optional<int64_t> offset;
        EXPECT_TRUE(configureKeeperTestClockOffset(offset));
    }
};

TEST_F(KeeperClockOffsetTest, StartupReadsOffsetOnceAndDefaultWindowUsesIt)
{
    ASSERT_EQ(::setenv("CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS", "-60", 1), 0);
    std::optional<int64_t> offset;
    auto before = std::chrono::system_clock::now();
    ASSERT_TRUE(configureKeeperTestClockOffset(offset));
    ASSERT_EQ(offset, -60);
    ASSERT_EQ(::setenv("CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS", "+45", 1), 0);
    AdmissionWindow window(IngestWindowMode::Reject, 5 * second, 30 * second);
    auto after = std::chrono::system_clock::now();
    auto ns = [](auto time)
    {
        return static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch()).count());
    };
    EXPECT_GE(window.floor(), ns(before - 65s));
    EXPECT_LE(window.floor(), ns(after - 65s));

    ASSERT_TRUE(configureKeeperTestClockOffset(offset));
    EXPECT_EQ(offset, 45);
}

TEST_F(KeeperClockOffsetTest, RefusesMalformedOffsets)
{
    for(auto value: {"", " 60", "60s", "+-1", "9223372036854775808", "-9223372036854775809"})
    {
        SCOPED_TRACE(value);
        ASSERT_EQ(::setenv("CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS", value, 1), 0);
        std::optional<int64_t> offset;
        EXPECT_FALSE(configureKeeperTestClockOffset(offset));
    }
}

TEST_F(KeeperClockOffsetTest, LargePositiveOffsetSaturates)
{
    ASSERT_EQ(::setenv("CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS", "9223372036854775807", 1), 0);
    std::optional<int64_t> offset;
    ASSERT_TRUE(configureKeeperTestClockOffset(offset));
    ASSERT_EQ(offset, std::numeric_limits<int64_t>::max());
    EXPECT_EQ(keeperWallTimeNs(), std::numeric_limits<uint64_t>::max());
}
} // namespace
