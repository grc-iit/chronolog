#include <AdmissionFloorFile.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <utility>

#include <AdmissionWindow.h>
#include <Crc32c.h>
#include <WalFileSink.h>
#include <chrono_monitor.h>

namespace chronolog
{
namespace
{
constexpr char FILE_NAME[] = "admission_floor";
constexpr char CORRUPT_NAME[] = "admission_floor.corrupt";
constexpr uint64_t RESERVE_AHEAD_NS = 2'000'000'000;
constexpr std::size_t FLOOR_BYTES = 8;
constexpr std::size_t CRC_BYTES = 4;

void writeLittleEndian(unsigned char* bytes, std::size_t size, uint64_t value)
{
    for(std::size_t i = 0; i < size; ++i) bytes[i] = static_cast<unsigned char>(value >> (8 * i));
}

uint64_t readLittleEndian(unsigned char const* bytes, std::size_t size)
{
    uint64_t value = 0;
    for(std::size_t i = 0; i < size; ++i) value |= static_cast<uint64_t>(bytes[i]) << (8 * i);
    return value;
}
} // namespace

bool AdmissionFloorFile::restore(WalFileSink& sink, AdmissionWindow& window)
{
    if(!theWalEnabled || window.mode() == IngestWindowMode::Off)
        return true;

    std::string bytes;
    int err = sink.readFile(FILE_NAME, bytes);
    if(err == ENOENT)
    {
        LOG_INFO("[AdmissionFloorFile] No saved admission floor. The frontier restart gate is closed.");
        return true;
    }
    if(err != 0)
    {
        LOG_ERROR("[AdmissionFloorFile] Cannot read {}: {}", FILE_NAME, std::strerror(err));
        return false;
    }

    auto const* data = reinterpret_cast<unsigned char const*>(bytes.data());
    if(bytes.size() != FLOOR_BYTES + CRC_BYTES ||
       crc32c_extend(0, data, FLOOR_BYTES) != readLittleEndian(data + FLOOR_BYTES, CRC_BYTES))
    {
        LOG_ERROR("[AdmissionFloorFile] Corrupt {}. Moving it to {}; the frontier restart gate is closed.",
                  FILE_NAME,
                  CORRUPT_NAME);
        err = sink.rename(FILE_NAME, CORRUPT_NAME);
        if(err == 0)
            err = sink.syncDirectory();
        if(err != 0)
            LOG_ERROR("[AdmissionFloorFile] Cannot quarantine {}: {}", FILE_NAME, std::strerror(err));
        return err == 0;
    }

    // A predecessor can have renamed the file and failed to sync the directory.
    if((err = sink.syncDirectory()) != 0)
    {
        LOG_ERROR("[AdmissionFloorFile] Cannot sync the directory for {}: {}", FILE_NAME, std::strerror(err));
        return false;
    }
    auto const floor = readLittleEndian(data, FLOOR_BYTES);
    auto const currentFloor = window.clockFloor();
    if(floor > currentFloor && floor - currentFloor > RESERVE_AHEAD_NS)
        LOG_WARNING("[AdmissionFloorFile] Saved admission floor {} is more than 2 s ahead of clock-based floor {}",
                    floor,
                    currentFloor);
    window.raiseFloor(floor);
    theReservedFloor.store(floor);
    theGateUntil = Clock::time_point::min();
    LOG_INFO("[AdmissionFloorFile] Restored admission floor reservation {}", floor);
    return true;
}

AdmissionFloorFile::~AdmissionFloorFile() { stop(); }

void AdmissionFloorFile::start(WalFileSink& sink, AdmissionWindow& window, std::string directory)
{
    if(!theWalEnabled || window.mode() == IngestWindowMode::Off)
        return;

    theStopping = false;
    theWriter = std::thread(
            [this, &sink, &window, directory = std::move(directory)]
            {
                using namespace std::chrono_literals;
                auto nextError = Clock::time_point::min();
                auto reportError = [&](char const* reason) noexcept
                {
                    auto const now = Clock::now();
                    if(now < nextError)
                        return;
                    nextError = now + 30s;
                    try
                    {
                        LOG_ERROR("[AdmissionFloorFile] Cannot save admission floor in {}: {}", directory, reason);
                    }
                    catch(...)
                    {
                        std::fprintf(stderr, "Cannot save admission floor in %s: %s\n", directory.c_str(), reason);
                    }
                };

                std::unique_lock lock(theWriterMutex);
                while(!theStopping)
                {
                    auto const nextWrite = Clock::now() + 1s;
                    lock.unlock();
                    try
                    {
                        if(int err = reserve(sink, window))
                            reportError(std::strerror(err));
                    }
                    catch(std::exception const& error)
                    {
                        reportError(error.what());
                    }
                    catch(...)
                    {
                        reportError("unknown exception");
                    }
                    lock.lock();
                    theWriterWake.wait_until(lock, nextWrite, [this] { return theStopping; });
                }
            });
}

void AdmissionFloorFile::stop()
{
    if(!theWriter.joinable())
        return;
    {
        std::lock_guard lock(theWriterMutex);
        theStopping = true;
    }
    theWriterWake.notify_one();
    theWriter.join();
}

int AdmissionFloorFile::reserve(WalFileSink& sink, AdmissionWindow& window)
{
    if(!theWalEnabled || window.mode() == IngestWindowMode::Off)
        return 0;

    // Reserve ahead of the clock-based floor, not the admission floor. After a
    // restore the admission floor is the saved reservation, and reserving
    // ahead of it would save 2 s more on every restart until the floor passed
    // the clock. The saved value stays until the clock catches up with it.
    uint64_t const clockFloor = window.clockFloor();
    window.raiseFloor(clockFloor);
    uint64_t const next = clockFloor + std::min(RESERVE_AHEAD_NS, std::numeric_limits<uint64_t>::max() - clockFloor);
    if(next <= theReservedFloor.load())
        return 0;

    std::array<unsigned char, FLOOR_BYTES + CRC_BYTES> bytes{};
    writeLittleEndian(bytes.data(), FLOOR_BYTES, next);
    writeLittleEndian(bytes.data() + FLOOR_BYTES, CRC_BYTES, crc32c_extend(0, bytes.data(), FLOOR_BYTES));
    int const err = writeWholeFile(sink, FILE_NAME, {reinterpret_cast<char const*>(bytes.data()), bytes.size()});
    if(err == 0)
        theReservedFloor.store(next);
    return err;
}

uint64_t AdmissionFloorFile::ceiling(Clock::time_point now) const
{
    if(now < theGateUntil)
        return 0;
    return theWalEnabled ? theReservedFloor.load() : std::numeric_limits<uint64_t>::max();
}
} // namespace chronolog
