#ifndef CHRONOLOG_ADMISSION_FLOOR_FILE_H
#define CHRONOLOG_ADMISSION_FLOOR_FILE_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>

namespace chronolog
{
class AdmissionWindow;
class WalFileSink;

class AdmissionFloorFile
{
public:
    using Clock = std::chrono::steady_clock;

    AdmissionFloorFile(bool wal_enabled, Clock::time_point gate_until)
        : theWalEnabled(wal_enabled)
        , theGateUntil(gate_until)
    {}
    ~AdmissionFloorFile();

    // Call at startup with the WAL directory locked, before any other use.
    // A missing or quarantined file keeps the startup gate closed.
    bool restore(WalFileSink& sink, AdmissionWindow& window);

    // Start after restore and stop before releasing the WAL sink or window.
    void start(WalFileSink& sink, AdmissionWindow& window, std::string directory);
    void stop();

    // One native worker calls this at a time. A failure leaves the last
    // confirmed reservation in place, even if rename already succeeded.
    int reserve(WalFileSink& sink, AdmissionWindow& window);

    uint64_t ceiling(Clock::time_point now) const;

private:
    bool const theWalEnabled;
    Clock::time_point theGateUntil;
    std::atomic<uint64_t> theReservedFloor{0};
    std::mutex theWriterMutex;
    std::condition_variable theWriterWake;
    bool theStopping = false;
    std::thread theWriter;
};
} // namespace chronolog

#endif
