#ifndef CHRONOLOG_ADMISSION_WINDOW_H
#define CHRONOLOG_ADMISSION_WINDOW_H

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <utility>

namespace chronolog
{

inline constexpr char keeperTestClockOffsetEnv[] = "CHRONOLOG_KEEPER_TEST_CLOCK_OFFSET_SECS";
// Read once at keeper startup. An unset variable leaves seconds empty.
bool configureKeeperTestClockOffset(std::optional<int64_t>& seconds);
uint64_t keeperWallTimeNs();

enum class IngestMode : uint8_t
{
    Off,
    Reject
};
enum class Admission : uint8_t
{
    Admitted,
    TooLate,
    TooEarly
};

class AdmissionWindow
{
    friend struct AdmissionWindowTestPeer;
    static constexpr auto noRegistration = std::numeric_limits<uint64_t>::max();

    struct Slot
    {
        // Separate ownership from the published floor so all uint64_t floors are valid.
        std::atomic<bool> claimed{false};
        std::atomic<uint64_t> floorSeen{noRegistration};
    };

public:
    // Unix nanoseconds. An injected clock must support concurrent calls.
    using Clock = std::function<uint64_t()>;
    AdmissionWindow(IngestMode, uint64_t late_ns, uint64_t early_ns, Clock = {});

    class Ticket
    {
    public:
        Ticket(Ticket const&) = delete;
        Ticket& operator=(Ticket const&) = delete;
        Ticket(Ticket&&) noexcept;
        Ticket& operator=(Ticket&&) noexcept;
        ~Ticket();

        void release() noexcept;

    private:
        friend class AdmissionWindow;
        explicit Ticket(Slot& registration) noexcept
            : slot(&registration)
        {}

        Slot* slot;
    };

    // Keep an admitted Reject ticket alive until the event is queued. Off and
    // refusals return released tickets. The window must outlive its checks and
    // tickets. Drop locks needed by ticket holders before calling check().
    // If requested, classification is the decision before Off admits the event.
    std::pair<Admission, Ticket> check(uint64_t event_time, Admission* classification = nullptr);

    uint64_t raiseToClock();
    // The lowest published floor, or UINT64_MAX when no registration is seen.
    // In Reject, read the admission floor before this scan and pending events after it.
    uint64_t lowestRegistered() const;
    uint64_t floor() const;
    uint64_t clockFloor() const;
    void raiseFloor(uint64_t at_least);
    IngestMode mode() const { return ingestMode; }
    uint64_t earlyBound() const { return earlyNs; }

    struct Counts
    {
        uint64_t admitted, too_late, too_early;
        uint64_t slot_waits; // Checks that had to yield for a slot, counted once each.
    };
    Counts counts() const;

private:
    Ticket takeSlot();
    uint64_t clockFloor(uint64_t now) const;
    uint64_t raiseFloorAtLeast(uint64_t observed, uint64_t at_least);

    IngestMode const ingestMode;
    uint64_t const lateNs;
    uint64_t const earlyNs;
    Clock const clock;
    std::atomic<uint64_t> admissionFloor;
    std::array<Slot, 64> slots{};
    std::atomic<uint64_t> admitted{0};
    std::atomic<uint64_t> tooLate{0};
    std::atomic<uint64_t> tooEarly{0};
    std::atomic<uint64_t> slotWaits{0};
};

} // namespace chronolog

#endif
