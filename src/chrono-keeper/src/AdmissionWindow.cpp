#include <AdmissionWindow.h>

#include <abt.h>

#include <algorithm>
#include <chrono>
#include <thread>

namespace chronolog
{
namespace
{

uint64_t systemClockNanoseconds()
{
    auto elapsed = std::chrono::system_clock::now().time_since_epoch();
    return elapsed <= decltype(elapsed)::zero()
                   ? 0
                   : static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
}

void yieldForSlot()
{
    ABT_unit_type type;
    if(ABT_initialized() == ABT_SUCCESS && ABT_self_get_type(&type) == ABT_SUCCESS && type == ABT_UNIT_TYPE_THREAD)
    {
        ABT_self_yield();
        return;
    }
    std::this_thread::yield();
}

} // namespace

AdmissionWindow::AdmissionWindow(IngestMode mode, uint64_t late_ns, uint64_t early_ns, Clock clock_source)
    : ingestMode(mode)
    , lateNs(late_ns)
    , earlyNs(early_ns)
    , clock(clock_source ? std::move(clock_source) : Clock(systemClockNanoseconds))
    , admissionFloor(clockFloor(clock()))
{}

AdmissionWindow::Ticket::Ticket(Ticket&& other) noexcept
    : slot(std::exchange(other.slot, nullptr))
{}

AdmissionWindow::Ticket& AdmissionWindow::Ticket::operator=(Ticket&& other) noexcept
{
    if(this != &other)
    {
        release();
        slot = std::exchange(other.slot, nullptr);
    }
    return *this;
}

AdmissionWindow::Ticket::~Ticket() { release(); }

void AdmissionWindow::Ticket::release() noexcept
{
    if(auto* registration = std::exchange(slot, nullptr))
    {
        // A scan that sees this SC reset acquires the preceding enqueue.
        registration->floorSeen.store(noRegistration, std::memory_order_seq_cst);
        // Pass the enqueue to the next claimant before it republishes the slot.
        registration->claimed.store(false, std::memory_order_release);
    }
}

AdmissionWindow::Ticket AdmissionWindow::takeSlot()
{
    bool waited = false;
    for(;;)
    {
        for(auto& slot: slots)
        {
            if(slot.claimed.load(std::memory_order_relaxed))
                continue;
            bool unclaimed = false;
            // Acquire the previous holder's enqueue through its release of claimed.
            if(slot.claimed.compare_exchange_strong(unclaimed, true, std::memory_order_acquire))
            {
                // A scan that passes this slot before publication precedes the
                // check's authoritative floor load in the SC order.
                slot.floorSeen.store(floor(), std::memory_order_seq_cst);
                return Ticket(slot);
            }
        }
        if(!waited)
        {
            slotWaits.fetch_add(1, std::memory_order_relaxed);
            waited = true;
        }
        yieldForSlot();
    }
}

std::pair<Admission, AdmissionWindow::Ticket> AdmissionWindow::check(uint64_t event_time, Admission* classification)
{
    auto ticket = takeSlot();
    auto now = clock();
    // This SC read sees the raised floor of a seal pass that scanned before publication.
    auto seen = floor();
    // Keep the observed floor in the scan's SC order until the ticket is released.
    ticket.slot->floorSeen.store(seen, std::memory_order_seq_cst);
    auto lower = raiseFloorAtLeast(seen, clockFloor(now));
    auto upper = now + std::min(earlyNs, noRegistration - now);

    auto result = Admission::Admitted;
    if(event_time < lower)
    {
        tooLate.fetch_add(1, std::memory_order_relaxed);
        result = Admission::TooLate;
    }
    else if(event_time > upper)
    {
        tooEarly.fetch_add(1, std::memory_order_relaxed);
        result = Admission::TooEarly;
    }

    if(classification)
        *classification = result;
    if(ingestMode == IngestMode::Off)
        result = Admission::Admitted;
    if(result == Admission::Admitted)
        admitted.fetch_add(1, std::memory_order_relaxed);
    if(ingestMode == IngestMode::Off || result != Admission::Admitted)
        ticket.release();
    return {result, std::move(ticket)};
}

uint64_t AdmissionWindow::raiseToClock()
{
    auto now = clock();
    return raiseFloorAtLeast(floor(), clockFloor(now));
}

uint64_t AdmissionWindow::lowestRegistered() const
{
    // If this scan passes a slot before its publication, the check's floor
    // load follows the seal pass's raise in the sequentially consistent order.
    auto lowest = noRegistration;
    for(auto const& slot: slots) lowest = std::min(lowest, slot.floorSeen.load(std::memory_order_seq_cst));
    return lowest;
}

uint64_t AdmissionWindow::floor() const { return admissionFloor.load(std::memory_order_seq_cst); }

void AdmissionWindow::raiseFloor(uint64_t at_least) { raiseFloorAtLeast(floor(), at_least); }

uint64_t AdmissionWindow::clockFloor(uint64_t now) const { return now - std::min(now, lateNs); }

uint64_t AdmissionWindow::raiseFloorAtLeast(uint64_t observed, uint64_t at_least)
{
    while(observed < at_least)
    {
        if(admissionFloor.compare_exchange_weak(observed, at_least, std::memory_order_seq_cst))
            return at_least;
    }
    return observed;
}

AdmissionWindow::Counts AdmissionWindow::counts() const
{
    return {admitted.load(std::memory_order_relaxed),
            tooLate.load(std::memory_order_relaxed),
            tooEarly.load(std::memory_order_relaxed),
            slotWaits.load(std::memory_order_relaxed)};
}

} // namespace chronolog
