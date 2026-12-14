#include <AdmissionWindow.h>
#include <gtest/gtest.h>
#include <thallium.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace
{

using chronolog::Admission;
using chronolog::AdmissionWindow;
using chronolog::IngestWindowMode;
using namespace std::chrono_literals;

constexpr auto maxTime = std::numeric_limits<uint64_t>::max();

TEST(AdmissionWindow, StartsAtClockFloorInBothModes)
{
    for(auto mode: {IngestWindowMode::Reject, IngestWindowMode::Off})
    {
        AdmissionWindow window(mode, 10, 20, [] { return 100; });
        EXPECT_EQ(window.mode(), mode);
        EXPECT_EQ(window.floor(), 90u);
    }
}

TEST(AdmissionWindow, IncludesBothBounds)
{
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [] { return 100; });
    std::array<Admission, 4> const decisions = {window.check(89).first,
                                                window.check(90).first,
                                                window.check(120).first,
                                                window.check(121).first};
    EXPECT_EQ(std::count(decisions.begin(), decisions.end(), Admission::Admitted), 2);
    EXPECT_EQ(std::count(decisions.begin(), decisions.end(), Admission::TooLate), 1);
    EXPECT_EQ(std::count(decisions.begin(), decisions.end(), Admission::TooEarly), 1);
    EXPECT_EQ(decisions[0], Admission::TooLate);
    EXPECT_EQ(decisions[1], Admission::Admitted);
    EXPECT_EQ(decisions[2], Admission::Admitted);
    EXPECT_EQ(decisions[3], Admission::TooEarly);
}

TEST(AdmissionWindow, ClockRollbackDoesNotLowerFloor)
{
    uint64_t now = 100;
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [&] { return now; });
    now = 110;
    EXPECT_EQ(window.check(99).first, Admission::TooLate);
    now = 90;
    EXPECT_EQ(window.raiseToClock(), 100u);
    EXPECT_EQ(window.check(99).first, Admission::TooLate);
    EXPECT_EQ(window.check(100).first, Admission::Admitted);

    window.raiseFloor(150);
    window.raiseFloor(120);
    EXPECT_EQ(window.raiseToClock(), 150u);
    EXPECT_EQ(window.check(149).first, Admission::TooLate);
}

TEST(AdmissionWindow, BoundsSaturateAtTimestampLimits)
{
    uint64_t now = 3;
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [&] { return now; });
    EXPECT_EQ(window.floor(), 0u);
    EXPECT_EQ(window.check(0).first, Admission::Admitted);
    now = maxTime - 1;
    EXPECT_EQ(window.check(maxTime).first, Admission::Admitted);
    window.raiseFloor(maxTime);
    EXPECT_EQ(window.check(maxTime - 1).first, Admission::TooLate);
    EXPECT_EQ(window.check(maxTime).first, Admission::Admitted);
    EXPECT_EQ(window.floor(), maxTime);
}

TEST(AdmissionWindow, OffAdmitsAndCountsWouldBeRefusals)
{
    AdmissionWindow window(IngestWindowMode::Off, 10, 20, [] { return 100; });
    Admission lateClass{}, insideClass{}, earlyClass{};
    auto late = window.check(89, &lateClass);
    auto inside = window.check(100, &insideClass);
    auto early = window.check(121, &earlyClass);
    EXPECT_EQ(late.first, Admission::Admitted);
    EXPECT_EQ(inside.first, Admission::Admitted);
    EXPECT_EQ(early.first, Admission::Admitted);
    EXPECT_EQ(window.lowestRegistered(), maxTime);
    // The would-be refusals are reported through the classification.
    EXPECT_EQ(lateClass, Admission::TooLate);
    EXPECT_EQ(insideClass, Admission::Admitted);
    EXPECT_EQ(earlyClass, Admission::TooEarly);
}

TEST(AdmissionWindow, OffReturnsTheClassificationFromItsSingleClockSample)
{
    auto now = uint64_t{99};
    AdmissionWindow window(IngestWindowMode::Off, 10, 20, [&] { return ++now; });
    auto classification = Admission::Admitted;
    EXPECT_EQ(window.check(90, &classification).first, Admission::Admitted);
    EXPECT_EQ(classification, Admission::TooLate);
    EXPECT_EQ(now, 101u);
    EXPECT_EQ(window.check(123, &classification).first, Admission::Admitted);
    EXPECT_EQ(classification, Admission::TooEarly);
    EXPECT_EQ(now, 102u);
    EXPECT_EQ(window.check(103, &classification).first, Admission::Admitted);
    EXPECT_EQ(classification, Admission::Admitted);
    EXPECT_EQ(window.lowestRegistered(), maxTime);
}

TEST(AdmissionWindow, ConcurrentChecksRespectPublishedFloor)
{
    constexpr unsigned threadCount = 16;
    constexpr unsigned iterations = 256;
    std::atomic<uint64_t> admitted{0};
    std::atomic<uint64_t> tooLate{0};
    std::atomic<uint64_t> tooEarly{0};
    std::atomic<uint64_t> now{100};
    std::atomic<unsigned> ready{0};
    AdmissionWindow window(IngestWindowMode::Reject, 10, maxTime, [&] { return now.load(); });
    std::vector<std::thread> writers;
    for(unsigned i = 0; i < threadCount; ++i)
    {
        writers.emplace_back(
                [&]
                {
                    ready.fetch_add(1);
                    while(ready.load() != threadCount) { std::this_thread::yield(); }
                    auto previous = window.floor();
                    for(unsigned j = 0; j < iterations; ++j)
                    {
                        now.fetch_add(1);
                        auto observed = window.floor();
                        EXPECT_GE(observed, previous);
                        auto const late = window.check(observed - 1).first;
                        auto const early = window.check(maxTime).first;
                        EXPECT_EQ(late, Admission::TooLate);
                        EXPECT_EQ(early, Admission::Admitted);
                        tooLate.fetch_add(late == Admission::TooLate);
                        admitted.fetch_add(early == Admission::Admitted);
                        tooEarly.fetch_add(early == Admission::TooEarly);
                        previous = window.floor();
                        EXPECT_GE(previous, observed);
                    }
                });
    }
    for(auto& writer: writers) writer.join();
    EXPECT_EQ(admitted.load(), threadCount * iterations);
    EXPECT_EQ(tooLate.load(), threadCount * iterations);
    EXPECT_EQ(tooEarly.load(), 0u);
    EXPECT_EQ(window.floor(), 90u + threadCount * iterations);
    EXPECT_EQ(window.lowestRegistered(), maxTime);
}

TEST(AdmissionWindow, ScanHoldsSealUntilTicketIsReleased)
{
    uint64_t now = 100;
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [&] { return now; });
    now = 105;
    auto first = window.check(95);
    ASSERT_EQ(first.first, Admission::Admitted);
    now = 200;
    EXPECT_EQ(window.raiseToClock(), 190u);
    auto second = window.check(200);
    ASSERT_EQ(second.first, Admission::Admitted);
    EXPECT_EQ(window.lowestRegistered(), 90u);
    first.second.release();
    EXPECT_EQ(window.lowestRegistered(), 190u);
    second.second.release();
    EXPECT_EQ(window.lowestRegistered(), maxTime);
    EXPECT_EQ(window.check(95).first, Admission::TooLate);
}

TEST(AdmissionWindow, ConcurrentScanNeverReturnsBelowConstructionFloor)
{
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [] { return 100; });
    const auto initialFloor = window.floor();
    std::atomic<bool> checking{true};
    std::thread writer(
            [&]
            {
                for(unsigned i = 0; i < 4096; ++i) window.check(100);
                checking.store(false);
            });
    auto lowest = maxTime;
    while(checking.load()) lowest = std::min(lowest, window.lowestRegistered());
    writer.join();
    EXPECT_GE(lowest, initialFloor);
}

TEST(AdmissionWindow, CheckInProgressHoldsScanAndReadsRaisedFloor)
{
    std::atomic<uint64_t> now{100};
    std::atomic<bool> pauseCheck{false};
    std::promise<void> inClock;
    std::promise<void> resume;
    auto waitForResume = resume.get_future();
    AdmissionWindow window(IngestWindowMode::Reject,
                           10,
                           20,
                           [&]
                           {
                               if(pauseCheck.exchange(false))
                               {
                                   inClock.set_value();
                                   waitForResume.wait();
                               }
                               return now.load();
                           });

    pauseCheck.store(true);
    auto check = std::async(std::launch::async, [&] { return window.check(95); });
    inClock.get_future().wait();
    now.store(200);
    EXPECT_EQ(window.raiseToClock(), 190u);
    EXPECT_EQ(window.lowestRegistered(), 90u);
    now.store(100);
    resume.set_value();
    auto refused = check.get();
    EXPECT_EQ(refused.first, Admission::TooLate);
    EXPECT_EQ(window.lowestRegistered(), maxTime);
}

TEST(AdmissionWindow, TicketMovesReleaseAndDestruction)
{
    using Ticket = AdmissionWindow::Ticket;
    static_assert(!std::is_copy_constructible_v<Ticket> && !std::is_copy_assignable_v<Ticket>);
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [] { return 100; });
    {
        auto first = window.check(100);
        window.raiseFloor(95);
        auto second = window.check(100);
        Ticket moved(std::move(second.second));
        second.second.release();
        first.second = std::move(moved);
        EXPECT_EQ(window.lowestRegistered(), 95u);

        auto refused = window.check(121);
        EXPECT_EQ(refused.first, Admission::TooEarly);
        EXPECT_EQ(window.lowestRegistered(), 95u);
        window.raiseFloor(99);
        auto replacement = window.check(100);
        second.second.release();
        moved.release();
        first.second.release();
        first.second.release();
        EXPECT_EQ(window.lowestRegistered(), 99u);
        refused.second.release();
        EXPECT_EQ(window.lowestRegistered(), 99u);
    }
    EXPECT_EQ(window.lowestRegistered(), maxTime);
}

TEST(AdmissionWindow, ThrowingClockReleasesSlot)
{
    bool fail = false;
    AdmissionWindow window(IngestWindowMode::Reject,
                           10,
                           20,
                           [&]() -> uint64_t
                           {
                               if(fail)
                                   throw std::runtime_error("clock failed");
                               return 100;
                           });
    fail = true;
    EXPECT_THROW(window.check(100), std::runtime_error);
    EXPECT_EQ(window.lowestRegistered(), maxTime);
    fail = false;
    EXPECT_EQ(window.check(100).first, Admission::Admitted);
}

std::vector<AdmissionWindow::Ticket> fillSlots(AdmissionWindow& window)
{
    std::vector<AdmissionWindow::Ticket> tickets;
    // Fill the fixed array so the next check must wait for a release.
    for(unsigned i = 0; i < 64; ++i)
    {
        auto [result, ticket] = window.check(100);
        EXPECT_EQ(result, Admission::Admitted);
        tickets.push_back(std::move(ticket));
    }
    return tickets;
}

TEST(AdmissionWindow, FullSlotsWaitOnNativeThread)
{
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [] { return 100; });
    auto tickets = fillSlots(window);
    std::promise<void> entering;
    auto waiter = std::async(std::launch::async,
                             [&]
                             {
                                 entering.set_value();
                                 return window.check(100);
                             });
    entering.get_future().wait();
    EXPECT_EQ(waiter.wait_for(10ms), std::future_status::timeout);
    tickets.pop_back();
    EXPECT_EQ(waiter.get().first, Admission::Admitted);
}

TEST(AdmissionWindow, FullSlotsYieldToReleaserOnSameArgobotsStream)
{
    thallium::abt argobots;
    AdmissionWindow window(IngestWindowMode::Reject, 10, 20, [] { return 100; });
    auto tickets = fillSlots(window);
    EXPECT_EQ(window.counts().slot_waits, 0u);
    auto stream = thallium::xstream::create();
    std::atomic<bool> waiterEntered{false};
    bool released = false;
    auto waiter = stream->make_thread(
            [&]
            {
                waiterEntered.store(true);
                EXPECT_EQ(window.check(100).first, Admission::Admitted);
                EXPECT_TRUE(released);
            });
    while(!waiterEntered.load()) { thallium::thread::yield(); }
    auto releaser = stream->make_thread(
            [&]
            {
                // Let the waiter retry while the slots are still full.
                thallium::thread::yield();
                released = true;
                tickets.pop_back();
            });
    waiter->join();
    releaser->join();
    stream->join();
    EXPECT_EQ(window.counts().slot_waits, 1u);
}

} // namespace
