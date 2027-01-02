#ifndef CHRONOLOG_STOP_ROUNDS_H
#define CHRONOLOG_STOP_ROUNDS_H
#include <RegistrationBackoff.h>
#include <RpcDeadline.h>
#include <chrono>
#include <csignal>
namespace chronolog::rpc
{
// When a daemon that was asked to stop tries again.
//
// A signal begins an attempt. An attempt has one or more rounds, each with its
// own shutdown_ms. A round that does not complete the stop is followed by
// another one without a new signal, because the deployment controller, and
// whoever else stops a daemon, sends SIGTERM once. What held the round up may
// end at any later time, often with nothing left running that would say so: a
// permit that comes after the deadline, a runtime whose cleanup ends after it.
//
// The attempt number belongs to the signal and stays the same in every round.
// The controller writes a grapher's stop evidence for one number, the recorded
// one plus one, before it sends the signal; a round that counted up would make
// that evidence invalid.
//
// A round that used all of its time is followed after 100 ms
// (RegistrationBackoff::First). One that failed early would fail again at once,
// so the pauses double up to 5 s (RegistrationBackoff::Cap).
//
// The caller passes the time, so a test drives this with its own clock.
class StopRounds
{
public:
    using Clock = RpcDeadline::Clock;
    enum class Begin
    {
        Wait,
        Round,  // The next round of the same attempt.
        Attempt // The first round after a new signal, or the first of all.
    };
    static constexpr Clock::duration LogInterval = std::chrono::minutes(1);

    // What to begin now. signals is the number of stop requests so far.
    Begin next(Clock::time_point now, sig_atomic_t signals)
    {
        if(round_ == 0 || signals != signals_)
        {
            signals_ = signals;
            round_ = 1;
            backoff_.succeeded();
            return Begin::Attempt;
        }
        if(now < next_)
            return Begin::Wait;
        ++round_;
        return Begin::Round;
    }
    // The round begun last did not complete the stop. usedItsTime: its deadline
    // has passed. Returns whether to log it: the first failure of an attempt,
    // then one per LogInterval.
    bool failed(Clock::time_point now, bool usedItsTime)
    {
        if(usedItsTime)
            backoff_.succeeded();
        next_ = now + (usedItsTime ? backoff_.delay() : backoff_.failed());
        if(round_ != 1 && now - logged_ < LogInterval)
            return false;
        logged_ = now;
        return true;
    }
    // Counted from 1 in each attempt.
    unsigned round() const noexcept { return round_; }

private:
    RegistrationBackoff backoff_;
    Clock::time_point next_{}, logged_{};
    sig_atomic_t signals_ = 0;
    unsigned round_ = 0;
};
} // namespace chronolog::rpc
#endif
