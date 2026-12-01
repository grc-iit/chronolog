#ifndef CHRONOLOG_REGISTRATION_BACKOFF_H
#define CHRONOLOG_REGISTRATION_BACKOFF_H
#include <algorithm>
#include <chrono>
#include <optional>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>
namespace chronolog
{
// The delay before the next registration attempt after one failed: 100 ms,
// doubling to 5 s, back to 100 ms once a registration succeeds.
class RegistrationBackoff
{
public:
    using Duration = std::chrono::milliseconds;
    static constexpr Duration First{100};
    static constexpr Duration Cap{5000};
    Duration delay() const { return delay_; }
    // Returns the delay to wait after this failure, and doubles the next one.
    Duration failed()
    {
        Duration const current = delay_;
        delay_ = std::min(delay_ * 2, Cap);
        return current;
    }
    void succeeded() { delay_ = First; }

private:
    Duration delay_ = First;
};

// When a keeper, grapher or player sends its stats and registers again. The
// caller passes the time, so a test drives it with its own clock.
//
// - A stats message the visor answers with CL_ERR_NOT_REGISTERED (a visor that
//   does not know the process, such as one that was relaunched) is followed at
//   once by a registration.
// - A stats message or registration the visor does not answer (a visor that is
//   down, or slow) is followed by another stats message after the next
//   RegistrationBackoff delay, until the visor answers one. A visor that is
//   back answers CL_ERR_NOT_REGISTERED, and the process registers. A visor
//   that never went away, or that took the registration, answers CL_SUCCESS:
//   it is not sent a second registration, which it would take for a restarted
//   process.
// - A registration the visor refuses, as one in its managed stop does
//   (CL_ERR_UNKNOWN), is not retried: the stats message one interval later
//   asks again, so a visor relaunched after the refusal still gets the
//   registration. Any other stats answer also keeps the 10 s schedule.
// - Answered successes reset the backoff.
class RegistrationMonitor
{
public:
    using Clock = std::chrono::steady_clock;
    enum Step
    {
        Wait,
        SendStats,
        Register
    };
    explicit RegistrationMonitor(Clock::time_point now, Clock::duration statsInterval = std::chrono::seconds(10))
        : interval_(statsInterval)
        , next_(now)
    {}
    // The call in flight, or Wait when none is.
    Step inFlight() const { return inFlight_; }
    // The next call is a registration (the visor said it does not know us).
    bool registering() const { return registering_; }
    // Calls in a row the visor did not answer.
    unsigned unanswered() const { return unanswered_; }
    Clock::time_point nextAt() const { return next_; }
    // What the caller should start now; nothing while a call is in flight.
    Step due(Clock::time_point now) const
    {
        if(inFlight_ != Wait || now < next_)
            return Wait;
        return registering_ ? Register : SendStats;
    }
    // The call due was admitted (CL_SUCCESS), or could not be admitted
    // locally: nothing reached the visor, so it is due again after the next
    // backoff delay.
    void started(Clock::time_point now, int admitted)
    {
        if(admitted == CL_SUCCESS)
            inFlight_ = registering_ ? Register : SendStats;
        else
            next_ = now + backoff_.failed();
    }
    // answered: the visor replied with status. Otherwise status is the local
    // outcome of a call that got no reply.
    void statsSettled(Clock::time_point now, int status, bool answered)
    {
        inFlight_ = Wait;
        if(!answered)
            return noAnswer(now);
        unanswered_ = 0;
        if(status == CL_ERR_NOT_REGISTERED)
        {
            registering_ = true;
            next_ = now;
            return;
        }
        if(status == CL_SUCCESS)
            backoff_.succeeded();
        next_ = now + interval_;
    }
    void registrationSettled(Clock::time_point now, int status, bool answered)
    {
        inFlight_ = Wait;
        registering_ = false; // Whatever happened, the next stats message asks again.
        if(!answered)
            return noAnswer(now);
        unanswered_ = 0;
        if(status == CL_SUCCESS)
            backoff_.succeeded();
        next_ = now + interval_;
    }

private:
    void noAnswer(Clock::time_point now)
    {
        ++unanswered_;
        next_ = now + backoff_.failed();
    }
    Clock::duration interval_;
    Clock::time_point next_;
    RegistrationBackoff backoff_;
    unsigned unanswered_ = 0;
    Step inFlight_ = Wait;
    bool registering_ = false; // The startup registration succeeded.
};

// One pass of a main loop: settles the call that finished and starts the one
// that is due. Client is a KeeperRegistryClient, GrapherRegistryClient or
// PlayerRegistryClient; neither call waits for the visor.
template <class Client, class StatsMsg, class RegistrationMsg>
void pumpRegistration(RegistrationMonitor& monitor,
                      Client& client,
                      StatsMsg const& stats,
                      RegistrationMsg const& registration,
                      char const* component)
{
    auto now = RegistrationMonitor::Clock::now();
    if(monitor.inFlight() == RegistrationMonitor::SendStats)
    {
        if(auto reply = client.take_stats_reply())
        {
            unsigned const unanswered = monitor.unanswered();
            monitor.statsSettled(now, reply->status, reply->answered);
            if(!reply->answered && unanswered == 0)
                LOG_WARNING("[{}] ChronoVisor did not answer the stats message (status {}); trying again with backoff",
                            component,
                            reply->status);
            else if(reply->answered && reply->status == CL_ERR_NOT_REGISTERED)
                LOG_WARNING("[{}] ChronoVisor does not know this process; registering again", component);
            else if(reply->answered && reply->status != CL_SUCCESS)
                LOG_INFO("[{}] ChronoVisor answered the stats message with status {}", component, reply->status);
            else if(reply->answered && unanswered > 0)
                LOG_INFO("[{}] ChronoVisor answered again after {} calls without an answer", component, unanswered);
        }
    }
    else if(monitor.inFlight() == RegistrationMonitor::Register)
    {
        if(auto reply = client.take_register_reply())
        {
            monitor.registrationSettled(now, reply->status, reply->answered);
            if(reply->answered && reply->status == CL_SUCCESS)
                LOG_INFO("[{}] Registered again with ChronoVisor", component);
            else if(reply->answered)
                LOG_WARNING("[{}] ChronoVisor refused the registration (status {}); asking again with the next stats "
                            "message",
                            component,
                            reply->status);
            else
                LOG_WARNING("[{}] Registration got no answer (status {}); trying again with backoff",
                            component,
                            reply->status);
        }
    }
    switch(monitor.due(now))
    {
        case RegistrationMonitor::SendStats:
            monitor.started(now, client.start_stats_msg(stats));
            break;
        case RegistrationMonitor::Register:
            monitor.started(now, client.start_register_again_msg(registration));
            break;
        case RegistrationMonitor::Wait:
            break;
    }
}
} // namespace chronolog
#endif
