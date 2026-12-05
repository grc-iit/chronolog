#ifndef CHRONOLOG_VISOR_LEASE_TABLE_H
#define CHRONOLOG_VISOR_LEASE_TABLE_H

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "chronolog_types.h"

namespace chronolog
{

// The lease deadlines of the visor's acquisitions and client records (visor
// persistence, PR 2). Deadlines live only here, in memory; the catalog stores
// a lease's length, not its deadline, so a visor that starts gives every
// loaded acquisition and client a full lease.
//
// The table has its own mutex, never held across a call out of the table, so
// a renewal answers at once while a control action holds operationMutex.
// Renewals run on a ULT of the portal's renewal stream; the critical sections
// neither block nor yield, so the std::mutex cannot hold a ULT behind another
// ULT that yielded while holding it.
class VisorLeaseTable
{
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;

    struct ExpiredHold
    {
        StoryId story;
        ClientId client;
        std::string chronicle;
        std::string storyName;
    };

    explicit VisorLeaseTable(Now now = &Clock::now);

    // For tests: the clock deadlines are read against.
    void setClock(Now now);
    Clock::time_point now() const;

    // A full lease of `secs` from now for the client's hold on the story,
    // replacing any it had. Renewals extend it by the same length.
    void grant(StoryId, ClientId, std::string const& chronicle, std::string const& story, uint32_t secs);
    void remove(StoryId, ClientId);
    bool holds(StoryId, ClientId) const;

    // A full lease of `secs` from now for the client's record. A record with
    // no holds left expires at its own deadline.
    void addClient(ClientId, uint32_t secs);
    // The client's record and every hold it has.
    void removeClient(ClientId);
    bool knows(ClientId) const;

    // Extends the client's record and each listed hold it has by a full
    // lease. Stories the client holds no lease for go to notHeld. A client
    // the table does not know gets CL_ERR_NO_CONNECTION with every listed
    // story in notHeld.
    int renew(ClientId, std::vector<StoryId> const& stories, std::vector<StoryId>& notHeld);

    // The holds whose deadline has passed, and the clients whose deadline has
    // passed with no hold left. Nothing is removed: claim each one first.
    void expired(std::vector<ExpiredHold>& holds, std::vector<ClientId>& clients) const;

    // Removes a still-expired hold and returns its lease duration for a retry.
    // A renewal, repeated acquire or release can make the claim empty.
    std::optional<uint32_t> claimHold(StoryId, ClientId);
    // The same for a client record with no hold left.
    std::optional<uint32_t> claimClient(ClientId);

    // A claimed expiry that could not be carried out, such as a failed
    // commit: the entry comes back, due again after `delay`.
    void retryHold(ExpiredHold const&, uint32_t secs, Clock::duration delay);
    void retryClient(ClientId, uint32_t secs, Clock::duration delay);

    // The earliest deadline, or time_point::max() when the table is empty.
    Clock::time_point nextDeadline() const;

private:
    struct Hold
    {
        Clock::time_point deadline;
        uint32_t secs;
        std::string chronicle;
        std::string story;
    };
    struct Record
    {
        Clock::time_point deadline;
        uint32_t secs;
        std::size_t holds = 0;
    };
    using HoldKey = std::pair<ClientId, StoryId>;

    Clock::time_point after(uint32_t secs) const;
    void eraseHoldLocked(std::map<HoldKey, Hold>::iterator);

    mutable std::mutex mutex_;
    Now now_;
    // By client first, so a client's holds are one range.
    std::map<HoldKey, Hold> holds_;
    std::map<ClientId, Record> clients_;
};

} // namespace chronolog

#endif // CHRONOLOG_VISOR_LEASE_TABLE_H
