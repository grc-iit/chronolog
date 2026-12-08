#ifndef CHRONOLOG_LEASE_RENEWAL_H
#define CHRONOLOG_LEASE_RENEWAL_H
#include <RenewAcquisitionsResponseMsg.h>
#include <chronolog_types.h>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>
namespace chronolog
{
// A story whose acquire the Visor confirmed, as the renewal thread lists it.
// The generation names the story handle, so an answer about a handle that a
// release and a new acquire replaced since the renewal was sent changes
// nothing.
struct HeldStory
{
    StoryId story;
    uint64_t generation;
};
// The thread that keeps a connected client's acquisitions and client record
// alive at the Visor. From start (a confirmed Connect) to stop (a confirmed
// Disconnect or the client's shutdown) it sends one RenewAcquisitions every
// third of the shortest lease the Visor answered, naming every story the
// client holds, or none. It never takes the metadata lock: the stories come
// from the story handles. A renewal that fails or is not answered changes
// nothing and the next one goes out an interval later. A story the answer
// names is marked as no longer held.
//
// The renewal answer carries no lease. A Visor restarted with a shorter lease
// gives each acquisition it loads the longer of its stored and configured
// lease, so the holds survive at the old interval, and so does the record of
// a client that has holds. A client with no holds renewing at the old
// interval can lose its record until an acquire answer (observeLease) gives
// it the new length.
//
// An answer of CL_ERR_NO_CONNECTION means the Visor has no record of the
// client. It is logged once per start; the client does not reconnect by
// itself: Disconnect and then Connect register it again.
class LeaseRenewal
{
public:
    using Clock = std::chrono::steady_clock;
    // Sends one renewal and returns the answer, or nothing if there was none.
    using Send = std::function<std::optional<RenewAcquisitionsResponseMsg>(ClientId, std::vector<StoryId> const&)>;
    using List = std::function<std::vector<HeldStory>()>;
    using MarkNotHeld = std::function<void(std::vector<HeldStory> const&)>;
    // The lease assumed until the Visor answers one: 300 s, renewed every 100 s.
    static constexpr std::chrono::milliseconds DefaultLease{300000};
    LeaseRenewal(Send, List, MarkNotHeld);
    LeaseRenewal(LeaseRenewal const&) = delete;
    LeaseRenewal& operator=(LeaseRenewal const&) = delete;
    ~LeaseRenewal();
    // Starts renewing for this client, the first renewal one interval from
    // now. A lease of zero is the default. Waits for a thread stopped earlier
    // to finish its renewal.
    void start(ClientId, std::chrono::milliseconds lease);
    // A lease from an acquire answer; a shorter one shortens the interval at
    // once.
    void observeLease(std::chrono::milliseconds lease);
    // Asks the thread to end without waiting for it; an answer that arrives
    // after this is ignored.
    void stop() noexcept;
    // Stops and waits for the thread, at most for the renewal it is sending.
    void join();
    bool running() const;

private:
    void loop(uint64_t epoch);
    Send send_;
    List list_;
    MarkNotHeld markNotHeld_;
    mutable std::mutex mutex_;
    std::condition_variable wake_;
    bool stopped_ = true;
    uint64_t epoch_ = 0;
    ClientId client_ = 0;
    bool reportedNoConnection_ = false;
    Clock::duration lease_ = DefaultLease;
    Clock::time_point last_{};
    Clock::time_point next_{};
    std::thread thread_;
};
} // namespace chronolog
#endif
