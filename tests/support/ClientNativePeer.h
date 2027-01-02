#ifndef CHRONOLOG_TEST_CLIENT_NATIVE_PEER_H
#define CHRONOLOG_TEST_CLIENT_NATIVE_PEER_H
#include <ClientConfiguration.h>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <stdexcept>
#include <string>
#include <thread>
#include <fcntl.h>
#include <poll.h>
#include <spawn.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
extern char** environ;
namespace chronolog::test
{
struct PeerEvent
{
    uint64_t time = 0;
    uint64_t storyId = 0;
    uint64_t clientId = 0, size = 0;
    char last = 0;
    uint32_t eventIndex = 0;
    unsigned route = 0;
    char durable = 0; // sent by record_event_durable
    char record[128]{};
};
struct PeerHoldingBack
{
    char keeper[96]{};
    uint8_t reason = 0;
};
// These snapshots are enabled only by tests that issue serial requests.
struct PeerPredicate
{
    std::atomic<std::size_t> size{0};
    char bytes[1024]{};

    std::string snapshot() const { return std::string(bytes, size.load()); }
};
struct PeerFieldsBlock
{
    std::size_t size = 0;
    char bytes[256]{};
};
enum class TaskClaimRpc
{
    Claim,
    Extend,
    Finish,
    Release,
    TakeOver,
    List,
    Count
};

enum class TaskClaimReplyFormat
{
    Full,
    Empty,
    StatusOnly
};

class PeerTaskClaimBytes
{
public:
    void store(std::string const& bytes)
    {
        while(access_.test_and_set(std::memory_order_acquire)) std::this_thread::yield();
        size_ = bytes.size() <= bytes_.size() ? bytes.size() : 0;
        std::memcpy(bytes_.data(), bytes.data(), size_);
        access_.clear(std::memory_order_release);
    }

    std::string load()
    {
        decltype(bytes_) copy;
        while(access_.test_and_set(std::memory_order_acquire)) std::this_thread::yield();
        auto size = size_;
        std::memcpy(copy.data(), bytes_.data(), size);
        access_.clear(std::memory_order_release);
        return {copy.data(), size};
    }

private:
    std::atomic_flag access_ = ATOMIC_FLAG_INIT;
    std::size_t size_ = 0;
    std::array<char, 8192> bytes_{};
};

// These controls apply only to the named RPC. The next dropReplies requests
// are left unanswered until peer shutdown frees their Mercury handles. calls
// includes dropped requests. lastRequest() gives the arguments in RPC order
// (including ClientId) as a cereal binary tuple. It returns an empty string
// before any request or if one exceeds 8 KiB. Store a cereal TaskClaimReply
// or TaskClaimList in replyOverride to replace the whole reply, including
// status. Store an empty string to use the default reply again.
struct PeerTaskClaimRpc
{
    std::atomic<int> status{0};
    std::atomic<unsigned> delayMs{0}, dropReplies{0}, calls{0};
    std::atomic<TaskClaimReplyFormat> replyFormat{TaskClaimReplyFormat::Full};
    PeerTaskClaimBytes replyOverride;

    void saveRequest(std::string const& bytes) { last_.store(bytes); }
    std::string lastRequest() { return last_.load(); }

private:
    PeerTaskClaimBytes last_;
};

struct PeerState
{
    std::atomic<bool> stop{false}, delay{false}, roster{false}, blockRecords{false}, blockAcquires{false};
    std::array<PeerTaskClaimRpc, static_cast<std::size_t>(TaskClaimRpc::Count)> taskClaims;
    PeerTaskClaimRpc& taskClaim(TaskClaimRpc rpc) { return taskClaims[static_cast<std::size_t>(rpc)]; }
    std::atomic<bool> registryFaithful{false};
    std::atomic<uint64_t> registeredClient{0};
    std::atomic<unsigned> liveAcquisitions{0};
    std::atomic<bool> delayConnect{false}, delayDisconnect{false}, dropRecordReply{false};
    std::atomic<unsigned> connectDelayMs{150}, disconnectDelayMs{150};
    std::atomic<unsigned> keeperCount{3}, sequenceCalls{0}, payloadCalls{0}, sequenceReplies{0}, payloadReplies{0},
            releases{0};
    std::atomic<int> sequenceDelayMs{0}, payloadDelayMs{0};
    std::atomic<unsigned> delaySequenceMask{7};
    std::atomic<bool> blockSequences{false}, dropSequences{false}, dropPayloads{false}, shortPayloads{false};
    std::atomic<int> acquireStatus{0}, recordStatus{0}, recordDelayMs{0};
    std::atomic<unsigned> connects{0}, disconnects{0}, acquisitions{0}, destroys{0}, records{0};
    // AcquireExistingStory requests; acquisitions counts AcquireStory alone
    std::atomic<unsigned> existingAcquisitions{0};
    std::atomic<unsigned> storyGeneration{1}, destroyedGeneration{0}, eventCount{0};
    // record_event_durable: the status it answers, how many requests to leave
    // unanswered, and the names of the last one
    std::atomic<int> durableStatus{0}, durableDelayMs{0};
    std::atomic<unsigned> durableCalls{0}, durableDropReplies{0};
    char durableChronicle[32]{}, durableStory[32]{};
    // RenewAcquisitions: the lease Connect and AcquireStory answer, the status
    // and delay of the renewal answer, whether it names every story sent as
    // not held, and what the renewals carried (the first 8 arrival times, on
    // the steady clock)
    std::atomic<unsigned> leaseSecs{0}, renewals{0}, renewalReplies{0}, lastRenewalSize{0};
    std::atomic<int> renewalStatus{0}, renewalDelayMs{0};
    std::atomic<bool> renewNotHeld{false};
    std::atomic<uint64_t> lastRenewalStory{0};
    std::atomic<int64_t> renewalTimesNs[8]{};
    std::atomic_flag eventWriter = ATOMIC_FLAG_INIT;
    PeerEvent events[16];
    // story_playback_request: when replayEnabled is true, AcquireStory returns
    // this peer as the story's player and story_playback_request answers with a
    // PlaybackQueryResponse built from these fields.
    std::atomic<bool> replayEnabled{false};
    std::atomic<bool> replayComplete{true};
    std::atomic<bool> replayDropResponse{false};
    std::atomic<bool> replayBadAck{false};
    std::atomic<uint64_t> replayCompleteThrough{0};
    // Tests can supply event times and apply the requested half-open range.
    std::atomic<bool> replayFilterRange{false};
    uint64_t replayTimes[16]{};
    std::atomic<unsigned> replayEventCount{0};
    std::atomic<unsigned> replayHoldingBackCount{0};
    std::atomic<unsigned> replayCalls{0};
    PeerHoldingBack replayHoldingBack[8];
    std::atomic<bool> captureReadPredicates{false}, refuseReadPredicate{false};
    PeerPredicate replayPredicate, tailPredicate;
    PeerFieldsBlock replayFields[16];
    // story_tail_request. The reply's events, status, next and frontier come
    // from the tail* fields. complete, complete_through and holding_back come
    // from the replay fields above; a tail caller ignores complete and
    // complete_through.
    std::atomic<unsigned> tailCalls{0};
    // Incremented after the scalar ACK, before a held bulk response.
    std::atomic<unsigned> tailAcks{0};
    std::atomic<unsigned> tailEventCount{0};
    std::atomic<int> tailStatus{0};
    std::atomic<uint64_t> tailFrontier{0};
    std::atomic<uint64_t> tailNextTime{0};
    std::atomic<uint64_t> tailNextClient{0};
    std::atomic<unsigned> tailNextIndex{0};
    std::atomic<bool> tailNextHasId{false};
    std::atomic<unsigned> tailMaxEvents{0};
    std::atomic<uint64_t> tailAfterTime{0};
    std::atomic<uint64_t> tailAfterClient{0};
    std::atomic<unsigned> tailAfterIndex{0};
    std::atomic<bool> tailAfterHasId{false};
    std::atomic<bool> tailHoldResponse{false};
    std::atomic<bool> tailDropResponse{false};
    std::atomic<bool> tailBadAck{false};
    std::atomic<bool> tailSendStalePageFirst{false};
    // Milliseconds the bulk response waits after the ACK.
    std::atomic<unsigned> tailReplyDelayMs{0};
    // While above zero, a call takes one and its response has no events
    // and next = FromTime(tailEmptyNextTime).
    std::atomic<unsigned> tailEmptyReplies{0};
    std::atomic<uint64_t> tailEmptyNextTime{0};
    // When gilGateTicks is non-zero, a handler snapshots gilBeats on arrival
    // and does not answer until the counter has advanced that many times, or
    // gilGateTimeoutMs has passed. gil_beat from the Python counter thread is
    // the only thing that advances gilBeats. A wait that holds the GIL cannot.
    std::atomic<uint64_t> gilBeats{0};
    std::atomic<unsigned> gilGateTicks{0};
    std::atomic<unsigned> gilGateTimeoutMs{0};
    std::atomic<unsigned> gilGateTimeouts{0};
    // Prefix and full size of each saved event's binary fields block.
    PeerFieldsBlock eventFields[16];
    std::atomic<bool> playbackSaved{false};
};
static_assert(std::atomic<bool>::is_always_lock_free && std::atomic<unsigned>::is_always_lock_free &&
              std::atomic<int>::is_always_lock_free);
inline bool until(std::function<bool()> condition)
{
    auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while(!condition())
    {
        if(std::chrono::steady_clock::now() >= end)
            return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}
// The peer owns its cold native runtime in a separate process. The parent
// shares only fixed-size controls; it never initializes ABT to host a fixture.
class NativePeer
{
public:
    explicit NativePeer(std::string const& protocol, bool clock = false)
    {
        char path[] = "/tmp/chronolog-native-peer-XXXXXX";
        int fd = mkstemp(path);
        if(fd < 0)
            throw std::runtime_error("peer shared file failed");
        unlink(path);
        fcntl(fd, F_SETFD, FD_CLOEXEC);
        if(ftruncate(fd, sizeof(PeerState)) != 0)
        {
            close(fd);
            throw std::runtime_error("peer shared file size failed");
        }
        state_ = static_cast<PeerState*>(mmap(nullptr, sizeof(PeerState), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
        if(state_ == MAP_FAILED)
        {
            state_ = nullptr;
            close(fd);
            throw std::runtime_error("peer shared mapping failed");
        }
        new(state_) PeerState;
        int ready[2];
        if(pipe2(ready, O_CLOEXEC) != 0)
        {
            close(fd);
            releaseMapping();
            throw std::runtime_error("peer ready pipe failed");
        }
        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_adddup2(&actions, fd, 198);
        posix_spawn_file_actions_adddup2(&actions, ready[1], 199);
        std::string mode = clock ? "clock" : "metadata";
        char* arguments[] = {const_cast<char*>(CHRONOLOG_NATIVE_PEER_PATH),
                             const_cast<char*>(protocol.c_str()),
                             mode.data(),
                             nullptr};
        int status = posix_spawn(&pid_, CHRONOLOG_NATIVE_PEER_PATH, &actions, nullptr, arguments, environ);
        posix_spawn_file_actions_destroy(&actions);
        close(fd);
        close(ready[1]);
        uint16_t port = 0;
        pollfd watched{ready[0], POLLIN, 0};
        bool announced = status == 0 && poll(&watched, 1, 5000) == 1 &&
                         read(ready[0], &port, sizeof(port)) == sizeof(port) && port != 0;
        close(ready[0]);
        if(!announced)
        {
            if(status == 0)
            {
                state_->stop = true;
                waitpid(pid_, nullptr, 0);
            }
            releaseMapping();
            throw std::runtime_error("peer did not announce address");
        }
        portal.PROTO_CONF = protocol;
        portal.PORT = port;
        portal.PROVIDER_ID = clock ? 51 : 73;
        if(!clock)
            portal.RPC_POLICY.control_ms = 40;
    }
    NativePeer(NativePeer const&) = delete;
    ~NativePeer()
    {
        if(!state_)
            return;
        state_->blockRecords = false;
        state_->blockAcquires = false;
        state_->blockSequences = false;
        state_->stop = true;
        // Test watchdog bounds a broken peer; normal retirement is a real wait,
        // not a signal or process-exit substitute for client cleanup proof.
        int status = 0;
        if(waitpid(pid_, &status, 0) != pid_ || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
        {
            std::fprintf(stderr, "native child peer failed to retire cleanly\n");
            std::abort();
        }
        releaseMapping();
    }
    PeerState& state() { return *state_; }
    bool until(std::function<bool()> condition) { return test::until(std::move(condition)); }
    ClientPortalServiceConf portal;

private:
    void releaseMapping()
    {
        if(state_)
        {
            state_->~PeerState();
            munmap(state_, sizeof(PeerState));
            state_ = nullptr;
        }
    }
    PeerState* state_ = nullptr;
    pid_t pid_ = -1;
};
} // namespace chronolog::test
#endif
