#ifndef CHRONOLOG_CLIENT_H
#define CHRONOLOG_CLIENT_H

#include <cstddef>
#include <functional>
#include <string>
#include <tuple>
#include <vector>
#include <map>
#include <cstdint>
#include <fstream>
#include <memory>

#include "ChronologEvent.h"
#include "ClientConfiguration.h"
#include "EventPredicate.h"
#include "HoldingBack.h"
#include "TailPosition.h"
#include "TaskClaim.h"
#include "chronolog_types.h"
#include "client_errcode.h"

namespace chronolog
{

// Wire-protocol version exchanged on Connect. Bump this whenever the wire
// format between the client and any ChronoLog server component changes in
// an incompatible way; the Visor returns CL_ERR_PROTOCOL_VERSION_MISMATCH
// if a connecting client's version doesn't match the server's expectation.
// Version 4: acquisitions and client records have leases the client renews
// (RenewAcquisitions); a version 3 client never renews.
// Version 5: PlaybackQueryResponse serializes complete_through and
// holding_back after complete.
// Version 6: a tail reply also serializes TailPosition next, the story
// frontier and int32_t status after holding_back. Mixed client and server
// versions are unsupported.
// Version 7: replay and tail requests and responses carry a reader session
// identifier to distinguish query numbers reused after a reader restart.
// Version 8: LogEvent and Event carry the encoded fields block after the record.
// Version 9: replay and tail requests carry an EventPredicate.
// Version 10: the visor serves six task claim RPCs.
static constexpr uint32_t CLIENT_PROTOCOL_VERSION = 10;

// 64-bit ClientId layout. The high 48 bits are the client's network endpoint
// (IPv4 + port) so a downstream consumer reading back events can identify the
// producer. The low 16 bits disambiguate multiple writer-only processes
// running on the same host (where port is 0).
//   bits [63:32] : ipv4 address in host byte order (0 if undetermined)
//   bits [31:16] : tcp/udp port (query service port for reader-mode clients,
//                  0 for writer-only clients)
//   bits [15:0]  : instance discriminator (pid & 0xFFFF)
struct ClientIdentity
{
    uint32_t ip = 0;
    uint16_t port = 0;
    uint16_t instance = 0;

    ClientId pack() const
    {
        return (static_cast<ClientId>(ip) << 32) | (static_cast<ClientId>(port) << 16) |
               static_cast<ClientId>(instance);
    }

    static ClientIdentity unpack(ClientId id)
    {
        return ClientIdentity{static_cast<uint32_t>(id >> 32),
                              static_cast<uint16_t>((id >> 16) & 0xFFFFu),
                              static_cast<uint16_t>(id & 0xFFFFu)};
    }
};

// AcquireStory returns a borrowed, library-owned pointer. Keep a Client for
// its context alive until all raw-handle calls return. Calls on a live handle
// may run concurrently. Callers must synchronize those calls against
// ReleaseStory, Disconnect (which auto-releases), and destruction of the last
// Client owner. The raw pointer is invalid after release; do not delete it.
// A pointer stays valid until a ReleaseStory of its story returns CL_SUCCESS,
// a Disconnect returns CL_SUCCESS, or the last Client owner is destroyed.
// When a lease renewal finds that the Visor no longer holds the story for
// this client, writes on the handle return CL_ERR_NOT_ACQUIRED. Acquiring the
// story again returns a new handle; the old pointer stays valid, with its
// writes still refused, until that same release, Disconnect or destruction.
// Work retained internally after a public call returns owns its own leases.
// Those leases do not extend the lifetime of the caller's borrowed raw pointer.
enum class AppendOutcome
{
    Acknowledged,
    NotSubmitted,
    Rejected,
    Unconfirmed
};
struct AppendResult
{
    int status;
    AppendOutcome outcome;
    uint64_t timestamp;
    uint32_t event_index;
};

// How far an event must get before log_event(record, options, event_time)
// returns CL_SUCCESS.
enum class Durability : uint8_t
{
    Accepted = 1, // in keeper memory; what log_event(record) gives today
    Durable = 2   // fsync'd in the keeper's WAL
};

struct LogEventOptions
{
    Durability durability = Durability::Accepted;
    // durable writes only: deadline per RPC attempt, and how many attempts
    // to send before giving up; an attempt that gets no answer is retried
    uint32_t timeout_ms = 10000;
    uint32_t attempts = 3;
};

class StoryHandle
{
public:
    virtual ~StoryHandle();

    virtual uint64_t log_event(std::string const&) = 0;

    // Acknowledged means Keeper acceptance, not archive or disk durability.
    // A stamped identity is retained even when the outcome is uncertain. Never
    // retry an Unconfirmed result as though the Keeper rejected the event.
    // When the Keeper refuses an event (including CL_ERR_EVENT_TOO_LATE and
    // CL_ERR_EVENT_TOO_EARLY), returns {code, AppendOutcome::Rejected,
    // timestamp, event_index} without retrying or taking a new stamp.
    // Legacy subclasses cannot supply an index or distinguish a zero result.
    // Their overridden code must cooperate with the caller's deadline.
    virtual AppendResult append_event(std::string const& payload)
    {
        auto timestamp = log_event(payload);
        return {timestamp ? CL_SUCCESS : CL_ERR_OUTCOME_UNCONFIRMED,
                timestamp ? AppendOutcome::Acknowledged : AppendOutcome::Unconfirmed,
                timestamp,
                0};
    }

    // The most recent `n` events of this story from the assigned keepers'
    // memory (sealed-but-not-yet-extracted events), bypassing the player and
    // the archive. There is no resume position and no completeness claim. A
    // resumable read is Client::TailStory and StoryTail. The client gathers
    // each keeper's last-N event sequences, selects the global last-N, then
    // fetches just those payloads. On success returns CL_SUCCESS and fills
    // `events` in ascending event order. Default implementation is a no-op.
    virtual int playback(size_t n, std::vector<Event>& events)
    {
        (void)n;
        (void)events;
        return CL_ERR_UNKNOWN;
    }

    // Write `record` and return CL_SUCCESS once the event reached
    // options.durability; event_time receives the event's timestamp.
    //
    // Accepted is the append_event path under the same append_ms budget, and
    // returns its status: the keeper's status when it answered, otherwise
    // CL_ERR_DEADLINE_EXCEEDED, CL_ERR_RPC_CAPACITY or, for an append sent but
    // not answered, CL_ERR_OUTCOME_UNCONFIRMED.
    //
    // Durable sends record_event_durable. One budget of attempts * timeout_ms
    // starts at the call and covers admission, lookup, every attempt and the
    // pause after an attempt that failed at once. An attempt that gets no
    // answer is sent again with the identical event to the same keeper, so
    // the keeper stores it at most once while it tracks the identity (see
    // below). The whole write holds one RPC slot of
    // the Client; with no slot free it returns CL_ERR_RPC_CAPACITY and sends
    // nothing. CL_ERR_DURABILITY_UNKNOWN means the event may be stored: no
    // attempt was answered, an attempt went unanswered and a later answer
    // could not rule out that it stored the event, or the keeper's WAL failed
    // while writing it and could not erase it. A new log_event call creates a
    // second event with a new identity. With that code event_time is still the
    // event's timestamp, so the caller can check later whether it was stored;
    // every other failure leaves event_time 0.
    //
    // A keeper ingest-window refusal (CL_ERR_EVENT_TOO_LATE or
    // CL_ERR_EVENT_TOO_EARLY) is returned as-is with event_time 0 for both
    // Accepted and Durable writes, without retrying or taking a new stamp. For
    // Durable writes, the keeper answers a retry from its WAL, or joins it to
    // the in-flight attempt with the same identity, before it applies the
    // ingest window, and either refusal is never rewritten to
    // CL_ERR_DURABILITY_UNKNOWN even after an unanswered attempt. The keeper
    // deduplicates only while it tracks the identity: it forgets it once the
    // event's chunk is confirmed (archived by the grapher or extracted) and
    // then checks a retry as a new write. Such a retry can get
    // CL_ERR_EVENT_TOO_LATE although an earlier unanswered attempt stored the
    // event, or, if still inside the window, be stored again as a second
    // copy. A short budget of attempts * timeout_ms makes that unlikely.
    // Likewise, a retry answered CL_ERR_EVENT_TOO_EARLY stored nothing
    // itself, but an earlier attempt that reaches the keeper later can still
    // be admitted and stored.
    //
    // The default implementation sends Accepted through log_event(record) and
    // answers CL_ERR_DURABILITY_UNAVAILABLE to Durable, sending nothing.
    // A subclass that overrides only one log_event overload adds
    // `using StoryHandle::log_event;` so it does not hide the other.
    virtual int log_event(std::string const& record, LogEventOptions const& options, uint64_t& event_time)
    {
        if(options.durability != Durability::Accepted)
        {
            return CL_ERR_DURABILITY_UNAVAILABLE;
        }
        event_time = log_event(record);
        return (event_time != 0) ? CL_SUCCESS : CL_ERR_UNKNOWN;
    }

    // Uses the write deadlines and retry rules of log_event. The timestamp
    // and index identify a stamped event even if the outcome is Unconfirmed.
    // If a durable attempt goes unanswered and a later reply is not CL_SUCCESS,
    // the result has CL_ERR_DURABILITY_UNKNOWN and outcome Unconfirmed.
    // Subclasses that cannot send fields can still write plain Accepted events.
    virtual AppendResult
    append_event(std::string const& record, EventFields const& fields, LogEventOptions const& options = {})
    {
        if(record.empty() || !fields.empty() || options.durability != Durability::Accepted)
            return {CL_ERR_INVALID_ARG, AppendOutcome::NotSubmitted, 0, 0};
        return append_event(record);
    }
};

// Outcome and coverage metadata of ReplayStory(..., event_series, info).
struct ReplayInfo
{
    int status = CL_ERR_UNKNOWN;
    uint64_t complete_through = 0;
    std::vector<HoldingBack> holding_back;
};

struct FoundLink
{
    EventId source; // The event carrying the link.
    std::string type;
    EventId target;
};

// Outcome of TailStory. status is the call's return value. next is where the
// next call resumes. frontier is the story bound's time. holding_back names
// who holds that bound where it is. A reply's complete and complete_through
// are not part of a tail and are ignored.
struct TailInfo
{
    int status = CL_ERR_UNKNOWN;
    TailPosition next{};
    uint64_t frontier = 0;
    std::vector<HoldingBack> holding_back;
};

class ChronologClientImpl;

// Top-level Chronolog Client. Implementation details in ChronologClientImpl.
//
// ChronoLog must establish the process Argobots/Margo runtime first. Connect
// returns CL_ERR_NATIVE_RUNTIME_UNSUPPORTED if a native runtime already exists;
// that local rejection is permanent for the process and sends no Connect RPC.
// Applications must not independently initialize/finalize Argobots or Margo,
// or retain native work beyond ChronoLog's owned lifetime. A fixed lifecycle
// thread owns cold startup/finalization; main is not an Argobots execution stream.
// Before cold ABT startup, Margo's public environment setup restores its shipped
// 2MiB ULT stacks and eight-stack cache, overwriting those ABT environment values.
// A failed or incomplete native lifecycle remains owned and prevents replacement.
// The client library must remain loaded until process exit because its fixed
// lifecycle infrastructure thread has process lifetime.
// The old MultiArgobots/HybridArgobots test pattern (Connect, then main calls
// ABT_init/ABT_xstream_self) is unsupported. Ordinary C++ and MPI callers are
// supported when MPI does not own Argobots (the shipped MPICH uses POSIX threads).
// MPICH +argobots is unsupported in either startup order. Rebuild dependencies
// and MPI applications when changing that backend; no MPI binary ABI is promised.
// Rebuild applications after this private ownership-layout change.
// Startup, native lookup and metadata RPCs consume the original entry budget.
// Expiry before dispatch returns CL_ERR_DEADLINE_EXCEEDED; a dispatched mutation
// without a confirmed result returns CL_ERR_OUTCOME_UNCONFIRMED. Later changes
// naming that story or chronicle are then refused locally with the same code,
// except that an AcquireStory or ReleaseStory with that outcome may be called
// again: ChronoVisor's answer settles it (after a release, only a release).
// Disconnect settles unknown acquires and releases. A closing/incomplete
// context cannot be replaced.
//
// Disconnect() auto-releases any stories still acquired by the client so the
// caller never has to walk its own acquisitions to clean up. The destructor
// drops this wrapper's shared context lease without waiting for remote work.
// When the last Client of a connected context is destroyed, the context's own
// cleanup worker sends one Disconnect after its admitted work settles, with a
// fresh control budget. If that Disconnect is not confirmed, including a
// definite rejection, the context stays retained and this process cannot
// create a replacement Client context. A Client constructed after the last
// one is destroyed but before that cleanup finishes (up to one control
// budget) also gets the closing context; its calls return
// CL_ERR_RPC_CAPACITY for its whole life.
class Client
{
public:
    // client is instantiated in writer only mode, capable of only producing events
    Client(ClientPortalServiceConf const&);

    //client is intantiated in writer/reader mode, capable of both producing and consuming events
    Client(ClientPortalServiceConf const&, ClientQueryServiceConf const&);

    ~Client();

    // Shared by Client wrappers using the existing process singleton and its
    // cached StoryHandles. Invalid values return CL_ERR_INVALID_ARG; admitted
    // work or policy-lock contention returns CL_ERR_RPC_CAPACITY. Configure
    // before the first Connect: entering Connect permanently freezes this
    // context's policy, even if Connect fails or Disconnect later succeeds.
    // Metadata operations consume one total control budget.
    int SetRpcTimeoutPolicy(RpcTimeoutPolicy const&);

    int Connect();

    int Disconnect();

    // Returns this client's packed ClientId — the same value that appears in
    // Event::client_id() / EventSequence::clientId for every event produced
    // by this client and surfaced at retrieval. Valid only after a successful
    // Connect(); returns 0 before that.
    ClientId client_id() const;

    int CreateChronicle(std::string const& chronicle_name);

    int DestroyChronicle(std::string const& chronicle_name);

    // The returned raw handle follows the lifetime/synchronization rules on StoryHandle.
    std::pair<int, StoryHandle*> AcquireStory(std::string const& chronicle_name, std::string const& story_name);

    // AcquireStory for a story that must exist: CL_ERR_NOT_EXIST, a null
    // handle and nothing created when the chronicle or the story does not.
    // Otherwise it is AcquireStory, and each settles an unconfirmed call of
    // the other.
    std::pair<int, StoryHandle*> AcquireExistingStory(std::string const& chronicle_name, std::string const& story_name);

    int ReleaseStory(std::string const& chronicle_name, std::string const& story_name);

    int DestroyStory(std::string const& chronicle_name, std::string const& story_name);

    std::pair<int, std::vector<std::string>> ShowChronicles();

    std::pair<int, std::vector<std::string>> ShowStories(std::string const& chronicle_name);

    // Task claim calls require a connected visor. They work without an open
    // story or a keeper. Each uses one control_ms budget.
    //
    // CL_SUCCESS means you hold the task claim and may start work. An empty
    // request ID is generated and returned even on failure. If the outcome
    // is unconfirmed, repeat the same request with the returned request ID.
    // Every new task claim needs a new request ID. An answer that arrives when
    // the time of the claim is already over is unconfirmed as well, also for
    // an extension and a takeover.
    TaskClaimReply ClaimTask(TaskClaimRequest const&);

    // CL_SUCCESS confirms the extension. An absent note keeps the old note.
    // An empty note clears it.
    TaskClaimReply ExtendTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   uint64_t seconds,
                                   std::optional<std::string> const& note = std::nullopt);

    // CL_SUCCESS confirms the saved outcome (Done or Failed).
    TaskClaimReply FinishTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   TaskClaimState outcome,
                                   std::optional<EventId> const& result = std::nullopt,
                                   std::optional<std::string> const& note = std::nullopt);

    // CL_SUCCESS confirms that this task claim was released.
    TaskClaimReply ReleaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number);

    // CL_SUCCESS means you hold the task claim and may start work. For an
    // unconfirmed outcome, repeat the request with the returned request ID.
    // Every takeover that creates a new task claim needs a new request ID.
    TaskClaimReply TakeOverTaskClaim(TaskClaimRequest const&);

    // CL_SUCCESS returns one page of matching task claims.
    TaskClaimList ListTaskClaims(TaskClaimQuery const&);

    // One replay_ms budget (180000 ms by default) covers query admission,
    // map/queue waits, lookup, submission and response completion. Each native
    // submission has at most attempt_ms (5000 ms by default) and the remaining
    // replay budget. Query expiry returns CL_ERR_QUERY_TIMED_OUT without later
    // writes to event_series. Reader admission expiry can return CL_ERR_DEADLINE_EXCEEDED. At most two logical replay queries share this context;
    // full admission or exhausted query identifiers returns CL_ERR_RPC_CAPACITY.
    // Unknown native work keeps its capacity; a timeout does not cancel it.
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    std::vector<Event>& event_series);

    // The player returns only events matching the predicate. An empty
    // predicate matches all events. A filtered replay of a long history can
    // run out of its budget. Split the range or use a tail.
    // An invalid predicate returns CL_ERR_INVALID_ARG without sending a
    // request and leaves event_series unchanged.
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    EventPredicate const& predicate,
                    std::vector<Event>& event_series);

    // Like the vector overload above, and fills `info` with the reply's
    // completeness metadata. Returns the same status as the vector overload
    // for the same reply, with `info.status` equal to it.
    //
    // `info.complete_through` is the time below which every event of
    // [start, complete_through) that will ever be readable is in
    // `event_series` (every event admitted and still held by a keeper, or in
    // the archive, and no keeper will admit another below it). After a joint
    // keeper and grapher restart, a regressed watermark can leave archived
    // events below this bound out of the reply. See "Limits of a range read"
    // in the ChronoPlayer guide for the deployment assumptions. It is clamped
    // to `end`, and is 0 when no bound can be claimed or for any status that
    // comes without a reply (not reader mode, not connected, reader admission,
    // not acquired, capacity, submission error, or timeout).
    //
    // `info.holding_back` lists each keeper whose bound holds
    // `complete_through` where it is (with its reason), an empty-keeper entry
    // with HoldingBackReason::NO_ROSTER when the player knows no roster for
    // the story, and an empty-keeper entry with
    // HoldingBackReason::ARCHIVE_UNREADABLE when the replay's archive read
    // failed, capping `complete_through` at `start` (1 when `start` is 0).
    // When no reply arrived, `info.holding_back` is empty and `info.status`
    // says why.
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    std::vector<Event>& event_series,
                    ReplayInfo& info);

    // complete_through still marks the time below which the reply covers
    // every readable event that matches the predicate. Invalid predicates
    // are refused as in the filtered vector overload above.
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    EventPredicate const& predicate,
                    std::vector<Event>& event_series,
                    ReplayInfo& info);

    // Streaming overload: invoke `callback` once per event in the requested
    // [start, end) range, with no client-side std::vector<Event> materialization.
    //
    // The callback runs on the query service receive thread; the caller is
    // responsible for any locking it needs. New callbacks stop at expiry; an
    // already running callback must cooperate and finish before this call returns.
    //
    // The callback must not throw. If it does, the exception is caught and
    // logged, that event is skipped, and the remaining events in the response
    // are still delivered. Letting an exception escape into the Thallium ULT
    // would skip the RPC response and hang the polling thread until
    // CL_ERR_QUERY_TIMED_OUT.
    //
    // Scope note: this overload removes the client-side vector materialization,
    // but the wire-level response is unchanged — the Player still ships one
    // PlaybackQueryResponse per query and the events are fully deserialized
    // into a server-supplied buffer before the callback loop runs. Player-side
    // chunked delivery is tracked as a follow-up.
    using EventCallback = std::function<void(Event const&)>;
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    EventCallback callback);

    // Calls back once for each matching event returned by the player.
    // An invalid predicate returns CL_ERR_INVALID_ARG without sending a
    // request or invoking the callback.
    int ReplayStory(std::string const& chronicle,
                    std::string const& story,
                    uint64_t start,
                    uint64_t end,
                    EventPredicate const& predicate,
                    EventCallback callback);

    // Events of one story after `after` and below the story frontier, in event
    // order, and where the next call resumes. Reader mode, with the same
    // admission, acquire and release path as ReplayStory.
    //
    // max_events 0 is refused with CL_ERR_INVALID_ARG and sends no request.
    // Any other value is sent as a uint32_t (values above 2^32-1 as that
    // maximum). The player serves at most 262144 events and at least 1, and
    // clamps the value.
    //
    // On a reply, returns the reply's status (CL_SUCCESS, or
    // CL_ERR_FRONTIER_UNAVAILABLE when a keeper of the story runs
    // ingest_window_mode off) and fills `info` from that status, next,
    // frontier and holding_back. complete and complete_through on the reply
    // are ignored, so a reply the player marks incomplete is still
    // CL_SUCCESS when its status is. A status other than CL_SUCCESS returns
    // no events. A stall is CL_SUCCESS, no events, next equal to `after`,
    // and a non-empty holding_back. A successful empty reply with next past
    // after means there are no events to return from the part just read.
    // Resume at next.
    //
    // When no reply arrives (not reader mode, not connected, not acquired,
    // capacity, a bad acknowledgement, timeout, and the other client-side
    // statuses), `info.status` is that status, `info.next` stays `after`,
    // `info.frontier` is 0 and `info.holding_back` is empty.
    int TailStory(std::string const& chronicle,
                  std::string const& story,
                  TailPosition const& after,
                  std::size_t max_events,
                  std::vector<Event>& event_series,
                  TailInfo& info);

    // max_events counts matching events. The predicate leaves the story
    // frontier unchanged. An invalid predicate returns CL_ERR_INVALID_ARG
    // without sending a request and leaves event_series unchanged.
    int TailStory(std::string const& chronicle,
                  std::string const& story,
                  TailPosition const& after,
                  std::size_t max_events,
                  EventPredicate const& predicate,
                  std::vector<Event>& event_series,
                  TailInfo& info);

    // Replays this acquired story once and returns links of type to the
    // requested targets in event and link order. start and end bound the time
    // of the events carrying the links.
    // Always replaces found, including with links from a CL_ERR_PARTIAL_RESULT
    // reply, and reports status and coverage in info.
    // An empty or invalid type or an invalid target returns CL_ERR_INVALID_ARG
    // without sending a request. With a valid type and no targets, returns
    // CL_SUCCESS with complete_through 0 and sends no request.
    int FindLinksTo(std::string const& chronicle,
                    std::string const& story,
                    std::vector<EventId> const& targets,
                    std::string const& type,
                    uint64_t start,
                    uint64_t end,
                    std::vector<FoundLink>& found,
                    ReplayInfo& info);

private:
    friend class TaskClaims;
    std::shared_ptr<ChronologClientImpl> chronologClientImpl;
};

} //namespace chronolog

#endif
