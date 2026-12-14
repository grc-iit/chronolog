// Client handling of keeper ingest-window refusals (CL_ERR_EVENT_TOO_LATE and
// CL_ERR_EVENT_TOO_EARLY) across append_event, log_event(record), and
// log_event(record, options, event_time) for both Accepted and Durable writes.
// Uses a fake keeper in the child native peer over loopback. For OFI TCP select
// its local interface explicitly: FI_TCP_IFACE=lo.
#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include <gtest/gtest.h>
#include <atomic>
#include <memory>
#include <string>

using namespace chronolog;

namespace
{

struct CountingClock
{
    std::atomic<uint64_t> next{1000};
    std::atomic<unsigned> calls{0};

    TimestampResult tick()
    {
        ++calls;
        return {CL_SUCCESS, next.fetch_add(100, std::memory_order_relaxed)};
    }
};

LogEventOptions acceptedOptions()
{
    LogEventOptions options;
    options.durability = Durability::Accepted;
    return options;
}

LogEventOptions durableOptions(uint32_t timeout_ms = 200, uint32_t attempts = 3)
{
    LogEventOptions options;
    options.durability = Durability::Durable;
    options.timeout_ms = timeout_ms;
    options.attempts = attempts;
    return options;
}

} // namespace

class IngestWindowClient: public ::testing::TestWithParam<char const*>
{
protected:
    void SetUp() override
    {
        peer = std::make_unique<test::NativePeer>(GetParam(), true);
        peer->state().keeperCount = 1;
        clock = std::make_shared<CountingClock>();
        owner = ChronologClientImpl::GetClientImplInstance(peer->portal,
                                                           WRITER_MODE,
                                                           ClientQueryServiceConf{},
                                                           [c = clock] { return c->tick(); });
        context = owner->context();
        ASSERT_EQ(CL_SUCCESS, owner->Connect());
        auto acquired = owner->AcquireStory("chron", "a");
        ASSERT_EQ(CL_SUCCESS, acquired.first);
        ASSERT_NE(nullptr, acquired.second);
        handle = acquired.second;
    }

    void TearDown() override
    {
        if(owner)
        {
            EXPECT_EQ(CL_SUCCESS, owner->Disconnect());
        }
        // Stop the peer before releasing the client context: dropped durable
        // handlers in client_native_peer call req.respond() on shutdown, which
        // finishes immediately while the client's ofi+tcp engine is still open
        // instead of stalling on a closed port.
        peer.reset();
        owner.reset();
        if(context)
        {
            EXPECT_TRUE(test::until([&] { return context->cleanupComplete.load(); }));
        }
    }

    test::PeerState& state() { return peer->state(); }

    // Connect and AcquireStory can briefly hold the client's RPC slots. Retry
    // only while the local runtime rejects for capacity without sending.
    AppendResult appendWhenAdmitted(std::string const& record,
                                    uint64_t& expected_timestamp,
                                    unsigned& clock_delta,
                                    unsigned& record_delta)
    {
        AppendResult result{};
        EXPECT_TRUE(test::until(
                [&]
                {
                    uint64_t next_ts = clock->next.load(std::memory_order_relaxed);
                    unsigned clock_before = clock->calls.load();
                    unsigned records_before = state().records.load();
                    result = handle->append_event(record);
                    if(result.status == CL_ERR_RPC_CAPACITY && result.outcome == AppendOutcome::NotSubmitted)
                    {
                        EXPECT_EQ(records_before, state().records.load());
                        return false;
                    }
                    expected_timestamp = next_ts;
                    clock_delta = clock->calls.load() - clock_before;
                    record_delta = state().records.load() - records_before;
                    return true;
                }));
        return result;
    }

    uint64_t logLegacyWhenAdmitted(std::string const& record, unsigned& clock_delta, unsigned& record_delta)
    {
        uint64_t returned = 0;
        EXPECT_TRUE(test::until(
                [&]
                {
                    unsigned clock_before = clock->calls.load();
                    unsigned records_before = state().records.load();
                    returned = handle->log_event(record);
                    unsigned sent = state().records.load() - records_before;
                    if(sent == 0)
                    {
                        EXPECT_EQ(0u, returned);
                        return false;
                    }
                    clock_delta = clock->calls.load() - clock_before;
                    record_delta = sent;
                    return true;
                }));
        return returned;
    }

    int logOptionsWhenAdmitted(std::string const& record,
                               LogEventOptions const& options,
                               uint64_t& event_time,
                               uint64_t& expected_timestamp,
                               unsigned& clock_delta,
                               unsigned& record_delta,
                               unsigned& durable_delta)
    {
        int status = CL_ERR_RPC_CAPACITY;
        EXPECT_TRUE(test::until(
                [&]
                {
                    uint64_t next_ts = clock->next.load(std::memory_order_relaxed);
                    unsigned clock_before = clock->calls.load();
                    unsigned records_before = state().records.load();
                    unsigned durable_before = state().durableCalls.load();
                    event_time = 999999u;
                    status = handle->log_event(record, options, event_time);
                    if(status == CL_ERR_RPC_CAPACITY)
                    {
                        EXPECT_EQ(records_before, state().records.load());
                        EXPECT_EQ(durable_before, state().durableCalls.load());
                        EXPECT_EQ(0u, event_time);
                        return false;
                    }
                    expected_timestamp = next_ts;
                    clock_delta = clock->calls.load() - clock_before;
                    record_delta = state().records.load() - records_before;
                    durable_delta = state().durableCalls.load() - durable_before;
                    return true;
                }));
        return status;
    }

    std::unique_ptr<test::NativePeer> peer;
    std::shared_ptr<CountingClock> clock;
    std::shared_ptr<ClientRpcContext> context;
    std::shared_ptr<ChronologClientImpl> owner;
    StoryHandle* handle = nullptr;
};

// append_event preserves the keeper's ingest-window code with
// AppendOutcome::Rejected and the stamped timestamp and index, without retrying
// or taking a new stamp.
TEST_P(IngestWindowClient, AppendEventPreservesWindowCodeAndIdentity)
{
    uint32_t previous_index = 0;
    for(int code: {int(CL_ERR_EVENT_TOO_LATE), int(CL_ERR_EVENT_TOO_EARLY)})
    {
        state().recordStatus = code;
        uint64_t expected_ts = 0;
        unsigned clock_delta = 0;
        unsigned record_delta = 0;
        AppendResult result = appendWhenAdmitted("window-append", expected_ts, clock_delta, record_delta);
        EXPECT_EQ(code, result.status);
        EXPECT_EQ(AppendOutcome::Rejected, result.outcome);
        EXPECT_EQ(expected_ts, result.timestamp);
        EXPECT_GT(result.event_index, previous_index);
        previous_index = result.event_index;
        EXPECT_EQ(1u, clock_delta);
        EXPECT_EQ(1u, record_delta);
        EXPECT_EQ(0u, state().durableCalls.load());
    }
}

// Legacy log_event(record) returns 0 on both ingest-window codes, with no retry
// and no new stamp.
TEST_P(IngestWindowClient, LegacyLogEventReturnsZeroOnWindowRefusal)
{
    for(int code: {int(CL_ERR_EVENT_TOO_LATE), int(CL_ERR_EVENT_TOO_EARLY)})
    {
        state().recordStatus = code;
        unsigned clock_delta = 0;
        unsigned record_delta = 0;
        uint64_t ts = logLegacyWhenAdmitted("window-legacy", clock_delta, record_delta);
        EXPECT_EQ(0u, ts);
        EXPECT_EQ(1u, clock_delta);
        EXPECT_EQ(1u, record_delta);
        EXPECT_EQ(0u, state().durableCalls.load());
    }
}

// Accepted log_event(record, options, event_time) returns the keeper's code
// with event_time set to 0, without retrying or taking a new stamp.
TEST_P(IngestWindowClient, AcceptedOptionsLogEventReturnsWindowCode)
{
    for(int code: {int(CL_ERR_EVENT_TOO_LATE), int(CL_ERR_EVENT_TOO_EARLY)})
    {
        state().recordStatus = code;
        uint64_t event_time = 0;
        uint64_t expected_ts = 0;
        unsigned clock_delta = 0;
        unsigned record_delta = 0;
        unsigned durable_delta = 0;
        int status = logOptionsWhenAdmitted("window-accepted",
                                            acceptedOptions(),
                                            event_time,
                                            expected_ts,
                                            clock_delta,
                                            record_delta,
                                            durable_delta);
        EXPECT_EQ(code, status);
        EXPECT_EQ(0u, event_time);
        EXPECT_EQ(1u, clock_delta);
        EXPECT_EQ(1u, record_delta);
        EXPECT_EQ(0u, durable_delta);
    }
}

// Durable log_event(record, options, event_time) stops retrying on either
// ingest-window code, returns the code with event_time 0, and stamps once.
TEST_P(IngestWindowClient, DurableLogEventStopsRetryingOnWindowRefusal)
{
    for(int code: {int(CL_ERR_EVENT_TOO_LATE), int(CL_ERR_EVENT_TOO_EARLY)})
    {
        state().durableStatus = code;
        unsigned events_before = state().eventCount.load();
        uint64_t event_time = 0;
        uint64_t expected_ts = 0;
        unsigned clock_delta = 0;
        unsigned record_delta = 0;
        unsigned durable_delta = 0;
        int status = logOptionsWhenAdmitted("window-durable",
                                            durableOptions(200, 3),
                                            event_time,
                                            expected_ts,
                                            clock_delta,
                                            record_delta,
                                            durable_delta);
        EXPECT_EQ(code, status);
        EXPECT_EQ(0u, event_time);
        EXPECT_EQ(1u, clock_delta);
        EXPECT_EQ(0u, record_delta);
        EXPECT_EQ(1u, durable_delta);
        ASSERT_EQ(events_before + 1u, state().eventCount.load());
        EXPECT_EQ(expected_ts, state().events[events_before].time);
        EXPECT_EQ(1, state().events[events_before].durable);
    }
}

// When attempt 1 gets no answer and attempt 2 is refused with an ingest-window
// code, the durable write stops retrying and returns that code rather than
// CL_ERR_DURABILITY_UNKNOWN, with event_time 0 and the same stamped identity.
TEST_P(IngestWindowClient, DurableAttemptTwoWindowRefusalIsNotUnknown)
{
    for(int code: {int(CL_ERR_EVENT_TOO_LATE), int(CL_ERR_EVENT_TOO_EARLY)})
    {
        state().durableDropReplies = 1;
        state().durableStatus = code;
        unsigned events_before = state().eventCount.load();
        uint64_t event_time = 0;
        uint64_t expected_ts = 0;
        unsigned clock_delta = 0;
        unsigned record_delta = 0;
        unsigned durable_delta = 0;
        int status = logOptionsWhenAdmitted("window-durable-retry",
                                            durableOptions(200, 3),
                                            event_time,
                                            expected_ts,
                                            clock_delta,
                                            record_delta,
                                            durable_delta);
        EXPECT_EQ(code, status);
        EXPECT_EQ(0u, event_time);
        EXPECT_EQ(1u, clock_delta);
        EXPECT_EQ(0u, record_delta);
        EXPECT_EQ(2u, durable_delta);
        ASSERT_EQ(events_before + 2u, state().eventCount.load());
        auto const& attempt1 = state().events[events_before];
        auto const& attempt2 = state().events[events_before + 1];
        EXPECT_EQ(expected_ts, attempt1.time);
        EXPECT_EQ(attempt1.time, attempt2.time);
        EXPECT_EQ(attempt1.clientId, attempt2.clientId);
        EXPECT_EQ(attempt1.eventIndex, attempt2.eventIndex);
    }
}

// A subsequent write after a window refusal gets a fresh stamp and succeeds.
TEST_P(IngestWindowClient, SubsequentWriteAfterRefusalGetsFreshStamp)
{
    state().recordStatus = CL_ERR_EVENT_TOO_LATE;
    uint64_t refused_ts = 0;
    unsigned clock_delta = 0;
    unsigned record_delta = 0;
    AppendResult refused = appendWhenAdmitted("refused", refused_ts, clock_delta, record_delta);
    EXPECT_EQ(CL_ERR_EVENT_TOO_LATE, refused.status);
    EXPECT_EQ(AppendOutcome::Rejected, refused.outcome);

    state().recordStatus = CL_SUCCESS;
    uint64_t accepted_ts = 0;
    AppendResult accepted = appendWhenAdmitted("accepted", accepted_ts, clock_delta, record_delta);
    EXPECT_EQ(CL_SUCCESS, accepted.status);
    EXPECT_EQ(AppendOutcome::Acknowledged, accepted.outcome);
    EXPECT_GT(accepted.timestamp, refused.timestamp);
    EXPECT_GT(accepted.event_index, refused.event_index);

    state().durableStatus = CL_ERR_EVENT_TOO_EARLY;
    uint64_t event_time = 0;
    uint64_t durable_refused_ts = 0;
    unsigned durable_delta = 0;
    EXPECT_EQ(CL_ERR_EVENT_TOO_EARLY,
              logOptionsWhenAdmitted("durable-refused",
                                     durableOptions(200, 3),
                                     event_time,
                                     durable_refused_ts,
                                     clock_delta,
                                     record_delta,
                                     durable_delta));
    EXPECT_EQ(0u, event_time);
    EXPECT_EQ(1u, durable_delta);

    state().durableStatus = CL_SUCCESS;
    uint64_t durable_ok_ts = 0;
    EXPECT_EQ(CL_SUCCESS,
              logOptionsWhenAdmitted("durable-ok",
                                     durableOptions(200, 3),
                                     event_time,
                                     durable_ok_ts,
                                     clock_delta,
                                     record_delta,
                                     durable_delta));
    EXPECT_EQ(durable_ok_ts, event_time);
    EXPECT_GT(event_time, durable_refused_ts);
    EXPECT_EQ(1u, durable_delta);
}

INSTANTIATE_TEST_SUITE_P(Transports, IngestWindowClient, ::testing::Values("ofi+sockets", "ofi+tcp"));
