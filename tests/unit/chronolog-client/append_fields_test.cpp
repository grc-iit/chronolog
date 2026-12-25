#include "ClientNativePeer.h"
#include "ChronologClientImpl.h"
#include "StorytellerClient.h"

#include <gtest/gtest.h>

#include <memory>
#include <string_view>

using namespace chronolog;

namespace
{
LogEventOptions durable() { return {Durability::Durable, 200, 3}; }

EventFields fields() { return {"failure", "agent", {{"app", "compiler"}}, {{"replaces", {"chron", "a", 1024, 7, 5}}}}; }

void expectInvalid(AppendResult const& result)
{
    EXPECT_EQ(result.status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(result.outcome, AppendOutcome::NotSubmitted);
    EXPECT_EQ(result.timestamp, 0u);
    EXPECT_EQ(result.event_index, 0u);
}

class LegacyHandle: public StoryHandle
{
public:
    uint64_t log_event(std::string const& record) override
    {
        ++calls;
        return record == "ack" ? 100 : 0;
    }

    unsigned calls = 0;
};

TEST(AppendFieldsCompatibility, LegacySubclassWritesOnlyPlainAcceptedEvents)
{
    LegacyHandle legacy;
    StoryHandle& handle = legacy;
    auto ack = handle.append_event("ack", {});
    EXPECT_EQ(ack.status, CL_SUCCESS);
    EXPECT_EQ(ack.outcome, AppendOutcome::Acknowledged);
    EXPECT_EQ(ack.timestamp, 100u);
    EXPECT_EQ(ack.event_index, 0u);

    auto unknown = handle.append_event("unanswered", {});
    EXPECT_EQ(unknown.status, CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(unknown.outcome, AppendOutcome::Unconfirmed);
    EXPECT_EQ(unknown.timestamp, 0u);
    EXPECT_EQ(unknown.event_index, 0u);

    expectInvalid(handle.append_event("ack", fields()));
    expectInvalid(handle.append_event("ack", {}, durable()));
    expectInvalid(handle.append_event("ack", {}, {static_cast<Durability>(0)}));
    expectInvalid(handle.append_event("", {}));
    EXPECT_EQ(legacy.calls, 2u);
}

class AppendFields: public ::testing::TestWithParam<char const*>
{
protected:
    void SetUp() override
    {
        peer = std::make_unique<test::NativePeer>(GetParam(), true);
        peer->state().keeperCount = 1;
        peer->portal.RPC_POLICY.append_ms = 500;
        owner = ChronologClientImpl::GetClientImplInstance(peer->portal, WRITER_MODE, ClientQueryServiceConf{});
        ASSERT_EQ(owner->Connect(), CL_SUCCESS);
        auto acquired = owner->AcquireStory("chron", "a");
        ASSERT_EQ(acquired.first, CL_SUCCESS);
        ASSERT_NE(acquired.second, nullptr);
        handle = acquired.second;
    }

    void TearDown() override
    {
        if(owner)
        {
            int status = CL_ERR_RPC_CAPACITY;
            test::until(
                    [&]
                    {
                        status = owner->Disconnect();
                        return status != CL_ERR_RPC_CAPACITY;
                    });
            EXPECT_EQ(status, CL_SUCCESS);
        }
        // The peer releases held replies while the client engine is still open.
        peer.reset();
        if(owner)
        {
            auto context = owner->context();
            owner.reset();
            EXPECT_TRUE(test::until([&] { return context->cleanupComplete.load(); }));
        }
    }

    test::PeerState& state() { return peer->state(); }

    AppendResult append(LogEventOptions const& options = {})
    {
        AppendResult result{};
        EXPECT_TRUE(test::until(
                [&]
                {
                    result = handle->append_event("record", fields(), options);
                    return result.status != CL_ERR_RPC_CAPACITY || result.outcome != AppendOutcome::NotSubmitted;
                }));
        return result;
    }

    void expectEvent(unsigned attempt, AppendResult const& result, bool isDurable)
    {
        ASSERT_GT(state().eventCount.load(), attempt);
        auto const& event = state().events[attempt];
        EXPECT_NE(result.timestamp, 0u);
        EXPECT_EQ(event.time, result.timestamp);
        EXPECT_EQ(event.eventIndex, result.event_index);
        EXPECT_EQ(event.clientId, owner->client_id());
        EXPECT_EQ(event.durable != 0, isDurable);
        EXPECT_STREQ(event.record, "record");
        auto const& block = state().eventFields[attempt];
        ASSERT_LE(block.size, sizeof(block.bytes));
        EXPECT_EQ(std::string_view(block.bytes, block.size), encodeEventFields(fields()));
    }

    std::unique_ptr<test::NativePeer> peer;
    std::shared_ptr<ChronologClientImpl> owner;
    StoryHandle* handle = nullptr;
};

TEST_P(AppendFields, AcceptedWriteReturnsTheIdentityAndSendsFields)
{
    auto result = append();
    EXPECT_EQ(result.status, CL_SUCCESS);
    EXPECT_EQ(result.outcome, AppendOutcome::Acknowledged);
    EXPECT_EQ(state().records.load(), 1u);
    expectEvent(0, result, false);
}

TEST_P(AppendFields, DurableRetrySendsTheSameIdentityAndBlock)
{
    state().durableDropReplies = 1;
    auto result = append(durable());
    EXPECT_EQ(result.status, CL_SUCCESS);
    EXPECT_EQ(result.outcome, AppendOutcome::Acknowledged);
    EXPECT_EQ(state().durableCalls.load(), 2u);
    expectEvent(0, result, true);
    expectEvent(1, result, true);
}

TEST_P(AppendFields, InvalidFieldsAreRefusedBeforeSending)
{
    auto invalid = fields();
    invalid.kind = "chronolog.reserved";
    expectInvalid(handle->append_event("record", invalid));
    expectInvalid(handle->append_event("record", invalid, durable()));
    EXPECT_EQ(state().records.load(), 0u);
    EXPECT_EQ(state().durableCalls.load(), 0u);
}

TEST_P(AppendFields, EmptyRecordsAreRefusedBeforeSending)
{
    expectInvalid(handle->append_event("", {}));
    expectInvalid(handle->append_event("", fields()));
    expectInvalid(handle->append_event("", fields(), durable()));
    EXPECT_EQ(state().records.load(), 0u);
    EXPECT_EQ(state().durableCalls.load(), 0u);
}

TEST_P(AppendFields, BadOptionsAreRefusedBeforeSending)
{
    expectInvalid(handle->append_event("record", fields(), {static_cast<Durability>(0)}));
    expectInvalid(handle->append_event("record", fields(), {Durability::Durable, 0, 3}));
    expectInvalid(handle->append_event("record", fields(), {Durability::Durable, 200, 0}));
    EXPECT_EQ(state().records.load(), 0u);
    EXPECT_EQ(state().durableCalls.load(), 0u);
}

TEST_P(AppendFields, KeeperRefusalsKeepTheirStatusAndStamp)
{
    state().recordStatus = CL_ERR_EVENT_TOO_LATE;
    auto accepted = append();
    EXPECT_EQ(accepted.status, CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(accepted.outcome, AppendOutcome::Rejected);
    EXPECT_NE(accepted.timestamp, 0u);
    EXPECT_EQ(state().records.load(), 1u);

    unsigned attempt = 0;
    for(int status: {CL_ERR_EVENT_TOO_EARLY, CL_ERR_DURABILITY_UNAVAILABLE, CL_ERR_DURABILITY_FULL})
    {
        state().durableStatus = status;
        auto result = append(durable());
        EXPECT_EQ(result.status, status);
        EXPECT_EQ(result.outcome, AppendOutcome::Rejected);
        expectEvent(attempt++, result, true);
    }
    EXPECT_EQ(state().durableCalls.load(), 3u);
}

TEST_P(AppendFields, DurableRefusalAfterAnUnansweredAttemptKeepsTheIdentity)
{
    for(int status: {CL_ERR_EVENT_TOO_LATE, CL_ERR_EVENT_TOO_EARLY, CL_ERR_DURABILITY_FULL})
    {
        SCOPED_TRACE(status);
        unsigned first = state().eventCount.load();
        state().durableDropReplies = 1;
        state().durableStatus = status;
        auto result = append(durable());
        EXPECT_EQ(result.status, CL_ERR_DURABILITY_UNKNOWN);
        EXPECT_EQ(result.outcome, AppendOutcome::Unconfirmed);
        ASSERT_EQ(state().eventCount.load(), first + 2);
        expectEvent(first, result, true);
        expectEvent(first + 1, result, true);
    }
    EXPECT_EQ(state().durableCalls.load(), 6u);
}

TEST_P(AppendFields, DurableWindowRefusalOnTheFirstAttemptIsRejected)
{
    state().durableStatus = CL_ERR_EVENT_TOO_LATE;
    auto result = append(durable());
    EXPECT_EQ(result.status, CL_ERR_EVENT_TOO_LATE);
    EXPECT_EQ(result.outcome, AppendOutcome::Rejected);
    EXPECT_EQ(state().durableCalls.load(), 1u);
    expectEvent(0, result, true);
}

TEST_P(AppendFields, DurableWriteWithNoKeepersKeepsTheStamp)
{
    // The public acquire path refuses empty keeper lists.
    StoryHandleImpl<RoundRobinKeeperChoice> withoutKeepers(*owner->context()->storyteller, "chron", "a", 1);
    auto result = withoutKeepers.append_event("record", fields(), durable());
    EXPECT_EQ(result.status, CL_ERR_NO_KEEPERS);
    EXPECT_EQ(result.outcome, AppendOutcome::NotSubmitted);
    EXPECT_NE(result.timestamp, 0u);
    EXPECT_EQ(result.event_index, 1u);
    EXPECT_EQ(state().eventCount.load(), 0u);
    EXPECT_EQ(state().durableCalls.load(), 0u);
}

TEST_P(AppendFields, DurableWriteWithNoRepliesKeepsTheIdentity)
{
    auto options = durable();
    state().durableDropReplies = options.attempts;
    auto result = append(options);
    EXPECT_EQ(result.status, CL_ERR_DURABILITY_UNKNOWN);
    EXPECT_EQ(result.outcome, AppendOutcome::Unconfirmed);
    EXPECT_EQ(state().durableCalls.load(), options.attempts);
    for(unsigned i = 0; i < options.attempts; ++i) { expectEvent(i, result, true); }
}

TEST_P(AppendFields, KeeperWALFailureWithUnknownOutcomeKeepsTheIdentity)
{
    state().durableStatus = CL_ERR_DURABILITY_UNKNOWN;
    auto result = append(durable());
    EXPECT_EQ(result.status, CL_ERR_DURABILITY_UNKNOWN);
    EXPECT_EQ(result.outcome, AppendOutcome::Unconfirmed);
    EXPECT_EQ(state().durableCalls.load(), 1u);
    expectEvent(0, result, true);
}

TEST_P(AppendFields, UnansweredAcceptedWriteKeepsTheIdentity)
{
    state().recordDelayMs = 1200;

    auto result = append();
    EXPECT_EQ(result.status, CL_ERR_OUTCOME_UNCONFIRMED);
    EXPECT_EQ(result.outcome, AppendOutcome::Unconfirmed);
    ASSERT_TRUE(test::until([&] { return state().eventCount.load() == 1; }));
    EXPECT_EQ(state().records.load(), 1u);
    expectEvent(0, result, false);
}

INSTANTIATE_TEST_SUITE_P(Transports, AppendFields, ::testing::Values("ofi+sockets", "ofi+tcp"));
} // namespace
