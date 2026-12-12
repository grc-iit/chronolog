// Unit tests for EventOrderPoint, a point in the (time, client id, index)
// order replays sort events by, and for HoldingBack, the entry a range read
// gives for a keeper or the archive holding its complete_through back.
//
// A point is a time with no identity or an event's identity. A time orders
// before every event at that time, so as an upper bound it includes nothing
// at its time; an identity includes its own event.

#include <gtest/gtest.h>

#include <cstdint>
#include <sstream>
#include <string>
#include <vector>

#include <EventOrder.h>
#include <HoldingBack.h>
#include <ServiceId.h>

namespace chl = chronolog;

// Code inside the namespace that compares or prints types whose operators are
// declared outside it, as ServiceId's are. Operators of EventOrderPoint
// declared at namespace scope would hide those from ordinary lookup here.
namespace chronolog
{
namespace
{
bool sameService(ServiceId const& a, ServiceId const& b) { return a == b; }

std::string printed(ServiceId const& service)
{
    std::ostringstream out;
    out << service;
    return out.str();
}
} // namespace
} // namespace chronolog
using chl::EventOrderPoint;
using chl::EventSequence;

TEST(EventOrderPoint, DefaultIsTimeZeroWithNoIdentity)
{
    EventOrderPoint const point;
    EXPECT_EQ(point.time, 0u);
    EXPECT_FALSE(point.has_id);
    EXPECT_EQ(point, EventOrderPoint::atTime(0));
    // nothing orders before it
    EXPECT_LE(point, EventOrderPoint::atEvent(0, 0, 0));
    EXPECT_LT(point, EventOrderPoint::atEvent(0, 0, 0));
}

TEST(EventOrderPoint, EqualTimesWithNoIdentityAreEqual)
{
    EXPECT_EQ(EventOrderPoint::atTime(100), EventOrderPoint::atTime(100));
    EXPECT_FALSE(EventOrderPoint::atTime(100) < EventOrderPoint::atTime(100));
    EXPECT_LE(EventOrderPoint::atTime(100), EventOrderPoint::atTime(100));
    EXPECT_GE(EventOrderPoint::atTime(100), EventOrderPoint::atTime(100));
    // the identity fields of a point with no identity do not count
    EventOrderPoint const stray{100, false, 5, 6};
    EXPECT_EQ(stray, EventOrderPoint::atTime(100));
    EXPECT_FALSE(stray < EventOrderPoint::atTime(100));
    EXPECT_FALSE(EventOrderPoint::atTime(100) < stray);
    EXPECT_LT(EventOrderPoint::atTime(100), EventOrderPoint::atTime(101));
    EXPECT_GT(EventOrderPoint::atTime(101), EventOrderPoint::atTime(100));
}

TEST(EventOrderPoint, TimeWithNoIdentityOrdersBeforeEveryEventAtThatTime)
{
    EventOrderPoint const at_time = EventOrderPoint::atTime(100);
    EXPECT_LT(at_time, EventOrderPoint::atEvent(100, 0, 0));
    EXPECT_LT(at_time, EventOrderPoint::atEvent(100, 7, 3));
    EXPECT_LT(at_time, EventOrderPoint::atEvent(100, UINT64_MAX, UINT32_MAX));
    EXPECT_NE(at_time, EventOrderPoint::atEvent(100, 0, 0));
    EXPECT_GT(EventOrderPoint::atEvent(100, 0, 0), at_time);
    // and after every event at an earlier time
    EXPECT_GT(at_time, EventOrderPoint::atEvent(99, UINT64_MAX, UINT32_MAX));
    EXPECT_LT(EventOrderPoint::atEvent(99, UINT64_MAX, UINT32_MAX), at_time);
    // and before every point at a later time
    EXPECT_LT(EventOrderPoint::atEvent(100, UINT64_MAX, UINT32_MAX), EventOrderPoint::atTime(101));
}

TEST(EventOrderPoint, IdentitiesOrderByTimeThenClientIdThenIndex)
{
    std::vector<EventOrderPoint> const ascending{EventOrderPoint::atEvent(100, 1, 9),
                                                 EventOrderPoint::atEvent(100, 2, 0),
                                                 EventOrderPoint::atEvent(100, 2, 1),
                                                 EventOrderPoint::atEvent(100, 3, 0),
                                                 EventOrderPoint::atEvent(101, 0, 0)};
    for(std::size_t i = 0; i < ascending.size(); ++i)
    {
        for(std::size_t j = 0; j < ascending.size(); ++j)
        {
            SCOPED_TRACE(::testing::Message() << ascending[i] << " vs " << ascending[j]);
            EXPECT_EQ(ascending[i] < ascending[j], i < j);
            EXPECT_EQ(ascending[i] <= ascending[j], i <= j);
            EXPECT_EQ(ascending[i] > ascending[j], i > j);
            EXPECT_EQ(ascending[i] >= ascending[j], i >= j);
            EXPECT_EQ(ascending[i] == ascending[j], i == j);
            EXPECT_EQ(ascending[i] != ascending[j], i != j);
        }
    }
    // a higher client id at the same time outranks any index
    EXPECT_LT(EventOrderPoint::atEvent(100, 1, UINT32_MAX), EventOrderPoint::atEvent(100, 2, 0));
    // a later time outranks any client id and index
    EXPECT_LT(EventOrderPoint::atEvent(100, UINT64_MAX, UINT32_MAX), EventOrderPoint::atEvent(101, 0, 0));
}

TEST(EventOrderPoint, IdentityFromAnEventKeyIsThatEvent)
{
    EventOrderPoint const point = EventOrderPoint::atEvent(EventSequence{100, 2, 1});
    EXPECT_EQ(point.time, 100u);
    EXPECT_TRUE(point.has_id);
    EXPECT_EQ(point.client_id, 2u);
    EXPECT_EQ(point.index, 1u);
    EXPECT_EQ(point, EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_NE(point, EventOrderPoint::atEvent(100, 2, 2));
    EXPECT_NE(point, EventOrderPoint::atEvent(100, 3, 1));
    EXPECT_NE(point, EventOrderPoint::atEvent(101, 2, 1));
}

TEST(EventOrderPoint, ComparesWithEventKeysInEitherOrder)
{
    EventSequence const key{100, 2, 1};
    // an identity as an upper bound includes its own event
    EXPECT_TRUE(key <= EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_TRUE(key == EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_FALSE(key != EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_FALSE(key < EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_TRUE(key >= EventOrderPoint::atEvent(100, 2, 1));
    EXPECT_TRUE(EventOrderPoint::atEvent(100, 2, 1) >= key);
    EXPECT_TRUE(EventOrderPoint::atEvent(100, 2, 1) == key);
    // a time as an upper bound includes nothing at its time
    EXPECT_FALSE(key <= EventOrderPoint::atTime(100));
    EXPECT_TRUE(key > EventOrderPoint::atTime(100));
    EXPECT_TRUE(key != EventOrderPoint::atTime(100));
    EXPECT_TRUE(EventOrderPoint::atTime(100) < key);
    EXPECT_TRUE(EventOrderPoint::atTime(100) != key);
    EXPECT_TRUE(key < EventOrderPoint::atTime(101));
    EXPECT_TRUE(EventOrderPoint::atTime(101) > key);
    EXPECT_TRUE(EventOrderPoint::atTime(101) >= key);
    // client id before index
    EXPECT_TRUE(key < EventOrderPoint::atEvent(100, 3, 0));
    EXPECT_TRUE(EventOrderPoint::atEvent(100, 3, 0) > key);
    EXPECT_TRUE(key > EventOrderPoint::atEvent(100, 1, 9));
    EXPECT_TRUE(EventOrderPoint::atEvent(100, 1, 9) < key);
    EXPECT_TRUE(EventOrderPoint::atEvent(100, 1, 9) <= key);
}

// Every pair from a small grid, with equal times and every client id and index
// order: identities order as their EventSequence keys do, and a time orders
// after every key below it and before every key at or above it.
TEST(EventOrderPoint, OrdersAsEventSequenceOverAGrid)
{
    std::vector<EventSequence> keys;
    for(chl::chrono_time time: {1u, 2u, 3u})
        for(chl::ClientId client: {0u, 1u, 2u})
            for(chl::chrono_index index: {0u, 1u, 2u}) keys.emplace_back(time, client, index);
    for(auto const& a: keys)
    {
        for(auto const& b: keys)
        {
            EXPECT_EQ(EventOrderPoint::atEvent(a) < EventOrderPoint::atEvent(b), a < b);
            EXPECT_EQ(EventOrderPoint::atEvent(a) == EventOrderPoint::atEvent(b), a == b);
            EXPECT_EQ(a < EventOrderPoint::atEvent(b), a < b);
            EXPECT_EQ(EventOrderPoint::atEvent(a) <= b, a <= b);
        }
        for(chl::chrono_time time: {0u, 1u, 2u, 3u, 4u})
        {
            EXPECT_EQ(a < EventOrderPoint::atTime(time), std::get<0>(a) < time);
            EXPECT_EQ(a <= EventOrderPoint::atTime(time), std::get<0>(a) < time);
            EXPECT_EQ(EventOrderPoint::atTime(time) <= a, time <= std::get<0>(a));
            EXPECT_FALSE(a == EventOrderPoint::atTime(time));
        }
    }
}

TEST(EventOrderPoint, PrintsTheTimeOrTheIdentity)
{
    EXPECT_EQ(chl::to_string(EventOrderPoint::atTime(100)), "100");
    EXPECT_EQ(chl::to_string(EventOrderPoint::atEvent(100, 2, 1)), "100:2:1");
    std::ostringstream out;
    out << EventOrderPoint::atEvent(7, 8, 9) << " " << EventOrderPoint::atTime(5);
    EXPECT_EQ(out.str(), "7:8:9 5");
}

TEST(EventOrderPoint, LeavesOtherOperatorsVisibleInTheNamespace)
{
    chl::ServiceId const a("ofi+tcp", "127.0.0.1", 6666, 21), b("ofi+tcp", "127.0.0.1", 6666, 22);
    EXPECT_TRUE(chl::sameService(a, a));
    EXPECT_FALSE(chl::sameService(a, b));
    EXPECT_EQ(chl::printed(a), "ServiceId{ofi+tcp:127.0.0.1:6666:21}");
}

TEST(HoldingBack, DefaultEntryNamesNoReason)
{
    chl::HoldingBack const entry;
    EXPECT_TRUE(entry.keeper.empty());
    EXPECT_EQ(entry.reason, chl::HoldingBackReason::NONE);
    EXPECT_EQ(static_cast<uint8_t>(entry.reason), 0u);
}

TEST(HoldingBack, ReasonsHaveFixedValuesAndNames)
{
    static_assert(sizeof(chl::HoldingBackReason) == 1, "one byte on the wire");
    struct Expected
    {
        chl::HoldingBackReason reason;
        unsigned value;
        std::string name;
    };
    std::vector<Expected> const reasons{{chl::HoldingBackReason::NONE, 0, "none"},
                                        {chl::HoldingBackReason::NO_ANSWER, 1, "no_answer"},
                                        {chl::HoldingBackReason::MODE_OFF, 2, "mode_off"},
                                        {chl::HoldingBackReason::RESTART_GATE, 3, "restart_gate"},
                                        {chl::HoldingBackReason::NO_ROSTER, 4, "no_roster"},
                                        {chl::HoldingBackReason::ARCHIVE_UNREADABLE, 5, "archive_unreadable"},
                                        {chl::HoldingBackReason::CLAIM, 6, "claim"},
                                        {chl::HoldingBackReason::TRUNCATED, 7, "truncated"}};
    for(auto const& expected: reasons)
    {
        EXPECT_EQ(static_cast<unsigned>(expected.reason), expected.value);
        EXPECT_EQ(std::string(chl::holdingBackReasonName(expected.reason)), expected.name);
    }
    EXPECT_EQ(std::string(chl::holdingBackReasonName(static_cast<chl::HoldingBackReason>(8))), "unknown");
    EXPECT_EQ(std::string(chl::holdingBackReasonName(static_cast<chl::HoldingBackReason>(255))), "unknown");
}

namespace
{
// Records the fields serialize() hands to the archive, in order.
struct FieldRecorder
{
    std::vector<std::string> fields;

    FieldRecorder& operator&(std::string& value)
    {
        fields.push_back("keeper=" + value);
        return *this;
    }

    FieldRecorder& operator&(chl::HoldingBackReason& value)
    {
        fields.push_back("reason=" + std::to_string(static_cast<unsigned>(value)));
        return *this;
    }
};
} // namespace

TEST(HoldingBack, SerializesTheKeeperThenTheReason)
{
    chl::HoldingBack entry{"ofi+tcp://127.0.0.1:6666", chl::HoldingBackReason::TRUNCATED};
    FieldRecorder recorder;
    entry.serialize(recorder);
    EXPECT_EQ(recorder.fields, (std::vector<std::string>{"keeper=ofi+tcp://127.0.0.1:6666", "reason=7"}));
}
