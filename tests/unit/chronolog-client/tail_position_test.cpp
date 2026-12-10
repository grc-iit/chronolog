// Unit tests for TailPosition, a resume position in event order.
//
// FromStart and FromTime are a time with no identity, so they order before
// every event at that time and a tail from them includes those events.
// After(event) is that event's identity, so the event itself is not after
// the position and the next event in (time, client id, index) order is.
// Serialization writes time, has_id, client_id, index, in that order.

#include <gtest/gtest.h>

#include <cstdint>
#include <sstream>
#include <string>

#include <cereal/archives/binary.hpp>

#include <ServiceId.h>
#include <TailPosition.h>

namespace chl = chronolog;

// Code inside the namespace that compares ServiceId. Operators of TailPosition
// declared at namespace scope would hide ServiceId's ==, which is declared
// outside the namespace.
namespace chronolog
{
namespace
{
bool sameService(ServiceId const& a, ServiceId const& b) { return a == b; }
} // namespace
} // namespace chronolog

namespace
{

chl::Event eventAt(chl::chrono_time time, chl::ClientId client, chl::chrono_index index)
{
    return chl::Event(time, client, index, "payload");
}

chl::TailPosition roundTrip(chl::TailPosition const& original, std::string* bytes_out)
{
    std::ostringstream out(std::ios::binary);
    {
        cereal::BinaryOutputArchive archive(out);
        archive(original);
    }
    std::string const bytes = out.str();
    if(bytes_out != nullptr)
    {
        *bytes_out = bytes;
    }

    chl::TailPosition decoded;
    std::istringstream in(bytes, std::ios::binary);
    cereal::BinaryInputArchive archive(in);
    archive(decoded);
    EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    return decoded;
}

void expectSamePosition(chl::TailPosition const& decoded, chl::TailPosition const& original)
{
    EXPECT_EQ(decoded.time, original.time);
    EXPECT_EQ(decoded.has_id, original.has_id);
    EXPECT_EQ(decoded.client_id, original.client_id);
    EXPECT_EQ(decoded.index, original.index);
}

} // namespace

TEST(TailPosition, EqualTimesOrderByClientIdThenIndex)
{
    chl::Event const low_client = eventAt(100, 1, 9);
    chl::Event const same_client_low_index = eventAt(100, 2, 0);
    chl::Event const same_client_high_index = eventAt(100, 2, 1);
    chl::Event const high_client = eventAt(100, 3, 0);
    chl::Event const later_time = eventAt(101, 0, 0);

    EXPECT_TRUE(chl::isAfter(same_client_low_index, chl::TailPosition::After(low_client)));
    EXPECT_FALSE(chl::isAfter(low_client, chl::TailPosition::After(same_client_low_index)));

    EXPECT_TRUE(chl::isAfter(same_client_high_index, chl::TailPosition::After(same_client_low_index)));
    EXPECT_FALSE(chl::isAfter(same_client_low_index, chl::TailPosition::After(same_client_high_index)));
    EXPECT_FALSE(chl::isAfter(same_client_low_index, chl::TailPosition::After(same_client_low_index)));

    EXPECT_TRUE(chl::isAfter(high_client, chl::TailPosition::After(same_client_high_index)));
    EXPECT_FALSE(chl::isAfter(same_client_high_index, chl::TailPosition::After(high_client)));

    EXPECT_TRUE(chl::isAfter(later_time, chl::TailPosition::After(high_client)));
    EXPECT_FALSE(chl::isAfter(high_client, chl::TailPosition::After(later_time)));

    // Index wraps to the next client id; time wraps past the last client id.
    EXPECT_TRUE(chl::isAfter(eventAt(100, 2, 0), chl::TailPosition::After(eventAt(100, 1, UINT32_MAX))));
    EXPECT_FALSE(chl::isAfter(eventAt(100, 1, UINT32_MAX), chl::TailPosition::After(eventAt(100, 2, 0))));
    EXPECT_TRUE(chl::isAfter(eventAt(101, 0, 0), chl::TailPosition::After(eventAt(100, UINT64_MAX, UINT32_MAX))));
    EXPECT_FALSE(chl::isAfter(eventAt(100, UINT64_MAX, UINT32_MAX), chl::TailPosition::After(eventAt(101, 0, 0))));
}

TEST(TailPosition, FromTimeOrdersBeforeEveryEventAtThatTime)
{
    chl::TailPosition const at_time = chl::TailPosition::FromTime(100);
    EXPECT_EQ(at_time.time, 100u);
    EXPECT_FALSE(at_time.has_id);
    EXPECT_EQ(at_time.client_id, 0u);
    EXPECT_EQ(at_time.index, 0u);

    EXPECT_TRUE(chl::isAfter(eventAt(100, 0, 0), at_time));
    EXPECT_TRUE(chl::isAfter(eventAt(100, 7, 3), at_time));
    EXPECT_TRUE(chl::isAfter(eventAt(100, UINT64_MAX, UINT32_MAX), at_time));
    EXPECT_TRUE(chl::isAfter(eventAt(101, 0, 0), at_time));

    EXPECT_FALSE(chl::isAfter(eventAt(99, UINT64_MAX, UINT32_MAX), at_time));
    EXPECT_FALSE(chl::isAfter(eventAt(0, 0, 0), at_time));
}

TEST(TailPosition, AfterEventIsAfterThatEventAndBeforeTheNext)
{
    chl::Event const event = eventAt(100, 2, 1);
    chl::TailPosition const position = chl::TailPosition::After(event);
    EXPECT_EQ(position.time, 100u);
    EXPECT_TRUE(position.has_id);
    EXPECT_EQ(position.client_id, 2u);
    EXPECT_EQ(position.index, 1u);

    EXPECT_FALSE(chl::isAfter(event, position));
    EXPECT_FALSE(chl::isAfter(eventAt(100, 2, 0), position));
    EXPECT_FALSE(chl::isAfter(eventAt(100, 1, 9), position));
    EXPECT_FALSE(chl::isAfter(eventAt(99, UINT64_MAX, UINT32_MAX), position));

    // The next event in order is the same time, same client, next index.
    EXPECT_TRUE(chl::isAfter(eventAt(100, 2, 2), position));
    EXPECT_TRUE(chl::isAfter(eventAt(100, 3, 0), position));
    EXPECT_TRUE(chl::isAfter(eventAt(101, 0, 0), position));

    // The event itself is after a time-only position at its time, and not
    // after its own identity. A different payload at the same identity is
    // still not after the position.
    EXPECT_TRUE(chl::isAfter(event, chl::TailPosition::FromTime(event.time())));
    EXPECT_FALSE(chl::isAfter(chl::Event(100, 2, 1, "other"), position));
}

TEST(TailPosition, IdlessPositionComparesByTimeOnly)
{
    chl::TailPosition const stray{100, false, 5, 6};
    chl::TailPosition const at_time = chl::TailPosition::FromTime(100);
    EXPECT_EQ(stray, at_time);
    EXPECT_FALSE(stray != at_time);
    EXPECT_EQ(at_time, stray);
    EXPECT_NE(stray, chl::TailPosition::FromTime(101));
    EXPECT_NE(stray, chl::TailPosition::After(eventAt(100, 5, 6)));

    EXPECT_TRUE(chl::isAfter(eventAt(100, 0, 0), stray));
    EXPECT_TRUE(chl::isAfter(eventAt(100, UINT64_MAX, UINT32_MAX), stray));
    EXPECT_FALSE(chl::isAfter(eventAt(99, UINT64_MAX, UINT32_MAX), stray));
    EXPECT_EQ(chl::isAfter(eventAt(100, 7, 3), stray), chl::isAfter(eventAt(100, 7, 3), at_time));
}

TEST(TailPosition, LeavesOtherOperatorsVisibleInTheNamespace)
{
    chl::ServiceId const a("ofi+tcp", "127.0.0.1", 6666, 21), b("ofi+tcp", "127.0.0.1", 6666, 22);
    EXPECT_TRUE(chl::sameService(a, a));
    EXPECT_FALSE(chl::sameService(a, b));
}

TEST(TailPosition, FromStartIsBeforeEveryEvent)
{
    chl::TailPosition const start = chl::TailPosition::FromStart();
    EXPECT_EQ(start.time, 0u);
    EXPECT_FALSE(start.has_id);
    EXPECT_EQ(start.client_id, 0u);
    EXPECT_EQ(start.index, 0u);

    EXPECT_TRUE(chl::isAfter(eventAt(0, 0, 0), start));
    EXPECT_TRUE(chl::isAfter(eventAt(0, UINT64_MAX, UINT32_MAX), start));
    EXPECT_TRUE(chl::isAfter(eventAt(1, 0, 0), start));
    EXPECT_TRUE(chl::isAfter(eventAt(UINT64_MAX, UINT64_MAX, UINT32_MAX), start));
}

TEST(TailPosition, SerializationRoundTripPreservesTimeIdentityAndWireOrder)
{
    chl::TailPosition const start = chl::TailPosition::FromStart();
    chl::TailPosition const at_time = chl::TailPosition::FromTime(1234567890123456789ull);
    chl::Event const event = eventAt(100, 7, 3);
    chl::TailPosition const after = chl::TailPosition::After(event);
    // An identity at time 0 with a zero client id and index is not FromStart.
    chl::TailPosition const zero_identity = chl::TailPosition::After(eventAt(0, 0, 0));

    std::string start_bytes;
    std::string at_time_bytes;
    std::string after_bytes;
    std::string zero_bytes;
    expectSamePosition(roundTrip(start, &start_bytes), start);
    expectSamePosition(roundTrip(at_time, &at_time_bytes), at_time);
    expectSamePosition(roundTrip(after, &after_bytes), after);
    expectSamePosition(roundTrip(zero_identity, &zero_bytes), zero_identity);
    EXPECT_NE(start_bytes, zero_bytes);
    EXPECT_NE(at_time_bytes, after_bytes);

    chl::TailPosition decoded;
    EXPECT_FALSE(decoded.has_id);
    {
        std::istringstream in(after_bytes, std::ios::binary);
        cereal::BinaryInputArchive archive(in);
        archive(decoded);
        EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    }
    EXPECT_EQ(decoded, after);
    EXPECT_TRUE(decoded.has_id);
    EXPECT_EQ(decoded.time, 100u);
    EXPECT_EQ(decoded.client_id, 7u);
    EXPECT_EQ(decoded.index, 3u);

    chl::chrono_time time = 1;
    bool has_id = false;
    chl::ClientId client_id = 1;
    chl::chrono_index index = 1;
    {
        std::istringstream in(after_bytes, std::ios::binary);
        cereal::BinaryInputArchive archive(in);
        archive(time, has_id, client_id, index);
        EXPECT_EQ(in.peek(), std::char_traits<char>::eof());
    }
    EXPECT_EQ(time, 100u);
    EXPECT_TRUE(has_id);
    EXPECT_EQ(client_id, 7u);
    EXPECT_EQ(index, 3u);
}
