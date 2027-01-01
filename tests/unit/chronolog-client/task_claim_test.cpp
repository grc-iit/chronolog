#include "TaskClaim.h"
#include "TaskClaimWire.h"
#include "chronolog_client.h"

#include <array>
#include <limits>
#include <memory>
#include <new>
#include <sys/mman.h>
#include <unistd.h>
#include <tuple>
#include <utility>

#include <gtest/gtest.h>
#include <mercury.h>
#include <thallium/serialization/proc_input_archive.hpp>
#include <thallium/serialization/proc_output_archive.hpp>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>

namespace
{
using namespace chronolog;

TEST(TaskClaim, RequestTextLimits)
{
    TaskClaimRequest const valid{"project", "task", "holder", 1, "", "request"};
    struct Field
    {
        std::string TaskClaimRequest::*member;
        char const* name;
        std::size_t bytes;
        bool emptyAllowed;
    };
    for(auto const& field: {Field{&TaskClaimRequest::task, "task", 1024, false},
                            Field{&TaskClaimRequest::holder, "holder", 256, false},
                            Field{&TaskClaimRequest::note, "note", 256, true},
                            Field{&TaskClaimRequest::request_id, "request_id", 64, false}})
    {
        SCOPED_TRACE(field.name);
        auto request = valid;
        auto& value = request.*field.member;
        std::string why = "unchanged";
        value = std::string(field.bytes - 2, 'x') + "\xc3\xa9";
        EXPECT_EQ(checkTaskClaim(request, &why), CL_SUCCESS);
        EXPECT_EQ(why, "unchanged");
        value += 'x';
        EXPECT_EQ(checkTaskClaim(request, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, field.name);
        value.clear();
        why = "unchanged";
        EXPECT_EQ(checkTaskClaim(request, &why), field.emptyAllowed ? CL_SUCCESS : CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, field.emptyAllowed ? "unchanged" : field.name);
        why.clear();
        value = "\xff";
        EXPECT_EQ(checkTaskClaim(request, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, field.name);
    }
}

TEST(TaskClaim, RequestNameChronicleAndTime)
{
    TaskClaimRequest
            request{"\xff", std::string("a/.\0b", 5), "holder", 1, "", "request", std::numeric_limits<uint64_t>::max()};
    EXPECT_EQ(checkTaskClaim(request), CL_SUCCESS);
    request.seconds = std::numeric_limits<uint64_t>::max();
    EXPECT_EQ(checkTaskClaim(request), CL_SUCCESS);
    request.seconds = 0;
    std::string why;
    EXPECT_EQ(checkTaskClaim(request, &why), CL_ERR_INVALID_ARG);
    EXPECT_EQ(why, "seconds");
    request.seconds = 1;
    request.chronicle.clear();
    EXPECT_EQ(checkTaskClaim(request, &why), CL_ERR_INVALID_ARG);
    EXPECT_EQ(why, "chronicle");
}

TEST(TaskClaim, QueryTextLimits)
{
    TaskClaimQuery valid;
    valid.chronicle = "project";
    for(auto const& [member, name]:
        {std::pair{&TaskClaimQuery::prefix, "prefix"}, std::pair{&TaskClaimQuery::after, "after"}})
    {
        SCOPED_TRACE(name);
        auto query = valid;
        auto& value = query.*member;
        std::string why = "unchanged";
        EXPECT_EQ(checkTaskQuery(query, &why), CL_SUCCESS);
        EXPECT_EQ(why, "unchanged");
        value = std::string(1022, 'x') + "\xc3\xa9";
        EXPECT_EQ(checkTaskQuery(query), CL_SUCCESS);
        value += 'x';
        EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, name);
        why.clear();
        value = "\xff";
        EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, name);
    }
}

TEST(TaskClaim, QueryModeStateAndPageSize)
{
    TaskClaimQuery query;
    query.chronicle = "\xff";
    EXPECT_EQ(query.limit, 100u);
    EXPECT_EQ(checkTaskQuery(query), CL_SUCCESS);
    query.exact = true;
    std::string why;
    EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
    EXPECT_EQ(why, "prefix");
    query.prefix = std::string("a/.\0b", 5);
    EXPECT_EQ(checkTaskQuery(query), CL_SUCCESS);
    query.after = "page";
    EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
    EXPECT_EQ(why, "after");
    query.after.clear();
    query.states = {TaskClaimState::Held, TaskClaimState::Expired};
    for(auto const state: {0, 7, 255})
    {
        query.states.back() = static_cast<TaskClaimState>(state);
        EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, "states");
    }
    query.states.back() = TaskClaimState::Expired;
    query.limit = 1;
    EXPECT_EQ(checkTaskQuery(query), CL_SUCCESS);
    query.limit = 1000;
    EXPECT_EQ(checkTaskQuery(query), CL_SUCCESS);
    for(auto const limit: {0u, 1001u})
    {
        query.limit = limit;
        EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, "limit");
    }
    query.limit = 100;
    query.chronicle.clear();
    EXPECT_EQ(checkTaskQuery(query, &why), CL_ERR_INVALID_ARG);
    EXPECT_EQ(why, "chronicle");
}

TEST(TaskClaim, StateNames)
{
    std::array const names{"held", "done", "failed", "released", "replaced", "expired"};
    for(std::size_t i = 0; i < names.size(); ++i)
    {
        EXPECT_STREQ(to_string(static_cast<TaskClaimState>(i + 1)), names[i]);
    }
    EXPECT_STREQ(to_string(static_cast<TaskClaimState>(0)), "unknown");
    EXPECT_STREQ(to_string(static_cast<TaskClaimState>(7)), "unknown");
}

TEST(TaskClaim, TimeLeft)
{
    TaskClaimReply reply;
    reply.now = 10;
    EXPECT_EQ(reply.left(), 0u);
    reply.claim.emplace();
    reply.claim->until = 11;
    EXPECT_EQ(reply.left(), 1u);
    reply.claim->until = 10;
    EXPECT_EQ(reply.left(), 0u);
    reply.claim->until = 9;
    EXPECT_EQ(reply.left(), 0u);
    reply.claim->until = 11;
    for(auto state: {TaskClaimState::Done,
                     TaskClaimState::Failed,
                     TaskClaimState::Released,
                     TaskClaimState::Replaced,
                     TaskClaimState::Expired})
    {
        reply.claim->state = state;
        EXPECT_EQ(reply.left(), 0u);
    }
}

template <typename T>
void transfer(T const& original, T& decoded)
{
    std::array<char, 4096> bytes{};
    std::unique_ptr<hg_class_t, decltype(&HG_Finalize)> const hgClass(HG_Init("na+sm", HG_FALSE), HG_Finalize);
    ASSERT_NE(hgClass, nullptr);
    hg_proc_t proc = nullptr;
    ASSERT_EQ(hg_proc_create_set(hgClass.get(), bytes.data(), bytes.size(), HG_ENCODE, HG_NOHASH, &proc), HG_SUCCESS);
    std::unique_ptr<hg_proc, decltype(&hg_proc_free)> const owner(proc, hg_proc_free);
    std::tuple<> context;
    thallium::proc_output_archive<> output(proc, context);
    output(original);
    auto const used = hg_proc_get_size_used(proc);
    ASSERT_LE(used, bytes.size());
    ASSERT_GT(used, 0u);
    ASSERT_EQ(hg_proc_reset(proc, bytes.data(), used, HG_DECODE), HG_SUCCESS);
    thallium::proc_input_archive<> input(proc, context);
    input(decoded);
    EXPECT_EQ(hg_proc_get_size_left(proc), 0u);
}

TEST(TaskClaim, ReadOnlyEmptyReplySerialization)
{
    auto const pageSize = sysconf(_SC_PAGESIZE);
    ASSERT_GT(pageSize, 0);
    auto const size = static_cast<std::size_t>(pageSize);
    ASSERT_GE(size, sizeof(TaskClaimReply));
    void* page = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(page, MAP_FAILED);
    auto const* reply = new(page) TaskClaimReply{};
    ASSERT_EQ(mprotect(page, size, PROT_READ), 0);
    TaskClaimReply decoded;
    transfer(*reply, decoded);
    EXPECT_FALSE(decoded.claim);
    EXPECT_FALSE(decoded.previous);
    ASSERT_EQ(mprotect(page, size, PROT_READ | PROT_WRITE), 0);
    reply->~TaskClaimReply();
    EXPECT_EQ(munmap(page, size), 0);
}

TEST(TaskClaim, InvalidStatesFromWire)
{
    for(auto state: {0, 7, 255})
    {
        SCOPED_TRACE(state);
        TaskClaim original;
        original.state = static_cast<TaskClaimState>(state);
        original.until = 11;
        TaskClaim decoded;
        ASSERT_NO_FATAL_FAILURE(transfer(original, decoded));
        EXPECT_EQ(decoded.state, original.state);
        EXPECT_STREQ(to_string(decoded.state), "unknown");
        TaskClaimReply reply;
        reply.now = 10;
        reply.claim = decoded;
        EXPECT_EQ(reply.left(), 0u);

        TaskClaimQuery query;
        query.chronicle = "project";
        query.states = {static_cast<TaskClaimState>(state)};
        TaskClaimQuery decodedQuery;
        ASSERT_NO_FATAL_FAILURE(transfer(query, decodedQuery));
        ASSERT_EQ(decodedQuery.states.size(), 1u);
        EXPECT_EQ(decodedQuery.states[0], query.states[0]);
        std::string why;
        EXPECT_EQ(checkTaskQuery(decodedQuery, &why), CL_ERR_INVALID_ARG);
        EXPECT_EQ(why, "states");
    }
}

void expectClaim(TaskClaim const& decoded, TaskClaim const& expected)
{
    EXPECT_EQ(decoded.chronicle, expected.chronicle);
    EXPECT_EQ(decoded.task, expected.task);
    EXPECT_EQ(decoded.holder, expected.holder);
    EXPECT_EQ(decoded.note, expected.note);
    EXPECT_EQ(decoded.request_id, expected.request_id);
    EXPECT_EQ(decoded.number, expected.number);
    EXPECT_EQ(decoded.claimed_at, expected.claimed_at);
    EXPECT_EQ(decoded.until, expected.until);
    EXPECT_EQ(decoded.state, expected.state);
    EXPECT_EQ(decoded.result, expected.result);
}

TaskClaim const finished{"project",
                         std::string("a/.\0b", 5),
                         "holder",
                         "note",
                         "request",
                         123,
                         456,
                         789,
                         TaskClaimState::Done,
                         EventId{"records", "results", 42, 73, 9}};

TEST(TaskClaim, ThalliumOptionalNoteRoundTrip)
{
    TaskClaimWireNote decoded;
    for(auto const& note:
        {std::optional<std::string>{"scheduler 42"}, std::optional<std::string>{""}, std::optional<std::string>{}})
    {
        ASSERT_NO_FATAL_FAILURE(transfer(TaskClaimWireNote{note}, decoded));
        EXPECT_EQ(decoded.value, note);
    }
}

TEST(TaskClaim, ThalliumOptionalResultRoundTrip)
{
    TaskClaimWireResult decoded;
    for(auto const& result: {finished.result, std::optional<EventId>{}})
    {
        ASSERT_NO_FATAL_FAILURE(transfer(TaskClaimWireResult{result}, decoded));
        EXPECT_EQ(decoded.value, result);
    }
}

TEST(TaskClaim, ThalliumClaimRoundTrip)
{
    TaskClaim decoded;
    ASSERT_NO_FATAL_FAILURE(transfer(finished, decoded));
    expectClaim(decoded, finished);
    auto current = finished;
    current.result.reset();
    current.state = TaskClaimState::Held;
    ASSERT_NO_FATAL_FAILURE(transfer(current, decoded));
    expectClaim(decoded, current);
}

TEST(TaskClaim, ThalliumRequestAndQueryRoundTrip)
{
    TaskClaimRequest const request{"project", finished.task, "holder", 123, "note", "request", 99};
    TaskClaimRequest decodedRequest;
    ASSERT_NO_FATAL_FAILURE(transfer(request, decodedRequest));
    EXPECT_EQ(decodedRequest.chronicle, request.chronicle);
    EXPECT_EQ(decodedRequest.task, request.task);
    EXPECT_EQ(decodedRequest.holder, request.holder);
    EXPECT_EQ(decodedRequest.seconds, request.seconds);
    EXPECT_EQ(decodedRequest.note, request.note);
    EXPECT_EQ(decodedRequest.request_id, request.request_id);
    EXPECT_EQ(decodedRequest.after, request.after);
    TaskClaimQuery const query{"project", finished.task, true, {TaskClaimState::Held, TaskClaimState::Expired}, "", 12};
    TaskClaimQuery decodedQuery;
    ASSERT_NO_FATAL_FAILURE(transfer(query, decodedQuery));
    EXPECT_EQ(decodedQuery.chronicle, query.chronicle);
    EXPECT_EQ(decodedQuery.prefix, query.prefix);
    EXPECT_EQ(decodedQuery.exact, query.exact);
    EXPECT_EQ(decodedQuery.states, query.states);
    EXPECT_EQ(decodedQuery.after, query.after);
    EXPECT_EQ(decodedQuery.limit, query.limit);
    auto page = query;
    page.exact = false;
    page.after = "first";
    ASSERT_NO_FATAL_FAILURE(transfer(page, decodedQuery));
    EXPECT_EQ(decodedQuery.after, page.after);
    EXPECT_EQ(decodedQuery.exact, page.exact);
}

TEST(TaskClaim, ThalliumReplyRoundTrip)
{
    auto current = finished;
    ++current.number;
    current.result.reset();
    current.state = TaskClaimState::Held;
    TaskClaimReply reply{CL_SUCCESS, true, 567, "request", current, finished};
    TaskClaimReply decoded;
    ASSERT_NO_FATAL_FAILURE(transfer(reply, decoded));
    EXPECT_EQ(decoded.status, reply.status);
    EXPECT_EQ(decoded.own, reply.own);
    EXPECT_EQ(decoded.now, reply.now);
    EXPECT_EQ(decoded.request_id, reply.request_id);
    ASSERT_TRUE(decoded.claim);
    expectClaim(*decoded.claim, current);
    ASSERT_TRUE(decoded.previous);
    expectClaim(*decoded.previous, finished);
    reply.claim.reset();
    ASSERT_NO_FATAL_FAILURE(transfer(reply, decoded));
    EXPECT_FALSE(decoded.claim);
    ASSERT_TRUE(decoded.previous);
    expectClaim(*decoded.previous, finished);

    reply.claim = current;
    reply.previous.reset();
    ASSERT_NO_FATAL_FAILURE(transfer(reply, decoded));
    ASSERT_TRUE(decoded.claim);
    expectClaim(*decoded.claim, current);
    EXPECT_FALSE(decoded.previous);

    reply.claim.reset();
    ASSERT_NO_FATAL_FAILURE(transfer(reply, decoded));
    EXPECT_FALSE(decoded.claim);
    EXPECT_FALSE(decoded.previous);
}

TEST(TaskClaim, ThalliumListRoundTrip)
{
    auto current = finished;
    ++current.number;
    current.result.reset();
    current.state = TaskClaimState::Held;
    TaskClaimList const list{CL_SUCCESS, 567, {current, finished}, true};
    TaskClaimList decoded;
    ASSERT_NO_FATAL_FAILURE(transfer(list, decoded));
    EXPECT_EQ(decoded.status, list.status);
    EXPECT_EQ(decoded.now, list.now);
    EXPECT_EQ(decoded.more, list.more);
    ASSERT_EQ(decoded.claims.size(), list.claims.size());
    expectClaim(decoded.claims[0], current);
    expectClaim(decoded.claims[1], finished);
}
} // namespace
