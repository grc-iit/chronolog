#include <gtest/gtest.h>
#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

#include <chrono_monitor.h>
#include <InMemoryCatalogStore.h>
#include <SqliteCatalogStore.h>
#include <TaskClaim.h>

namespace
{
using namespace chronolog;
namespace fs = std::filesystem;
using State = TaskClaimState;

constexpr uint64_t now = 10'000'000'000;
constexpr char project[] = "project";
constexpr char task[] = "simulation";
auto const projectId = catalogChronicleIdOf(project);

TaskClaimRequest request(std::string name = task, std::string id = "first")
{
    return {project, std::move(name), "holder", 5, "note", std::move(id)};
}

TaskClaimQuery query(std::string name = {})
{
    TaskClaimQuery q;
    q.chronicle = project;
    q.exact = !name.empty();
    q.prefix = std::move(name);
    return q;
}

auto fields(TaskClaim const& row)
{
    return std::tie(row.chronicle,
                    row.task,
                    row.holder,
                    row.note,
                    row.request_id,
                    row.number,
                    row.claimed_at,
                    row.until,
                    row.state,
                    row.result);
}

void expectSameReply(TaskClaimReply const& first, TaskClaimReply const& repeat)
{
    EXPECT_EQ(repeat.status, first.status);
    EXPECT_EQ(repeat.own, first.own);
    EXPECT_EQ(repeat.request_id, first.request_id);
    ASSERT_EQ(repeat.claim.has_value(), first.claim.has_value());
    if(first.claim)
    {
        EXPECT_EQ(fields(*repeat.claim), fields(*first.claim));
    }
    ASSERT_EQ(repeat.previous.has_value(), first.previous.has_value());
    if(first.previous)
    {
        EXPECT_EQ(fields(*repeat.previous), fields(*first.previous));
    }
}

uint64_t unixMicroseconds()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
}

class CatalogFile
{
public:
    CatalogFile()
    {
        auto pattern = (fs::temp_directory_path() / "chronolog-task-claims-XXXXXX").string();
        if(::mkdtemp(pattern.data()))
            dir = pattern;
    }

    ~CatalogFile()
    {
        std::error_code error;
        if(!dir.empty())
            fs::remove_all(dir, error);
    }

    fs::path path() const { return dir / "catalog.sqlite"; }
    fs::path dir;
};

using Database = std::unique_ptr<sqlite3, decltype(&sqlite3_close)>;

Database connect(fs::path const& file)
{
    sqlite3* db = nullptr;
    EXPECT_EQ(sqlite3_open(file.c_str(), &db), SQLITE_OK);
    return Database(db, sqlite3_close);
}

void sql(Database const& db, std::string const& statements)
{
    ASSERT_EQ(sqlite3_exec(db.get(), statements.c_str(), nullptr, nullptr, nullptr), SQLITE_OK)
            << sqlite3_errmsg(db.get());
}

template <typename Store>
class TaskClaimStore: public ::testing::Test
{
protected:
    void SetUp() override
    {
        ASSERT_FALSE(file.dir.empty());
        if constexpr(std::is_same_v<Store, SqliteCatalogStore>)
            store = std::make_unique<Store>(file.path().string());
        else
            store = std::make_unique<Store>();
        ASSERT_EQ(store->open(), CL_SUCCESS);
        ASSERT_EQ(store->insertChronicle(projectId, project), CL_SUCCESS);
    }

    CatalogFile file;
    std::unique_ptr<Store> store;
};

using Stores = ::testing::Types<InMemoryCatalogStore, SqliteCatalogStore>;
TYPED_TEST_SUITE(TaskClaimStore, Stores);

// A store with a catalog of its own that has given no claim yet.
template <typename Store>
std::unique_ptr<Store> newStore(fs::path const& file)
{
    std::unique_ptr<Store> store;
    if constexpr(std::is_same_v<Store, SqliteCatalogStore>)
        store = std::make_unique<Store>(file.string());
    else
        store = std::make_unique<Store>();
    EXPECT_EQ(store->open(), CL_SUCCESS);
    EXPECT_EQ(store->insertChronicle(projectId, project), CL_SUCCESS);
    return store;
}

TYPED_TEST(TaskClaimStore, NewCatalogStartsAtTheMicrosecondsNow)
{
    auto const before = unixMicroseconds();
    auto store = newStore<TypeParam>(this->file.dir / "new.sqlite");
    auto const after = unixMicroseconds();
    auto claimed = store->claimTask(request(), now);
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    EXPECT_GE(claimed.claim->number, before);
    EXPECT_LE(claimed.claim->number, after + 1);
}

TYPED_TEST(TaskClaimStore, NewCatalogStartsAboveTheNumbersOfTheOldOne)
{
    // Many claims within a second or so. The old catalog is opened here, so
    // that its counter does not have a head start.
    auto old = newStore<TypeParam>(this->file.dir / "old.sqlite");
    uint64_t last = 0;
    for(int i = 0; i < 300; ++i)
    {
        auto claimed = old->claimTask(request("task " + std::to_string(i)), now);
        ASSERT_EQ(claimed.status, CL_SUCCESS);
        last = claimed.claim->number;
    }
    // In memory 300 claims can take less than 300 microseconds.
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    auto fresh = newStore<TypeParam>(this->file.dir / "new.sqlite");
    auto claimed = fresh->claimTask(request("task 299", "second"), now);
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    EXPECT_GT(claimed.claim->number, last);
}

TYPED_TEST(TaskClaimStore, NumbersRiseAndAreNotReused)
{
    auto& store = *this->store;
    auto first = store.claimTask(request(), now);
    auto second = store.claimTask(request("another"), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_EQ(second.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    ASSERT_TRUE(second.claim);
    EXPECT_GT(second.claim->number, first.claim->number);
    auto const otherId = catalogChronicleIdOf("other");
    ASSERT_EQ(store.insertChronicle(otherId, "other"), CL_SUCCESS);
    auto elsewhere = request();
    elsewhere.chronicle = "other";
    auto third = store.claimTask(elsewhere, now);
    ASSERT_TRUE(third.claim);
    EXPECT_GT(third.claim->number, second.claim->number);
    ASSERT_EQ(store.deleteChronicle(projectId), CL_SUCCESS);
    ASSERT_EQ(store.insertChronicle(projectId, project), CL_SUCCESS);
    auto fourth = store.claimTask(request(), now);
    ASSERT_TRUE(fourth.claim);
    EXPECT_GT(fourth.claim->number, third.claim->number);
    EXPECT_FALSE(fourth.previous);
}

TYPED_TEST(TaskClaimStore, RefusalsChangeNothing)
{
    auto& store = *this->store;
    auto first = store.claimTask(request(), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    auto secondReq = request(task, "second");
    secondReq.after = first.claim->number;
    auto second = store.takeOverTask(secondReq, now);
    ASSERT_EQ(second.status, CL_SUCCESS);
    ASSERT_TRUE(second.claim);
    auto const old = first.claim->number;
    auto const current = second.claim->number;
    auto const history = query(task);
    auto noChange = [&](int error, auto attempt, uint64_t at = now)
    {
        auto before = store.listTaskClaims(history, at);
        EXPECT_EQ(attempt().status, error);
        auto after = store.listTaskClaims(history, at);
        EXPECT_EQ(before.status, CL_SUCCESS);
        EXPECT_EQ(after.status, CL_SUCCESS);
        ASSERT_EQ(before.claims.size(), after.claims.size());
        for(std::size_t i = 0; i < before.claims.size(); ++i)
            EXPECT_EQ(fields(before.claims[i]), fields(after.claims[i]));
    };

    auto third = request(task, "third");
    third.after = old;
    noChange(CL_ERR_TASK_CLAIM_HELD, [&] { return store.claimTask(third, now); });
    noChange(CL_ERR_TASK_CLAIM_LOST, [&] { return store.takeOverTask(third, now); });
    noChange(CL_ERR_TASK_CLAIM_LOST, [&] { return store.extendTaskClaim(project, task, old, 5, {}, now); });
    noChange(CL_ERR_TASK_CLAIM_LOST,
             [&] { return store.finishTaskClaim(project, task, old, State::Done, {}, {}, now); });
    noChange(CL_ERR_TASK_CLAIM_LOST, [&] { return store.releaseTaskClaim(project, task, old, now); });
    noChange(CL_ERR_NOT_EXIST, [&] { return store.releaseTaskClaim(project, task, current + 1, now); });
    noChange(CL_ERR_NOT_EXIST, [&] { return store.releaseTaskClaim(project, "other task", old, now); });
    noChange(
            CL_ERR_TASK_CLAIM_LOST,
            [&] { return store.takeOverTask(secondReq, second.claim->until); },
            second.claim->until);
    noChange(
            CL_ERR_TASK_CLAIM_LOST,
            [&] { return store.claimTask(secondReq, second.claim->until); },
            second.claim->until);
    ASSERT_EQ(store.releaseTaskClaim(project, task, current, now).status, CL_SUCCESS);
    noChange(CL_ERR_TASK_CLAIM_LOST, [&] { return store.claimTask(secondReq, now); });
    noChange(CL_ERR_TASK_CLAIM_LOST, [&] { return store.takeOverTask(secondReq, now); });

    auto thirdReply = store.claimTask(third, now);
    ASSERT_TRUE(thirdReply.claim);
    auto const thirdNumber = thirdReply.claim->number;
    ASSERT_EQ(store.finishTaskClaim(project, task, thirdNumber, State::Done, {}, {}, now).status, CL_SUCCESS);
    noChange(CL_ERR_TASK_DONE, [&] { return store.claimTask(secondReq, now); });
    noChange(CL_ERR_TASK_DONE, [&] { return store.extendTaskClaim(project, task, thirdNumber, 5, {}, now); });
    noChange(CL_ERR_TASK_DONE, [&] { return store.releaseTaskClaim(project, task, thirdNumber, now); });
    ASSERT_EQ(store.finishTaskClaim(project, task, thirdNumber, State::Failed, {}, {}, now).status, CL_SUCCESS);
    noChange(CL_ERR_TASK_FAILED_BEFORE, [&] { return store.claimTask(secondReq, now); });
    noChange(CL_ERR_TASK_FAILED_BEFORE, [&] { return store.extendTaskClaim(project, task, thirdNumber, 5, {}, now); });
    noChange(CL_ERR_TASK_FAILED_BEFORE, [&] { return store.releaseTaskClaim(project, task, thirdNumber, now); });
}

TYPED_TEST(TaskClaimStore, LowerNumberFromAnotherTaskIsUnknown)
{
    auto& store = *this->store;
    auto another = store.claimTask(request("another task"), now);
    ASSERT_EQ(another.status, CL_SUCCESS);
    ASSERT_TRUE(another.claim);

    auto req = request();
    req.chronicle = "another chronicle";
    ASSERT_EQ(store.insertChronicle(catalogChronicleIdOf(req.chronicle), req.chronicle), CL_SUCCESS);
    auto elsewhere = store.claimTask(req, now);
    ASSERT_EQ(elsewhere.status, CL_SUCCESS);
    ASSERT_TRUE(elsewhere.claim);

    auto current = store.claimTask(request(), now);
    ASSERT_EQ(current.status, CL_SUCCESS);
    ASSERT_TRUE(current.claim);
    for(auto const number: {another.claim->number, elsewhere.claim->number})
    {
        ASSERT_LT(number, current.claim->number);
        auto reply = store.extendTaskClaim(project, task, number, 8, "wrong task", now);
        EXPECT_EQ(reply.status, CL_ERR_NOT_EXIST);
        ASSERT_TRUE(reply.claim);
        EXPECT_EQ(fields(*reply.claim), fields(*current.claim));
    }
}

TYPED_TEST(TaskClaimStore, PreviouslyUsedRequestCannotCreateAnotherNumber)
{
    auto& store = *this->store;
    for(std::string const ending: {"released", "expired", "done", "failed"})
    {
        SCOPED_TRACE(ending);
        auto original = request(ending);
        auto first = store.claimTask(original, now);
        ASSERT_EQ(first.status, CL_SUCCESS);
        ASSERT_TRUE(first.claim);
        auto next = request(ending, "second");
        next.after = first.claim->number;
        auto second = store.takeOverTask(next, now);
        ASSERT_EQ(second.status, CL_SUCCESS);
        ASSERT_TRUE(second.claim);
        auto const latest = second.claim->number;
        auto at = now;
        if(ending == "released")
        {
            ASSERT_EQ(store.releaseTaskClaim(project, ending, latest, now).status, CL_SUCCESS);
        }
        if(ending == "expired")
            at = second.claim->until;
        auto const finished = ending == "done" || ending == "failed";
        if(finished)
        {
            auto const outcome = ending == "done" ? State::Done : State::Failed;
            auto const withoutAfter = outcome == State::Done ? CL_ERR_TASK_DONE : CL_ERR_TASK_FAILED_BEFORE;
            ASSERT_EQ(store.finishTaskClaim(project, ending, latest, outcome, {}, {}, now).status, CL_SUCCESS);
            EXPECT_EQ(store.claimTask(original, now).status, withoutAfter);
            original.after = latest;
        }
        auto replay = store.claimTask(original, at);
        EXPECT_EQ(replay.status, CL_ERR_TASK_CLAIM_LOST);
        ASSERT_TRUE(replay.claim);
        EXPECT_EQ(replay.claim->number, latest);
        EXPECT_FALSE(replay.previous);
        original.after = latest;
        EXPECT_EQ(store.takeOverTask(original, at).status, CL_ERR_TASK_CLAIM_LOST);
        if(finished)
        {
            next.after = latest;
            EXPECT_EQ(store.claimTask(next, at).status, CL_ERR_TASK_CLAIM_LOST);
        }
        auto all = store.listTaskClaims(query(ending), at);
        EXPECT_EQ(all.claims.size(), 2u);
        EXPECT_EQ(store.claimTask(request("different/" + ending), at).status, CL_SUCCESS);
    }
}

TYPED_TEST(TaskClaimStore, LiveRepeatReturnsTheSamePreviousClaim)
{
    auto& store = *this->store;
    for(std::string const prior: {"first", "expired", "released", "done", "takeover"})
    {
        SCOPED_TRACE(prior);
        auto req = request(prior, "new");
        bool const takeover = prior == "takeover";
        auto at = now;
        std::optional<TaskClaim> preceding;
        if(prior != "first")
        {
            auto older = store.claimTask(request(prior, "older"), now);
            ASSERT_EQ(older.status, CL_SUCCESS);
            ASSERT_TRUE(older.claim);
            ASSERT_EQ(store.releaseTaskClaim(project, prior, older.claim->number, now).status, CL_SUCCESS);

            auto old = store.claimTask(request(prior, "preceding"), now);
            ASSERT_EQ(old.status, CL_SUCCESS);
            ASSERT_TRUE(old.claim);
            preceding = *old.claim;
            if(prior == "expired")
            {
                at = preceding->until;
                preceding->state = State::Expired;
            }
            if(prior == "released")
            {
                ASSERT_EQ(store.releaseTaskClaim(project, prior, preceding->number, now).status, CL_SUCCESS);
                preceding->state = State::Released;
            }
            if(prior == "done")
            {
                EventId const result{project, "results", 123, 456, 789};
                auto done =
                        store.finishTaskClaim(project, prior, preceding->number, State::Done, result, "done note", now);
                ASSERT_EQ(done.status, CL_SUCCESS);
                ASSERT_TRUE(done.claim);
                preceding = *done.claim;
            }
            if(prior == "done" || takeover)
                req.after = preceding->number;
            if(takeover)
                preceding->state = State::Replaced;
        }

        // Another task takes the catalog number just before the request under test.
        ASSERT_EQ(store.claimTask(request(prior + "/other"), at).status, CL_SUCCESS);
        auto send = [&](uint64_t time)
        { return takeover ? store.takeOverTask(req, time) : store.claimTask(req, time); };
        auto first = send(at);
        ASSERT_EQ(first.status, CL_SUCCESS);
        ASSERT_TRUE(first.claim);
        ASSERT_EQ(first.previous.has_value(), preceding.has_value());
        if(preceding)
        {
            EXPECT_EQ(fields(*first.previous), fields(*preceding));
        }
        auto repeat = send(at + 1);
        EXPECT_EQ(repeat.now, at + 1);
        expectSameReply(first, repeat);

        if constexpr(std::is_same_v<TypeParam, SqliteCatalogStore>)
        {
            store.close();
            ASSERT_EQ(store.open(), CL_SUCCESS);
            auto reopened = send(at + 2);
            EXPECT_EQ(reopened.now, at + 2);
            expectSameReply(first, reopened);
        }

        auto expired = send(first.claim->until);
        EXPECT_EQ(expired.status, CL_ERR_TASK_CLAIM_LOST);
        EXPECT_FALSE(expired.previous);
    }
}

TYPED_TEST(TaskClaimStore, ChronicleMissingOrPending)
{
    auto& store = *this->store;
    auto missing = request();
    missing.chronicle = "missing";
    auto missingQuery = query();
    missingQuery.chronicle = "missing";
    EXPECT_EQ(store.claimTask(missing, now).status, CL_ERR_NOT_EXIST);
    EXPECT_EQ(store.takeOverTask(missing, now).status, CL_ERR_NOT_EXIST);
    EXPECT_EQ(store.extendTaskClaim("missing", task, 1, 5, {}, now).status, CL_ERR_NOT_EXIST);
    EXPECT_EQ(store.finishTaskClaim("missing", task, 1, State::Failed, {}, {}, now).status, CL_ERR_NOT_EXIST);
    EXPECT_EQ(store.releaseTaskClaim("missing", task, 1, now).status, CL_ERR_NOT_EXIST);
    EXPECT_EQ(store.listTaskClaims(missingQuery, now).status, CL_ERR_NOT_EXIST);

    auto const sid = storyIdOf(project, "story");
    ASSERT_EQ(store.insertStory(sid, projectId, project, "story"), CL_SUCCESS);
    ASSERT_EQ(store.insertRecordingGroup(1), CL_SUCCESS);
    auto first = store.claimTask(request(), now);
    auto second = store.claimTask(request("other task"), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_EQ(second.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    ASSERT_TRUE(second.claim);
    std::array<uint64_t, 2> releaseNumbers;
    for(unsigned i = 0; i < releaseNumbers.size(); ++i)
    {
        auto reply = store.claimTask(request("release/" + std::to_string(i)), now);
        ASSERT_EQ(reply.status, CL_SUCCESS);
        ASSERT_TRUE(reply.claim);
        releaseNumbers[i] = reply.claim->number;
    }
    ASSERT_EQ(store.destroyChroniclePending(projectId, {1}), CL_SUCCESS);
    for(bool confirmed: {false, true})
    {
        if(confirmed)
        {
            ASSERT_TRUE(store.setChronicleDestroyConfirmed(projectId).hasPendingRows);
        }
        auto req = request(task, "takeover");
        req.after = first.claim->number;
        EXPECT_EQ(store.claimTask(request(), now).status, CL_ERR_DESTROY_PENDING);
        EXPECT_EQ(store.takeOverTask(req, now).status, CL_ERR_DESTROY_PENDING);
        EXPECT_EQ(store.extendTaskClaim(project, task, first.claim->number, 10, {}, now).status, CL_SUCCESS);
        EXPECT_EQ(store.finishTaskClaim(project, "other task", second.claim->number, State::Done, {}, {}, now).status,
                  CL_SUCCESS);
        auto listed = store.listTaskClaims(query(), now);
        EXPECT_EQ(listed.status, CL_SUCCESS);
        EXPECT_EQ(listed.claims.size(), 4u);
        auto const name = confirmed ? "release/1" : "release/0";
        EXPECT_EQ(store.releaseTaskClaim(project, name, releaseNumbers[confirmed], now).status, CL_SUCCESS);
    }
}

TYPED_TEST(TaskClaimStore, ClaimsGoWithTheirChronicle)
{
    auto& store = *this->store;
    std::string const other = "another chronicle";
    ASSERT_EQ(store.insertChronicle(catalogChronicleIdOf(other), other), CL_SUCCESS);
    auto otherRequest = request();
    otherRequest.chronicle = other;
    auto otherFirst = store.claimTask(otherRequest, now);
    ASSERT_EQ(otherFirst.status, CL_SUCCESS);
    ASSERT_TRUE(otherFirst.claim);
    otherRequest.request_id = "second";
    otherRequest.after = otherFirst.claim->number;
    ASSERT_EQ(store.takeOverTask(otherRequest, now).status, CL_SUCCESS);
    auto otherQuery = query(task);
    otherQuery.chronicle = other;
    auto const before = store.listTaskClaims(otherQuery, now);
    ASSERT_EQ(before.status, CL_SUCCESS);
    ASSERT_EQ(before.claims.size(), 2u);

    auto const sid = storyIdOf(project, "story");
    for(int path = 0; path != 3; ++path)
    {
        SCOPED_TRACE(path);
        auto first = store.claimTask(request(), now);
        auto req = request(task, "takeover");
        ASSERT_TRUE(first.claim);
        req.after = first.claim->number;
        auto second = store.takeOverTask(req, now);
        ASSERT_EQ(second.status, CL_SUCCESS);
        ASSERT_TRUE(second.claim);
        ASSERT_EQ(store.insertStory(sid, projectId, project, "story"), CL_SUCCESS);
        if(path == 0)
            ASSERT_EQ(store.deleteChronicle(projectId), CL_SUCCESS);
        else
        {
            ASSERT_EQ(store.insertRecordingGroup(1), CL_SUCCESS);
            ASSERT_EQ(store.destroyChroniclePending(projectId, {1}), CL_SUCCESS);
            ASSERT_TRUE(store.setChronicleDestroyConfirmed(projectId).hasPendingRows);
            if(path == 1)
            {
                PendingDestroyDeleted deleted;
                ASSERT_EQ(store.deletePendingDestroy(sid, 1, &deleted), CL_SUCCESS);
                EXPECT_EQ(deleted, PendingDestroyDeleted::StoryAndChronicle);
            }
            else
                ASSERT_EQ(store.forgetRecordingGroup(1), CL_SUCCESS);
        }
        EXPECT_EQ(store.listTaskClaims(query(task), now).status, CL_ERR_NOT_EXIST);
        auto const after = store.listTaskClaims(otherQuery, now);
        ASSERT_EQ(after.status, CL_SUCCESS);
        ASSERT_EQ(after.claims.size(), before.claims.size());
        for(std::size_t i = 0; i < after.claims.size(); ++i)
            EXPECT_EQ(fields(after.claims[i]), fields(before.claims[i]));
        ASSERT_EQ(store.insertChronicle(projectId, project), CL_SUCCESS);
        EXPECT_TRUE(store.listTaskClaims(query(task), now).claims.empty());
        EXPECT_EQ(store.releaseTaskClaim(project, task, second.claim->number, now).status, CL_ERR_NOT_EXIST);
    }
}

TYPED_TEST(TaskClaimStore, ListPrefixIsBytes)
{
    auto& store = *this->store;
    std::string const nul("a\0b", 3);
    std::string const moreNul("a\0b/c", 5);
    std::string const otherNul("a\0c", 3);
    std::string const nulPrefix("a\0", 2);
    std::vector<std::string> names{"a%2Fb", "a_b", "aXb", "a", "b", nul, moreNul, otherNul, "ä", "é"};
    for(unsigned i = 0; i < 250; ++i) names.push_back("order/" + std::to_string(i));
    for(auto const& name: names) ASSERT_EQ(store.claimTask(request(name), now).status, CL_SUCCESS);
    auto prefix = query();
    for(std::string const marker: {"a%", "a_"})
    {
        prefix.prefix = marker;
        auto reply = store.listTaskClaims(prefix, now);
        ASSERT_EQ(reply.claims.size(), 1u);
        EXPECT_EQ(reply.claims.front().task, marker == "a%" ? "a%2Fb" : "a_b");
    }
    prefix.prefix = nulPrefix;
    auto withNul = store.listTaskClaims(prefix, now);
    ASSERT_EQ(withNul.claims.size(), 3u);
    EXPECT_EQ(withNul.claims[0].task, nul);
    EXPECT_EQ(withNul.claims[1].task, moreNul);
    EXPECT_EQ(withNul.claims[2].task, otherNul);
    prefix.prefix = nul;
    auto afterNulByte = store.listTaskClaims(prefix, now);
    ASSERT_EQ(afterNulByte.claims.size(), 2u);
    EXPECT_EQ(afterNulByte.claims[0].task, nul);
    EXPECT_EQ(afterNulByte.claims[1].task, moreNul);
    prefix.after = nul;
    prefix.limit = 1;
    auto afterNul = store.listTaskClaims(prefix, now);
    ASSERT_EQ(afterNul.claims.size(), 1u);
    EXPECT_EQ(afterNul.claims.front().task, moreNul);
    EXPECT_FALSE(afterNul.more);
    auto exact = store.listTaskClaims(query(nul), now);
    ASSERT_EQ(exact.claims.size(), 1u);
    EXPECT_EQ(exact.claims[0].task, nul);
    EXPECT_EQ(store.extendTaskClaim(project, nul, exact.claims[0].number, 1, {}, now).status, CL_SUCCESS);
    EXPECT_EQ(store.extendTaskClaim(project, "a", exact.claims[0].number, 1, {}, now).status, CL_ERR_NOT_EXIST);

    std::sort(names.begin(), names.end());
    auto page = query();
    page.limit = 13;
    std::vector<std::string> seen;
    while(seen.size() < names.size())
    {
        auto answer = store.listTaskClaims(page, now);
        ASSERT_EQ(answer.status, CL_SUCCESS);
        ASSERT_EQ(answer.claims.size(), std::min<std::size_t>(page.limit, names.size() - seen.size()));
        for(auto const& row: answer.claims) seen.push_back(row.task);
        EXPECT_EQ(answer.more, seen.size() < names.size());
        page.after = seen.back();
    }
    EXPECT_EQ(seen, names);
}

TYPED_TEST(TaskClaimStore, ListShowsExpiredAndExactHistory)
{
    auto& store = *this->store;
    auto first = store.claimTask(request(), now);
    ASSERT_TRUE(first.claim);
    auto const expires = first.claim->until;
    for(bool exact: {false, true})
    {
        auto q = exact ? query(task) : query();
        q.states = {State::Held};
        EXPECT_TRUE(store.listTaskClaims(q, expires).claims.empty());
        ASSERT_EQ(store.listTaskClaims(q, expires - 1).claims.size(), 1u);
        q.states = {State::Expired};
        auto timeOver = store.listTaskClaims(q, expires);
        ASSERT_EQ(timeOver.claims.size(), 1u);
        EXPECT_EQ(timeOver.claims.front().state, State::Expired);
    }

    auto second = store.claimTask(request(task, "second"), expires);
    ASSERT_EQ(second.status, CL_SUCCESS);
    ASSERT_TRUE(second.previous);
    EXPECT_EQ(second.previous->state, State::Expired);
    ASSERT_TRUE(second.claim);
    EventId const result{std::string("c\0a", 3), "story", std::numeric_limits<uint64_t>::max(), 123, 456};
    auto finished =
            store.finishTaskClaim(project, task, second.claim->number, State::Done, result, "done note", expires);
    ASSERT_EQ(finished.status, CL_SUCCESS);
    auto thirdReq = request(task, "third");
    thirdReq.after = second.claim->number;
    auto third = store.claimTask(thirdReq, expires);
    ASSERT_EQ(third.status, CL_SUCCESS);
    ASSERT_TRUE(third.claim);
    ASSERT_TRUE(third.previous);
    EXPECT_EQ(third.previous->result, result);
    EXPECT_EQ(third.previous->note, "done note");

    auto q = query(task);
    q.limit = 2;
    auto firstPage = store.listTaskClaims(q, expires);
    ASSERT_EQ(firstPage.claims.size(), 2u);
    EXPECT_TRUE(firstPage.more);
    EXPECT_EQ(firstPage.claims[0].number, third.claim->number);
    EXPECT_EQ(firstPage.claims[1].number, second.claim->number);
    EXPECT_EQ(firstPage.claims[1].result, result);
    q.states = {State::Expired, State::Done};
    auto past = store.listTaskClaims(q, expires);
    ASSERT_EQ(past.claims.size(), 2u);
    EXPECT_EQ(past.claims[0].number, second.claim->number);
    EXPECT_EQ(past.claims[1].number, first.claim->number);
    EXPECT_FALSE(past.more);
    EXPECT_EQ(past.claims[1].state, State::Expired);
}

TYPED_TEST(TaskClaimStore, ExtensionStoresUntilAndNote)
{
    auto& store = *this->store;
    auto first = store.claimTask(request(), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    auto const number = first.claim->number;
    auto extended = store.extendTaskClaim(project, task, number, 8, "job 543", now + 1);
    ASSERT_EQ(extended.status, CL_SUCCESS);
    ASSERT_TRUE(extended.claim);
    EXPECT_EQ(extended.claim->until, now + 8'000'000'001);
    EXPECT_EQ(extended.claim->note, "job 543");

    auto shorter = store.extendTaskClaim(project, task, number, 1, {}, now + 2);
    ASSERT_EQ(shorter.status, CL_SUCCESS);
    ASSERT_TRUE(shorter.claim);
    EXPECT_EQ(fields(*shorter.claim), fields(*extended.claim));
    if constexpr(std::is_same_v<TypeParam, SqliteCatalogStore>)
    {
        store.close();
        ASSERT_EQ(store.open(), CL_SUCCESS);
    }
    auto const listed = store.listTaskClaims(query(task), now + 2);
    ASSERT_EQ(listed.status, CL_SUCCESS);
    ASSERT_EQ(listed.claims.size(), 1u);
    EXPECT_EQ(fields(listed.claims.front()), fields(*extended.claim));
}

TYPED_TEST(TaskClaimStore, InvalidInputDoesNotWrite)
{
    auto& store = *this->store;
    auto wrong = request();
    wrong.seconds = 0;
    EXPECT_EQ(store.claimTask(wrong, now).status, CL_ERR_INVALID_ARG);
    wrong.seconds = std::numeric_limits<uint64_t>::max();
    EXPECT_EQ(store.takeOverTask(wrong, now).status, CL_ERR_INVALID_ARG);
    wrong.seconds = 5;
    wrong.request_id.clear();
    EXPECT_EQ(store.claimTask(wrong, now).status, CL_ERR_INVALID_ARG);
    wrong = request(std::string(1025, 'a'));
    EXPECT_EQ(store.claimTask(wrong, now).status, CL_ERR_INVALID_ARG);
    wrong = request();
    wrong.note.assign(257, 'c');
    EXPECT_EQ(store.claimTask(wrong, now).status, CL_ERR_INVALID_ARG);
    auto q = query();
    q.limit = 1001;
    EXPECT_EQ(store.listTaskClaims(q, now).status, CL_ERR_INVALID_ARG);
    EXPECT_TRUE(store.listTaskClaims(query(), now).claims.empty());

    auto first = store.claimTask(request(), now);
    ASSERT_TRUE(first.claim);
    auto const number = first.claim->number;
    EXPECT_EQ(store.extendTaskClaim(project, task, number, 0, {}, now).status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.extendTaskClaim(project, task, number, 1, {}, std::numeric_limits<int64_t>::max()).status,
              CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.finishTaskClaim(project, task, number, State::Held, {}, {}, now).status, CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.finishTaskClaim(project, task, number, State::Done, {}, wrong.note, now).status,
              CL_ERR_INVALID_ARG);
    EXPECT_EQ(store.releaseTaskClaim(project, "", number, now).status, CL_ERR_INVALID_ARG);
    auto after = store.listTaskClaims(query(task), now);
    ASSERT_EQ(after.claims.size(), 1u);
    EXPECT_EQ(fields(after.claims.front()), fields(*first.claim));
}

class Barrier
{
public:
    explicit Barrier(unsigned size)
        : size_(size)
    {}

    void arrive()
    {
        std::unique_lock<std::mutex> guard(mutex_);
        auto const generation = generation_;
        if(++arrived_ == size_)
        {
            arrived_ = 0;
            ++generation_;
            ready_.notify_all();
        }
        else
            ready_.wait(guard, [&] { return generation_ != generation; });
    }

private:
    unsigned size_;
    unsigned generation_ = 0;
    unsigned arrived_ = 0;
    std::mutex mutex_;
    std::condition_variable ready_;
};

TYPED_TEST(TaskClaimStore, ClaimTakeoverAndRedoHaveOneWinner)
{
    auto& store = *this->store;
    constexpr unsigned workers = 32;
    constexpr unsigned rounds = 202;
    Barrier gate(workers + 1);
    uint64_t expected = 0;
    std::array<TaskClaimReply, workers> replies;
    std::vector<std::thread> threads;
    for(unsigned i = 0; i < workers; ++i)
    {
        threads.emplace_back(
                [&, i]
                {
                    for(unsigned round = 0; round < rounds; ++round)
                    {
                        auto req = request(task, std::to_string(round) + "/" + std::to_string(i));
                        gate.arrive();
                        req.after = expected;
                        replies[i] = round == 200 ? store.takeOverTask(req, now) : store.claimTask(req, now);
                        gate.arrive();
                    }
                });
    }
    uint64_t last = 0;
    for(unsigned round = 0; round < rounds; ++round)
    {
        SCOPED_TRACE(round);
        expected = round >= 200 ? last : 0;
        gate.arrive();
        gate.arrive();
        unsigned winners = 0;
        for(auto const& reply: replies)
        {
            if(reply.status == CL_SUCCESS)
            {
                ++winners;
                EXPECT_TRUE(reply.claim);
                if(reply.claim)
                {
                    EXPECT_GT(reply.claim->number, last);
                    last = reply.claim->number;
                }
            }
            else
                EXPECT_EQ(reply.status, round == 200 ? CL_ERR_TASK_CLAIM_LOST : CL_ERR_TASK_CLAIM_HELD);
        }
        EXPECT_EQ(winners, 1u);
        if(round < 199)
        {
            EXPECT_EQ(store.releaseTaskClaim(project, task, last, now).status, CL_SUCCESS);
        }
        if(round == 200)
        {
            EXPECT_EQ(store.finishTaskClaim(project, task, last, State::Done, {}, {}, now).status, CL_SUCCESS);
        }
    }
    for(auto& thread: threads) thread.join();
    auto history = query(task);
    history.limit = rounds + 1;
    auto all = store.listTaskClaims(history, now);
    EXPECT_EQ(all.claims.size(), rounds);
    EXPECT_FALSE(all.more);
}

class SqliteTaskClaimStore: public TaskClaimStore<SqliteCatalogStore>
{
protected:
    void checkRepairedSequence(std::string const& alterCounter)
    {
        auto first = store->claimTask(request(), now);
        ASSERT_EQ(first.status, CL_SUCCESS);
        ASSERT_TRUE(first.claim);
        auto const saved = first.claim->number + 100'000;
        store->close();
        {
            auto db = connect(file.path());
            sql(db, "UPDATE task_claims SET number=" + std::to_string(saved) + ";" + alterCounter);
        }
        ASSERT_EQ(store->open(), CL_SUCCESS);
        auto const restored = store->listTaskClaims(query(task), now);
        ASSERT_EQ(restored.claims.size(), 1u);
        ASSERT_EQ(restored.claims.front().number, saved);
        ASSERT_EQ(store->deleteChronicle(projectId), CL_SUCCESS);
        ASSERT_EQ(store->insertChronicle(projectId, project), CL_SUCCESS);
        auto next = store->claimTask(request(), now);
        ASSERT_EQ(next.status, CL_SUCCESS);
        ASSERT_TRUE(next.claim);
        EXPECT_GT(next.claim->number, saved);
    }
};

TEST_F(SqliteTaskClaimStore, RestoresMissingCounterBeforeChronicleDeletion)
{
    checkRepairedSequence("DELETE FROM sqlite_sequence WHERE name='task_claims';");
}

TEST_F(SqliteTaskClaimStore, RaisesLowCounterBeforeChronicleDeletion)
{
    checkRepairedSequence("UPDATE sqlite_sequence SET seq=1 WHERE name='task_claims';");
}

TEST_F(SqliteTaskClaimStore, RestoresNullCounterBeforeChronicleDeletion)
{
    checkRepairedSequence("UPDATE sqlite_sequence SET seq=NULL WHERE name='task_claims';");
}

TEST_F(SqliteTaskClaimStore, SurvivesReopenAndRepliesOwnTheirRows)
{
    auto original = store->claimTask(request(), now);
    ASSERT_EQ(original.status, CL_SUCCESS);
    ASSERT_TRUE(original.claim);
    auto const until = original.claim->until;
    auto list = store->listTaskClaims(query(task), now);
    ASSERT_EQ(list.claims.size(), 1u);

    std::array<TaskClaimList, 2> reads;
    Barrier gate(3);
    std::thread readerOne(
            [&]
            {
                gate.arrive();
                reads[0] = store->listTaskClaims(query(task), now);
            });
    std::thread readerTwo(
            [&]
            {
                gate.arrive();
                reads[1] = store->listTaskClaims(query(task), now);
            });
    gate.arrive();
    store->close();
    readerOne.join();
    readerTwo.join();
    for(auto const& read: reads)
    {
        if(read.status == CL_SUCCESS)
        {
            ASSERT_EQ(read.claims.size(), 1u);
            EXPECT_EQ(fields(read.claims[0]), fields(*original.claim));
        }
        else
            EXPECT_EQ(read.status, CL_ERR_UNKNOWN);
    }
    EXPECT_EQ(fields(list.claims[0]), fields(*original.claim));
    EXPECT_EQ(store->claimTask(request(), now).status, CL_ERR_UNKNOWN);
    ASSERT_EQ(store->open(), CL_SUCCESS);
    auto repeat = request();
    repeat.seconds = 100;
    repeat.note = "later";
    auto reply = store->claimTask(repeat, now + 1);
    ASSERT_EQ(reply.status, CL_SUCCESS);
    ASSERT_TRUE(reply.claim);
    EXPECT_EQ(fields(*reply.claim), fields(*original.claim));
    EXPECT_FALSE(reply.previous);
    EXPECT_EQ(store->claimTask(request(task, "another"), now + 1).status, CL_ERR_TASK_CLAIM_HELD);
    EXPECT_EQ(store->claimTask(repeat, until).status, CL_ERR_TASK_CLAIM_LOST);
    auto takeover = request(task, "another");
    auto replacement = store->claimTask(takeover, until);
    ASSERT_EQ(replacement.status, CL_SUCCESS);
    ASSERT_TRUE(replacement.previous);
    EXPECT_EQ(replacement.previous->state, State::Expired);
    EXPECT_EQ(replacement.previous->until, until);
    EXPECT_EQ(original.claim->state, State::Held);
}

thread_local int progressCalls = 0;
thread_local int commitCalls = 0;

int countProgress(void*)
{
    ++progressCalls;
    return 0;
}

int countCommits(unsigned, void*, void* statement, void*)
{
    auto const* sql = sqlite3_sql(static_cast<sqlite3_stmt*>(statement));
    if(sql && std::string_view(sql) == "COMMIT")
        ++commitCalls;
    return 0;
}

int enableMeasurements(sqlite3* db, char**, sqlite3_api_routines const*)
{
    sqlite3_progress_handler(db, 1000, countProgress, nullptr);
    return sqlite3_trace_v2(db, SQLITE_TRACE_STMT, countCommits, nullptr);
}

int openWithMeasurements(SqliteCatalogStore& store)
{
    auto const extension = reinterpret_cast<void (*)()>(enableMeasurements);
    auto const registered = sqlite3_auto_extension(extension);
    EXPECT_EQ(registered, SQLITE_OK);
    if(registered != SQLITE_OK)
        return CL_ERR_UNKNOWN;
    auto const status = store.open();
    sqlite3_cancel_auto_extension(extension);
    return status;
}

TEST_F(SqliteTaskClaimStore, RefusalsAndNoOpCallsDoNotCommit)
{
    auto first = store->claimTask(request(), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    auto take = request(task, "second");
    take.after = first.claim->number;
    auto second = store->takeOverTask(take, now);
    ASSERT_EQ(second.status, CL_SUCCESS);
    ASSERT_TRUE(second.claim);

    store->close();
    ASSERT_EQ(openWithMeasurements(*store), CL_SUCCESS);
    commitCalls = 0;
    auto const old = first.claim->number;
    auto const current = second.claim->number;
    auto next = request(task, "next");
    next.after = old;
    EXPECT_EQ(store->claimTask(next, now).status, CL_ERR_TASK_CLAIM_HELD);
    EXPECT_EQ(store->takeOverTask(next, now).status, CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(store->extendTaskClaim(project, task, old, 10, {}, now).status, CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(store->finishTaskClaim(project, task, old, State::Done, {}, {}, now).status, CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(store->releaseTaskClaim(project, task, old, now).status, CL_ERR_TASK_CLAIM_LOST);
    expectSameReply(second, store->claimTask(take, now));
    expectSameReply(second, store->takeOverTask(take, now));
    EXPECT_EQ(commitCalls, 0);

    EXPECT_EQ(store->releaseTaskClaim(project, task, current, now).status, CL_SUCCESS);
    EXPECT_EQ(commitCalls, 1);
    EXPECT_EQ(store->releaseTaskClaim(project, task, current, now).status, CL_SUCCESS);
    EXPECT_EQ(store->claimTask(take, now).status, CL_ERR_TASK_CLAIM_LOST);
    EXPECT_EQ(commitCalls, 1);
}

TEST_F(SqliteTaskClaimStore, FailedCommitClaimsNothing)
{
    auto first = store->claimTask(request(), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    store->close();
    {
        auto db = connect(file.path());
        // The trigger's insert succeeds. The missing parent is checked by COMMIT.
        sql(db,
            "CREATE TABLE test_parent(id INTEGER PRIMARY KEY);"
            "CREATE TABLE test_child(id INTEGER REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);"
            "CREATE TRIGGER fail_claim_commit AFTER INSERT ON task_claims "
            "WHEN NEW.request_id = 'fail' BEGIN INSERT INTO test_child VALUES(1); END;");
        sql(db, "PRAGMA foreign_keys=ON; BEGIN; INSERT INTO test_child VALUES(1);");
        ASSERT_EQ(sqlite3_extended_result_codes(db.get(), 1), SQLITE_OK);
        EXPECT_EQ(sqlite3_exec(db.get(), "COMMIT", nullptr, nullptr, nullptr), SQLITE_CONSTRAINT_FOREIGNKEY);
        sql(db, "ROLLBACK;");
    }
    ASSERT_EQ(openWithMeasurements(*store), CL_SUCCESS);
    commitCalls = 0;
    auto take = request(task, "fail");
    take.after = first.claim->number;
    auto failure = store->takeOverTask(take, now);
    EXPECT_EQ(failure.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(commitCalls, 1);
    EXPECT_EQ(failure.request_id, "fail");
    EXPECT_FALSE(failure.claim);
    EXPECT_FALSE(failure.previous);
    auto unchanged = store->listTaskClaims(query(task), now);
    ASSERT_EQ(unchanged.claims.size(), 1u);
    EXPECT_EQ(fields(unchanged.claims.front()), fields(*first.claim));
    take.request_id = "works";
    auto next = store->takeOverTask(take, now);
    ASSERT_EQ(next.status, CL_SUCCESS);
    ASSERT_TRUE(next.claim);
    EXPECT_EQ(next.claim->number, first.claim->number + 1);
    store->close();
    ASSERT_EQ(store->open(), CL_SUCCESS);
    auto rows = store->listTaskClaims(query(task), now);
    ASSERT_EQ(rows.claims.size(), 2u);
    EXPECT_EQ(rows.claims.front().number, next.claim->number);
    EXPECT_EQ(rows.claims.back().state, State::Replaced);
}

TEST_F(SqliteTaskClaimStore, FailedCommitLeavesUpdatesUnchanged)
{
    auto first = store->claimTask(request(), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    store->close();
    {
        auto db = connect(file.path());
        sql(db,
            "CREATE TABLE test_parent(id INTEGER PRIMARY KEY);"
            "CREATE TABLE test_child(id INTEGER REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);"
            "CREATE TRIGGER fail_claim_update_commit AFTER UPDATE ON task_claims "
            "WHEN NEW.note='fail' OR NEW.state<>OLD.state BEGIN INSERT INTO test_child VALUES(1); END;");
    }
    ASSERT_EQ(openWithMeasurements(*store), CL_SUCCESS);

    auto current = *first.claim;
    auto const number = current.number;
    uint64_t seconds = 5;
    auto checkRollback = [&](auto call)
    {
        commitCalls = 0;
        auto const failed = call();
        EXPECT_EQ(failed.status, CL_ERR_UNKNOWN);
        EXPECT_FALSE(failed.claim);
        EXPECT_FALSE(failed.previous);
        EXPECT_EQ(commitCalls, 1);
        auto const unchanged = store->listTaskClaims(query(task), now);
        ASSERT_EQ(unchanged.status, CL_SUCCESS);
        ASSERT_EQ(unchanged.claims.size(), 1u);
        EXPECT_EQ(fields(unchanged.claims.front()), fields(current));

        auto extended = store->extendTaskClaim(project, task, number, ++seconds, "works", now);
        ASSERT_EQ(extended.status, CL_SUCCESS);
        ASSERT_TRUE(extended.claim);
        EXPECT_GT(extended.claim->until, current.until);
        EXPECT_EQ(extended.claim->note, "works");
        EXPECT_EQ(commitCalls, 2);
        current = *extended.claim;
    };

    checkRollback([&] { return store->extendTaskClaim(project, task, number, 20, "fail", now); });
    EventId const result{project, "story", 1, 2, 3};
    checkRollback([&] { return store->finishTaskClaim(project, task, number, State::Done, result, "done", now); });
    checkRollback([&] { return store->releaseTaskClaim(project, task, number, now); });
}

TEST_F(SqliteTaskClaimStore, LogsTaskClaimFailuresWithEscapedNames)
{
    ASSERT_EQ(chrono_monitor::initialize("console", "", LogLevel::err, "TaskClaimStore", 1048576, 1, LogLevel::err), 0);
    std::string name = "task\n\t\\\"é";
    name.push_back('\0');
    name.push_back('\x7f');
    std::string const escaped = R"(task\x0a\x09\\\"\xc3\xa9\x00\x7f)";
    auto first = store->claimTask(request(name), now);
    ASSERT_EQ(first.status, CL_SUCCESS);
    ASSERT_TRUE(first.claim);
    auto const number = first.claim->number;
    store->close();
    {
        auto db = connect(file.path());
        sql(db,
            "CREATE TRIGGER log_claim_insert BEFORE INSERT ON task_claims "
            "WHEN NEW.request_id='fail' BEGIN SELECT RAISE(ABORT,'test insert failure'); END;"
            "CREATE TRIGGER log_claim_update BEFORE UPDATE ON task_claims "
            "WHEN NEW.note='fail' BEGIN SELECT RAISE(ABORT,'test update failure'); END;");
    }
    ASSERT_EQ(store->open(), CL_SUCCESS);

    testing::internal::CaptureStdout();
    auto insert = store->claimTask(request(name + "/new", "fail"), now);
    auto update = store->extendTaskClaim(project, name, number, 10, "fail", now);
    auto const errors = testing::internal::GetCapturedStdout();
    EXPECT_EQ(insert.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(update.status, CL_ERR_UNKNOWN);
    EXPECT_NE(errors.find(escaped + "/new"), std::string::npos);
    EXPECT_NE(errors.find(escaped + "\""), std::string::npos);
    EXPECT_NE(errors.find("test insert failure"), std::string::npos);
    EXPECT_NE(errors.find("test update failure"), std::string::npos);
    EXPECT_EQ(errors.find("task\n"), std::string::npos);
    EXPECT_EQ(std::count(errors.begin(), errors.end(), '\n'), 2);

    store->close();
    {
        auto db = connect(file.path());
        sql(db, "UPDATE task_claims SET state=9 WHERE number=" + std::to_string(number));
    }
    ASSERT_EQ(store->open(), CL_SUCCESS);
    testing::internal::CaptureStdout();
    auto read = store->claimTask(request(name), now);
    auto exact = store->listTaskClaims(query(name), now);
    auto list = store->listTaskClaims(query(), now);
    auto const invalidRows = testing::internal::GetCapturedStdout();
    EXPECT_EQ(read.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(exact.status, CL_ERR_UNKNOWN);
    EXPECT_EQ(list.status, CL_ERR_UNKNOWN);
    EXPECT_NE(invalidRows.find(std::to_string(number)), std::string::npos);
    EXPECT_NE(invalidRows.find(escaped), std::string::npos);
    EXPECT_EQ(invalidRows.find("task\n"), std::string::npos);
    EXPECT_EQ(std::count(invalidRows.begin(), invalidRows.end(), '\n'), 3);
}

TEST_F(SqliteTaskClaimStore, FailedInsertAlsoRollsBackPriorState)
{
    auto first = store->claimTask(request(), now);
    ASSERT_TRUE(first.claim);
    store->close();
    {
        auto db = connect(file.path());
        sql(db,
            "CREATE TRIGGER fail_claim_insert BEFORE INSERT ON task_claims "
            "WHEN NEW.request_id = 'fail' BEGIN SELECT RAISE(ABORT, 'test insert failure'); END;");
    }
    ASSERT_EQ(store->open(), CL_SUCCESS);
    auto take = request(task, "fail");
    take.after = first.claim->number;
    EXPECT_EQ(store->takeOverTask(take, now).status, CL_ERR_UNKNOWN);
    auto rows = store->listTaskClaims(query(task), now);
    ASSERT_EQ(rows.claims.size(), 1u);
    EXPECT_EQ(fields(rows.claims.front()), fields(*first.claim));
    take.request_id = "works";
    EXPECT_EQ(store->takeOverTask(take, now).status, CL_SUCCESS);
}
void writeVersionTwo(fs::path const& file)
{
    auto db = connect(file);
    sql(db,
        "PRAGMA foreign_keys=ON;"
        "CREATE TABLE schema_version(version INTEGER NOT NULL);"
        "INSERT INTO schema_version VALUES(2);"
        "CREATE TABLE chronicles(id INTEGER PRIMARY KEY,name TEXT UNIQUE NOT NULL,"
        " destroy_pending INTEGER NOT NULL DEFAULT 0);"
        "CREATE TABLE stories(id INTEGER PRIMARY KEY,chronicle_id INTEGER NOT NULL REFERENCES chronicles(id),"
        " name TEXT NOT NULL,destroy_pending INTEGER NOT NULL DEFAULT 0,UNIQUE(chronicle_id,name));"
        "CREATE TABLE story_roster_catalog(singleton INTEGER PRIMARY KEY CHECK(singleton=1),"
        " identity TEXT NOT NULL,visor_run INTEGER NOT NULL);"
        "INSERT INTO story_roster_catalog VALUES(1,'old catalog',7);"
        "CREATE TABLE story_incarnations(incarnation INTEGER PRIMARY KEY AUTOINCREMENT,"
        " story_id INTEGER NOT NULL UNIQUE REFERENCES stories(id) ON DELETE CASCADE);"
        "CREATE TRIGGER assign_story_incarnation AFTER INSERT ON stories BEGIN "
        " INSERT INTO story_incarnations(story_id) VALUES(NEW.id); END;");
    for(auto const* name: {project, "other"})
    {
        auto const chronicleId = std::to_string(static_cast<int64_t>(catalogChronicleIdOf(name)));
        auto const storyId = std::to_string(static_cast<int64_t>(storyIdOf(name, "story")));
        sql(db,
            "INSERT INTO chronicles(id,name) VALUES(" + chronicleId + ",'" + name +
                    "');"
                    "INSERT INTO stories(id,chronicle_id,name) VALUES(" +
                    storyId + "," + chronicleId + ",'story');");
    }
}

int scalar(Database const& db, char const* statement)
{
    sqlite3_stmt* stmt = nullptr;
    auto rc = sqlite3_prepare_v2(db.get(), statement, -1, &stmt, nullptr);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> const cleanup(stmt, sqlite3_finalize);
    EXPECT_EQ(rc, SQLITE_OK) << sqlite3_errmsg(db.get());
    if(rc != SQLITE_OK)
        return -1;
    rc = sqlite3_step(stmt);
    EXPECT_EQ(rc, SQLITE_ROW);
    return rc == SQLITE_ROW ? sqlite3_column_int(stmt, 0) : -1;
}

void verifyMigrated(fs::path const& file)
{
    SqliteCatalogStore store(file.string());
    auto const before = unixMicroseconds();
    ASSERT_EQ(store.open(), CL_SUCCESS);
    auto const after = unixMicroseconds();
    CatalogSnapshot snapshot;
    ASSERT_EQ(store.load(snapshot), CL_SUCCESS);
    ASSERT_EQ(snapshot.chronicles.size(), 2u);
    ASSERT_EQ(snapshot.stories.size(), 2u);
    StoryIncarnation incarnation;
    ASSERT_EQ(store.storyIncarnation(storyIdOf(project, "story"), incarnation), CL_SUCCESS);
    EXPECT_EQ(incarnation.catalog, "old catalog");
    EXPECT_EQ(incarnation.number, 1u);
    auto claimed = store.claimTask(request(), now);
    ASSERT_EQ(claimed.status, CL_SUCCESS);
    ASSERT_TRUE(claimed.claim);
    EXPECT_GE(claimed.claim->number, before);
    EXPECT_LE(claimed.claim->number, after + 1);
    store.close();
    auto db = connect(file);
    EXPECT_EQ(scalar(db, "SELECT version FROM schema_version"), 3);
}

TEST(SqliteTaskClaimMigration, MigratesVersion2)
{
    CatalogFile file;
    ASSERT_FALSE(file.dir.empty());
    writeVersionTwo(file.path());
    verifyMigrated(file.path());
}

TEST(SqliteTaskClaimMigration, MigratesAfterUncommittedWalFrames)
{
    CatalogFile source, copy;
    ASSERT_FALSE(source.dir.empty());
    ASSERT_FALSE(copy.dir.empty());
    writeVersionTwo(source.path());
    {
        auto db = connect(source.path());
        sql(db,
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; BEGIN IMMEDIATE;"
            "CREATE TABLE task_claims(number INTEGER PRIMARY KEY AUTOINCREMENT);"
            "UPDATE schema_version SET version=3;");
        ASSERT_EQ(sqlite3_db_cacheflush(db.get()), SQLITE_OK);
        auto const wal = source.path().string() + "-wal";
        ASSERT_GT(fs::file_size(wal), 32u);
        // Keep the database and WAL as they were before the migration committed.
        fs::copy_file(source.path(), copy.path());
        fs::copy_file(wal, copy.path().string() + "-wal");
        sql(db, "ROLLBACK;");
    }
    verifyMigrated(copy.path());
}

TEST_F(SqliteTaskClaimStore, ListingStopsAfterOnePage)
{
    store->close();
    {
        auto db = connect(file.path());
        auto const id = std::to_string(static_cast<int64_t>(projectId));
        sql(db,
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000) "
            "INSERT INTO task_claims(chronicle_id,name,holder,note,request_id,claimed_at,until,state) "
            "SELECT " +
                    id + ", printf('task/%06d',i),'holder','','id',0,20000000000,1 FROM n;");
    }
    // Measure the list query on the store's connection.
    ASSERT_EQ(openWithMeasurements(*store), CL_SUCCESS);
    progressCalls = 0;
    auto page = store->listTaskClaims(query(), now);
    EXPECT_EQ(page.status, CL_SUCCESS);
    ASSERT_EQ(page.claims.size(), 100u);
    EXPECT_TRUE(page.more);
    EXPECT_EQ(page.claims.front().task, "task/000001");
    EXPECT_EQ(page.claims.back().task, "task/000100");
    EXPECT_LT(progressCalls, 50);
}

} // namespace
