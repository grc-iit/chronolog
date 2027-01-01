#ifndef CHRONOLOG_RECORDING_CATALOG_STORE_H
#define CHRONOLOG_RECORDING_CATALOG_STORE_H
// A VisorCatalogStore for the visor's portal tests: it logs each change, can
// fail the next one, and can hold a load until released.
#include <algorithm>
#include <atomic>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <vector>

#include <InMemoryCatalogStore.h>
#include <VisorCatalogStore.h>

using namespace chronolog;

namespace
{
// An InMemoryCatalogStore that logs each change, can be told to fail the next
// one, and can hold a load until released.
class RecordingCatalogStore: public VisorCatalogStore
{
public:
    InMemoryCatalogStore inner;
    std::atomic<bool> failNext{false};
    std::atomic<bool> holdLoad{false};
    std::promise<void> loadEntered;
    std::promise<void> loadReleased;
    // Runs on each change before it is applied, with its log entry.
    std::function<void(std::string const&)> onChange;

    int open() override { return inner.open(); }
    int load(CatalogSnapshot& out) override
    {
        if(holdLoad.load())
        {
            loadEntered.set_value();
            loadReleased.get_future().wait();
        }
        return inner.load(out);
    }
    int insertChronicle(ChronicleId id, std::string const& name) override
    {
        return change("insertChronicle " + name, [&] { return inner.insertChronicle(id, name); });
    }
    int storyIncarnation(StoryId id, StoryIncarnation& incarnation) override
    {
        return inner.storyIncarnation(id, incarnation);
    }
    int insertStory(StoryId id, ChronicleId cid, std::string const& chronicle, std::string const& story) override
    {
        return change("insertStory " + chronicle + "/" + story,
                      [&] { return inner.insertStory(id, cid, chronicle, story); });
    }
    int deleteStory(StoryId id) override
    {
        return change("deleteStory " + std::to_string(id), [&] { return inner.deleteStory(id); });
    }
    int deleteChronicle(ChronicleId id) override
    {
        return change("deleteChronicle " + std::to_string(id), [&] { return inner.deleteChronicle(id); });
    }
    int setStoryDestroyPending(StoryId id, bool pending) override
    {
        return change("setStoryDestroyPending " + std::to_string(id) + " " + std::to_string(pending),
                      [&] { return inner.setStoryDestroyPending(id, pending); });
    }
    int setChronicleDestroyPending(ChronicleId id, bool pending) override
    {
        return change("setChronicleDestroyPending " + std::to_string(id) + " " + std::to_string(pending),
                      [&] { return inner.setChronicleDestroyPending(id, pending); });
    }
    int insertAcquisition(CatalogAcquisition const& row) override
    {
        return change("insertAcquisition " + std::to_string(row.story) + " " + std::to_string(row.client),
                      [&] { return inner.insertAcquisition(row); });
    }
    int deleteAcquisition(StoryId id, ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        return change("deleteAcquisition " + std::to_string(id) + " " + std::to_string(client),
                      [&] { return inner.deleteAcquisition(id, client, stops); });
    }
    int deleteAcquisitionsOfClient(ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        return change("deleteAcquisitionsOfClient " + std::to_string(client),
                      [&] { return inner.deleteAcquisitionsOfClient(client, stops); });
    }
    int insertRecordingGroup(RecordingGroupId group) override
    {
        return change("insertRecordingGroup " + std::to_string(group),
                      [&] { return inner.insertRecordingGroup(group); });
    }
    int upsertRecording(CatalogRecording const& row) override
    {
        return change("upsertRecording " + std::to_string(row.story), [&] { return inner.upsertRecording(row); });
    }
    int deleteRecording(StoryId id) override
    {
        return change("deleteRecording " + std::to_string(id), [&] { return inner.deleteRecording(id); });
    }
    int insertClient(ClientId client, uint32_t lease_secs = 0) override
    {
        return change("insertClient " + std::to_string(client), [&] { return inner.insertClient(client, lease_secs); });
    }
    int deleteClient(ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        return change("deleteClient " + std::to_string(client), [&] { return inner.deleteClient(client, stops); });
    }
    int insertPendingStops(std::vector<CatalogPendingStop> const& rows) override
    {
        return change("insertPendingStops " + std::to_string(rows.size()),
                      [&] { return inner.insertPendingStops(rows); });
    }
    int deletePendingStop(StoryId id, RecordingGroupId group, int role, std::string const& endpoint) override
    {
        return change("deletePendingStop " + std::to_string(id) + " " + std::to_string(group),
                      [&] { return inner.deletePendingStop(id, group, role, endpoint); });
    }
    int destroyStoryPending(StoryId id,
                            std::string const& chronicle,
                            std::string const& story,
                            std::vector<RecordingGroupId> const& groups) override
    {
        return change("destroyStoryPending " + chronicle + "/" + story,
                      [&] { return inner.destroyStoryPending(id, chronicle, story, groups); });
    }
    int destroyChroniclePending(ChronicleId id, std::vector<RecordingGroupId> const& groups) override
    {
        return change("destroyChroniclePending " + std::to_string(id),
                      [&] { return inner.destroyChroniclePending(id, groups); });
    }
    CatalogDestroyConfirmation setDestroyConfirmed(StoryId id) override
    {
        return change("setDestroyConfirmed " + std::to_string(id), [&] { return inner.setDestroyConfirmed(id); });
    }
    CatalogDestroyConfirmation setChronicleDestroyConfirmed(ChronicleId id) override
    {
        return change("setChronicleDestroyConfirmed " + std::to_string(id),
                      [&] { return inner.setChronicleDestroyConfirmed(id); });
    }
    int deletePendingDestroy(StoryId id, RecordingGroupId group, PendingDestroyDeleted* deleted) override
    {
        return change("deletePendingDestroy " + std::to_string(id) + " " + std::to_string(group),
                      [&] { return inner.deletePendingDestroy(id, group, deleted); });
    }
    int forgetRecordingGroup(RecordingGroupId group) override
    {
        return change("forgetRecordingGroup " + std::to_string(group),
                      [&] { return inner.forgetRecordingGroup(group); });
    }
    TaskClaimReply claimTask(TaskClaimRequest const& request, uint64_t now) override
    {
        return inner.claimTask(request, now);
    }
    TaskClaimReply extendTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   uint64_t seconds,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        return inner.extendTaskClaim(chronicle, task, number, seconds, note, now);
    }
    TaskClaimReply finishTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   TaskClaimState outcome,
                                   std::optional<EventId> const& result,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        return inner.finishTaskClaim(chronicle, task, number, outcome, result, note, now);
    }
    TaskClaimReply
    releaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number, uint64_t now) override
    {
        return inner.releaseTaskClaim(chronicle, task, number, now);
    }
    TaskClaimReply takeOverTask(TaskClaimRequest const& request, uint64_t now) override
    {
        return inner.takeOverTask(request, now);
    }
    TaskClaimList listTaskClaims(TaskClaimQuery const& query, uint64_t now) override
    {
        return inner.listTaskClaims(query, now);
    }

    std::vector<std::string> log()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return log_;
    }
    CatalogSnapshot rows()
    {
        CatalogSnapshot snapshot;
        inner.load(snapshot);
        return snapshot;
    }

private:
    template <typename Apply>
    auto change(std::string const& entry, Apply const& apply) -> decltype(apply())
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            log_.push_back(entry);
        }
        if(onChange)
            onChange(entry);
        if(failNext.exchange(false))
            return decltype(apply()){CL_ERR_UNKNOWN};
        return apply();
    }
    std::mutex mutex_;
    std::vector<std::string> log_;
};

ChronicleId chronicleId(std::string const& name) { return catalogChronicleIdOf(name); }

CatalogChronicle const* findChronicle(CatalogSnapshot const& rows, std::string const& name)
{
    for(auto const& c: rows.chronicles)
        if(c.name == name)
            return &c;
    return nullptr;
}

CatalogStory const* findStory(CatalogSnapshot const& rows, std::string const& chronicle, std::string const& story)
{
    for(auto const& s: rows.stories)
        if(s.chronicle == chronicle && s.story == story)
            return &s;
    return nullptr;
}

std::size_t indexOf(std::vector<std::string> const& log, std::string const& entry)
{
    return std::find(log.begin(), log.end(), entry) - log.begin();
}

std::size_t count(std::vector<std::string> const& log, std::string const& prefix)
{
    return std::count_if(log.begin(), log.end(), [&](std::string const& e) { return e.rfind(prefix, 0) == 0; });
}

// Entries other than the acquisition, recording and client rows that every
// acquire, release, Connect and Disconnect writes: the chronicle and story
// rows, their destroy flags and pending rows.
std::size_t catalogChanges(std::vector<std::string> const& log)
{
    std::size_t holds = 0;
    for(std::string prefix: {"insertAcquisition",
                             "deleteAcquisition",
                             "upsertRecording",
                             "deleteRecording",
                             "insertClient",
                             "deleteClient"})
        holds += count(log, prefix);
    return log.size() - holds;
}
} // namespace

#endif
