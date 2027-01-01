#ifndef CHRONOLOG_IN_MEMORY_CATALOG_STORE_H
#define CHRONOLOG_IN_MEMORY_CATALOG_STORE_H

#include <map>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "TaskClaimRules.h"
#include "VisorCatalogStore.h"
#include "chronolog_errcode.h"

namespace chronolog
{

// A VisorCatalogStore that keeps its rows in memory, for unit tests. It follows
// the SQLite store's status codes and its foreign keys: a story names its
// chronicle by id, and load reports the chronicle's stored name.
class InMemoryCatalogStore: public VisorCatalogStore
{
public:
    int open() override { return CL_SUCCESS; }

    int load(CatalogSnapshot& out) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        out = CatalogSnapshot();
        CatalogSnapshot snapshot;
        for(auto const& [id, row]: chronicles_)
        {
            CatalogChronicle chronicle{id, row.name, row.destroyPending};
            if(!catalogIdsMatch(chronicle))
                return CL_ERR_INVALID_CONF;
            snapshot.chronicles.push_back(chronicle);
        }
        for(auto const& [id, row]: stories_)
        {
            auto chronicle = chronicles_.find(row.chronicleId);
            if(chronicle == chronicles_.end())
                return CL_ERR_INVALID_CONF;
            CatalogStory story{id,
                               chronicle->second.name,
                               row.name,
                               row.destroyPending,
                               {"memory", row.incarnation, 1}};
            if(!catalogIdsMatch(story))
                return CL_ERR_INVALID_CONF;
            snapshot.stories.push_back(story);
        }
        for(auto const& entry: acquisitions_) snapshot.acquisitions.push_back(entry.second);
        for(auto const& entry: recordings_)
        {
            // As the SQLite store, a roster of a story nobody holds.
            if(!heldLocked(entry.first))
                return CL_ERR_INVALID_CONF;
            snapshot.recordings.push_back(entry.second);
        }
        for(auto const& [client, lease]: clients_) snapshot.clients.push_back(CatalogClient{client, lease});
        snapshot.recording_groups.assign(groups_.begin(), groups_.end());
        for(auto const& entry: pendingDestroys_) snapshot.pending_destroys.push_back(entry.second);
        for(auto const& entry: pendingStops_) snapshot.pending_stops.push_back(entry.second);
        out = std::move(snapshot);
        return CL_SUCCESS;
    }

    int insertChronicle(ChronicleId id, std::string const& name) override
    {
        if(!catalogIdsMatch(CatalogChronicle{id, name}))
            return CL_ERR_INVALID_ARG;
        std::lock_guard<std::mutex> lock(mutex_);
        if(chronicles_.count(id) != 0)
            return CL_ERR_CHRONICLE_EXISTS;
        for(auto const& entry: chronicles_)
            if(entry.second.name == name)
                return CL_ERR_CHRONICLE_EXISTS;
        chronicles_[id] = ChronicleRow{name, DestroyPending::None};
        return CL_SUCCESS;
    }

    int storyIncarnation(StoryId id, StoryIncarnation& incarnation) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = stories_.find(id);
        if(it == stories_.end())
            return CL_ERR_NOT_EXIST;
        incarnation = {"memory", it->second.incarnation, 1};
        return CL_SUCCESS;
    }

    int
    insertStory(StoryId id, ChronicleId chronicle_id, std::string const& chronicle, std::string const& story) override
    {
        if(!catalogIdsMatch(chronicle_id, CatalogStory{id, chronicle, story}))
            return CL_ERR_INVALID_ARG;
        std::lock_guard<std::mutex> lock(mutex_);
        if(stories_.count(id) != 0)
            return CL_ERR_STORY_EXISTS;
        for(auto const& entry: stories_)
            if(entry.second.chronicleId == chronicle_id && entry.second.name == story)
                return CL_ERR_STORY_EXISTS;
        if(chronicles_.count(chronicle_id) == 0)
            return CL_ERR_NOT_EXIST;
        stories_[id] = StoryRow{chronicle_id, story, DestroyPending::None, ++lastIncarnation_};
        return CL_SUCCESS;
    }

    int deleteStory(StoryId id) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        int const blocked = deleteBlockedLocked(id);
        if(blocked != CL_SUCCESS)
            return blocked;
        if(stories_.erase(id) == 0)
            return CL_ERR_NOT_EXIST;
        recordings_.erase(id);
        return CL_SUCCESS;
    }

    int deleteChronicle(ChronicleId id) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for(auto const& [story_id, row]: stories_)
        {
            if(row.chronicleId != id)
                continue;
            int const blocked = deleteBlockedLocked(story_id);
            if(blocked != CL_SUCCESS)
                return blocked;
        }
        if(chronicles_.erase(id) == 0)
            return CL_ERR_NOT_EXIST;
        eraseStoriesOfLocked(id);
        return CL_SUCCESS;
    }

    int setStoryDestroyPending(StoryId id, bool pending) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = stories_.find(id);
        if(it == stories_.end())
            return CL_ERR_NOT_EXIST;
        it->second.destroyPending = pending ? DestroyPending::Unconfirmed : DestroyPending::None;
        return CL_SUCCESS;
    }

    int setChronicleDestroyPending(ChronicleId id, bool pending) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = chronicles_.find(id);
        if(it == chronicles_.end())
            return CL_ERR_NOT_EXIST;
        it->second.destroyPending = pending ? DestroyPending::Unconfirmed : DestroyPending::None;
        return CL_SUCCESS;
    }

    int insertAcquisition(CatalogAcquisition const& row) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(acquisitions_.count({row.story, row.client}) != 0)
            return CL_ERR_ACQUIRED;
        if(stories_.count(row.story) == 0 || clients_.count(row.client) == 0)
            return CL_ERR_NOT_EXIST;
        acquisitions_[{row.story, row.client}] = row;
        return CL_SUCCESS;
    }

    int deleteAcquisition(StoryId id, ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(acquisitions_.erase({id, client}) == 0)
            return CL_ERR_NOT_EXIST;
        releaseUnheldLocked(id, stops);
        return CL_SUCCESS;
    }

    int deleteAcquisitionsOfClient(ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        eraseAcquisitionsOfLocked(client, stops);
        return CL_SUCCESS;
    }

    int insertRecordingGroup(RecordingGroupId group) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        groups_.insert(group);
        return CL_SUCCESS;
    }

    int upsertRecording(CatalogRecording const& row) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(stories_.count(row.story) == 0)
            return CL_ERR_NOT_EXIST;
        if(!heldLocked(row.story))
            return CL_ERR_NOT_ACQUIRED;
        recordings_[row.story] = row;
        return CL_SUCCESS;
    }

    int deleteRecording(StoryId id) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return recordings_.erase(id) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
    }

    int insertClient(ClientId client, uint32_t lease_secs = 0) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return clients_.emplace(client, lease_secs).second ? CL_SUCCESS : CL_ERR_INVALID_ARG;
    }

    int deleteClient(ClientId client, std::vector<CatalogPendingStop> const& stops = {}) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(clients_.count(client) == 0)
            return CL_ERR_NOT_EXIST;
        eraseAcquisitionsOfLocked(client, stops);
        clients_.erase(client);
        return CL_SUCCESS;
    }

    int insertPendingStops(std::vector<CatalogPendingStop> const& rows) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for(auto const& row: rows) pendingStops_.emplace(stopKey(row.story, row.group, row.role, row.endpoint), row);
        return CL_SUCCESS;
    }

    int deletePendingStop(StoryId id, RecordingGroupId group, int role, std::string const& endpoint) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return pendingStops_.erase(stopKey(id, group, role, endpoint)) != 0 ? CL_SUCCESS : CL_ERR_NOT_EXIST;
    }

    int destroyStoryPending(StoryId id,
                            std::string const& chronicle,
                            std::string const& story,
                            std::vector<RecordingGroupId> const& unregisteredGroups) override
    {
        if(!catalogIdsMatch(CatalogStory{id, chronicle, story}))
            return CL_ERR_INVALID_ARG;
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = stories_.find(id);
        if(it == stories_.end())
            return CL_ERR_NOT_EXIST;
        if(!groupsStoredLocked(unregisteredGroups))
            return CL_ERR_INVALID_ARG;
        it->second.destroyPending = DestroyPending::Unconfirmed;
        for(RecordingGroupId group: unregisteredGroups)
            pendingDestroys_.emplace(std::make_pair(id, group), CatalogPendingDestroy{id, chronicle, story, group});
        return CL_SUCCESS;
    }

    int destroyChroniclePending(ChronicleId id, std::vector<RecordingGroupId> const& unregisteredGroups) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto chronicle = chronicles_.find(id);
        if(chronicle == chronicles_.end())
            return CL_ERR_NOT_EXIST;
        if(!groupsStoredLocked(unregisteredGroups))
            return CL_ERR_INVALID_ARG;
        chronicle->second.destroyPending = DestroyPending::Unconfirmed;
        for(auto& [story_id, row]: stories_)
        {
            if(row.chronicleId != id)
                continue;
            // The chronicle's destroy covers the story's own unconfirmed one.
            if(row.destroyPending == DestroyPending::Unconfirmed)
                row.destroyPending = DestroyPending::None;
            for(RecordingGroupId group: unregisteredGroups)
                pendingDestroys_.emplace(std::make_pair(story_id, group),
                                         CatalogPendingDestroy{story_id, chronicle->second.name, row.name, group});
        }
        return CL_SUCCESS;
    }

    CatalogDestroyConfirmation setDestroyConfirmed(StoryId id) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = stories_.find(id);
        if(it == stories_.end() || it->second.destroyPending == DestroyPending::None)
            return {CL_ERR_NOT_EXIST};
        if(!hasPendingRowLocked(id))
            return {CL_SUCCESS, false};
        it->second.destroyPending = DestroyPending::Confirmed;
        return {CL_SUCCESS, true};
    }

    CatalogDestroyConfirmation setChronicleDestroyConfirmed(ChronicleId id) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = chronicles_.find(id);
        if(it == chronicles_.end() || it->second.destroyPending == DestroyPending::None)
            return {CL_ERR_NOT_EXIST};
        bool rows = false;
        for(auto const& [story_id, row]: stories_)
            if(row.chronicleId == id && hasPendingRowLocked(story_id))
                rows = true;
        if(!rows)
            return {CL_SUCCESS, false};
        it->second.destroyPending = DestroyPending::Confirmed;
        // The confirmed chronicle destroy covers its stories' own unconfirmed
        // ones, as #750 erases the placeholders it covers.
        for(auto& entry: stories_)
            if(entry.second.chronicleId == id && entry.second.destroyPending == DestroyPending::Unconfirmed)
                entry.second.destroyPending = DestroyPending::None;
        return {CL_SUCCESS, true};
    }

    int deletePendingDestroy(StoryId id, RecordingGroupId group, PendingDestroyDeleted* deleted) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(deleted != nullptr)
            *deleted = PendingDestroyDeleted::Row;
        auto const row = pendingDestroys_.find({id, group});
        if(row == pendingDestroys_.end())
            return CL_ERR_NOT_EXIST;
        CatalogPendingDestroy const removed = row->second;
        pendingDestroys_.erase(row);
        if(!hasPendingRowLocked(id) && !finishDestroyLocked(id, deleted))
        {
            // It would delete a held story: put the row back.
            pendingDestroys_.emplace(std::make_pair(id, group), removed);
            return CL_ERR_ACQUIRED;
        }
        return CL_SUCCESS;
    }

    int forgetRecordingGroup(RecordingGroupId group) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::map<std::pair<StoryId, RecordingGroupId>, CatalogPendingDestroy> removed;
        for(auto it = pendingDestroys_.begin(); it != pendingDestroys_.end();)
        {
            if(it->first.second == group)
            {
                removed.insert(*it);
                it = pendingDestroys_.erase(it);
            }
            else
                ++it;
        }
        // Deleting one story cannot change what another would delete: a story
        // finished here has no row and no Unconfirmed flag. So every story is
        // checked before any is deleted, and a held one refuses the whole call.
        for(auto const& entry: removed)
            if(!hasPendingRowLocked(entry.first.first) && finishBlockedLocked(entry.first.first))
            {
                pendingDestroys_.insert(removed.begin(), removed.end());
                return CL_ERR_ACQUIRED;
            }
        bool changed = groups_.erase(group) != 0 || !removed.empty();
        for(auto const& entry: removed)
            if(!hasPendingRowLocked(entry.first.first))
                finishDestroyLocked(entry.first.first, nullptr);
        for(auto it = pendingStops_.begin(); it != pendingStops_.end();)
        {
            if(std::get<1>(it->first) == group)
            {
                it = pendingStops_.erase(it);
                changed = true;
            }
            else
                ++it;
        }
        return changed ? CL_SUCCESS : CL_ERR_NOT_EXIST;
    }

    TaskClaimReply claimTask(TaskClaimRequest const& request, uint64_t now) override
    {
        return startTaskClaim(request, now, false);
    }

    TaskClaimReply takeOverTask(TaskClaimRequest const& request, uint64_t now) override
    {
        return startTaskClaim(request, now, true);
    }

    TaskClaimReply extendTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   uint64_t seconds,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        return changeTaskClaim(chronicle, task, {task_claim_rules::Change::Extend, number, note, seconds}, now);
    }

    TaskClaimReply finishTaskClaim(std::string const& chronicle,
                                   std::string const& task,
                                   uint64_t number,
                                   TaskClaimState outcome,
                                   std::optional<EventId> const& result,
                                   std::optional<std::string> const& note,
                                   uint64_t now) override
    {
        return changeTaskClaim(chronicle,
                               task,
                               {task_claim_rules::Change::Finish, number, note, 0, outcome, result},
                               now);
    }

    TaskClaimReply
    releaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number, uint64_t now) override
    {
        return changeTaskClaim(chronicle, task, {task_claim_rules::Change::Release, number}, now);
    }

    TaskClaimList listTaskClaims(TaskClaimQuery const& query, uint64_t now) override
    {
        TaskClaimList list{checkTaskQuery(query), now, {}, false};
        if(list.status != CL_SUCCESS)
            return list;
        std::lock_guard<std::mutex> guard(mutex_);
        auto* chronicle = chronicleNamed(query.chronicle);
        if(!chronicle)
        {
            list.status = CL_ERR_NOT_EXIST;
            return list;
        }

        auto const& tasks = chronicle->claims;
        if(query.exact)
        {
            auto const task = tasks.find(query.prefix);
            if(task != tasks.end())
            {
                auto const& history = task->second;
                for(auto row = history.rbegin(); row != history.rend(); ++row)
                    if(!task_claim_rules::addToList(list, query, *row))
                        break;
            }
            return list;
        }
        auto it = query.after < query.prefix ? tasks.lower_bound(query.prefix) : tasks.upper_bound(query.after);
        for(; it != tasks.end() && it->first.compare(0, query.prefix.size(), query.prefix) == 0; ++it)
            if(!task_claim_rules::addToList(list, query, it->second.back()))
                break;
        return list;
    }

private:
    struct ChronicleRow
    {
        std::string name;
        DestroyPending destroyPending;
        std::map<std::string, std::vector<TaskClaim>> claims = {};
    };
    ChronicleRow* chronicleNamed(std::string const& name)
    {
        auto it = chronicles_.find(catalogChronicleIdOf(name));
        return it != chronicles_.end() && it->second.name == name ? &it->second : nullptr;
    }

    TaskClaimReply startTaskClaim(TaskClaimRequest const& request, uint64_t now, bool takeover)
    {
        namespace rules = task_claim_rules;
        auto const until = rules::endTime(request.seconds, now);
        if(checkTaskClaim(request) != CL_SUCCESS || !until)
            return rules::reply(CL_ERR_INVALID_ARG, now, request.request_id);

        std::lock_guard<std::mutex> guard(mutex_);
        auto* chronicle = chronicleNamed(request.chronicle);
        if(!chronicle)
            return rules::reply(CL_ERR_NOT_EXIST, now, request.request_id);

        auto& tasks = chronicle->claims;
        auto task = tasks.find(request.task);
        auto* history = task != tasks.end() ? &task->second : nullptr;
        auto const* current = history ? &history->back() : nullptr;
        auto decision = rules::start(request,
                                     now,
                                     *until,
                                     current,
                                     takeover,
                                     chronicle->destroyPending != DestroyPending::None);
        if(decision.write != rules::Write::Insert)
        {
            if(decision.reply.status == CL_SUCCESS && history && history->size() > 1)
                decision.reply.previous = (*history)[history->size() - 2];
            return std::move(decision.reply);
        }

        if(history && std::any_of(history->rbegin(),
                                  history->rend(),
                                  [&](TaskClaim const& row) { return row.request_id == request.request_id; }))
            return rules::checkRequestHistory(std::move(decision), current, true).reply;

        if(lastClaimNumber_ == std::numeric_limits<int64_t>::max())
            return rules::reply(CL_ERR_UNKNOWN, now, request.request_id);
        decision.reply.claim->number = lastClaimNumber_ + 1;
        if(history)
        {
            history->push_back(*decision.reply.claim);
            (*history)[history->size() - 2].state = decision.reply.previous->state;
        }
        else
            tasks.emplace(request.task, std::vector<TaskClaim>{*decision.reply.claim});
        ++lastClaimNumber_;
        return std::move(decision.reply);
    }

    TaskClaimReply changeTaskClaim(std::string const& chronicleName,
                                   std::string const& taskName,
                                   task_claim_rules::Update const& update,
                                   uint64_t now)
    {
        namespace rules = task_claim_rules;
        if(!rules::validUpdate(chronicleName, taskName, update, now))
            return rules::reply(CL_ERR_INVALID_ARG, now);

        std::lock_guard<std::mutex> guard(mutex_);
        auto* chronicle = chronicleNamed(chronicleName);
        if(!chronicle)
            return rules::reply(CL_ERR_NOT_EXIST, now);
        auto const task = chronicle->claims.find(taskName);
        if(task == chronicle->claims.end())
            return rules::reply(CL_ERR_NOT_EXIST, now);

        auto& history = task->second;
        auto& current = history.back();
        auto const stored = std::lower_bound(history.begin(),
                                             history.end(),
                                             update.number,
                                             [](TaskClaim const& row, uint64_t number) { return row.number < number; });
        bool const known = stored != history.end() && stored->number == update.number;
        auto decision = rules::change(update, now, &current, known);
        if(decision.write == rules::Write::Update)
        {
            TaskClaim row = *decision.reply.claim;
            current = std::move(row);
        }
        return std::move(decision.reply);
    }

    struct StoryRow
    {
        ChronicleId chronicleId;
        std::string name;
        DestroyPending destroyPending;
        uint64_t incarnation;
    };

    bool hasPendingRowLocked(StoryId id) const
    {
        auto it = pendingDestroys_.lower_bound({id, 0});
        return it != pendingDestroys_.end() && it->first.first == id;
    }

    // The story's destroy is Confirmed: its own flag is Confirmed, or its own
    // flag is None and its chronicle's is Confirmed.
    bool confirmedLocked(StoryId id) const
    {
        auto story = stories_.find(id);
        if(story == stories_.end())
            return false;
        if(story->second.destroyPending == DestroyPending::Confirmed)
            return true;
        // A story's own Unconfirmed destroy is never finished by its
        // chronicle's flag.
        if(story->second.destroyPending != DestroyPending::None)
            return false;
        auto chronicle = chronicles_.find(story->second.chronicleId);
        return chronicle != chronicles_.end() && chronicle->second.destroyPending == DestroyPending::Confirmed;
    }

    // The Confirmed story's chronicle is Confirmed and none of its other
    // stories has a pending row or an Unconfirmed flag: the chronicle goes
    // with the story.
    bool wholeChronicleLocked(StoryId id) const
    {
        ChronicleId const chronicle_id = stories_.at(id).chronicleId;
        auto chronicle = chronicles_.find(chronicle_id);
        if(chronicle == chronicles_.end() || chronicle->second.destroyPending != DestroyPending::Confirmed)
            return false;
        for(auto const& [story_id, row]: stories_)
            if(story_id != id && row.chronicleId == chronicle_id &&
               (row.destroyPending == DestroyPending::Unconfirmed || hasPendingRowLocked(story_id)))
                return false;
        return true;
    }

    // finishDestroyLocked would delete a held story.
    bool finishBlockedLocked(StoryId id) const
    {
        if(!confirmedLocked(id))
            return false;
        ChronicleId const chronicle_id = stories_.at(id).chronicleId;
        bool const whole = wholeChronicleLocked(id);
        for(auto const& [story_id, row]: stories_)
            if((story_id == id || (whole && row.chronicleId == chronicle_id)) && heldLocked(story_id))
                return true;
        return false;
    }

    // The story's last pending row is gone: deletes the story when its destroy
    // is Confirmed. When its chronicle is Confirmed and no other story of it
    // has a pending row or an Unconfirmed flag, deletes the chronicle and its
    // remaining stories too. false, having deleted nothing, when a story it
    // would delete is held.
    bool finishDestroyLocked(StoryId id, PendingDestroyDeleted* deleted)
    {
        if(!confirmedLocked(id))
            return true;
        if(finishBlockedLocked(id))
            return false;
        ChronicleId const chronicle_id = stories_.at(id).chronicleId;
        bool const whole = wholeChronicleLocked(id);
        if(whole)
        {
            chronicles_.erase(chronicle_id);
            eraseStoriesOfLocked(chronicle_id);
        }
        else
        {
            stories_.erase(id);
            recordings_.erase(id);
        }
        if(deleted != nullptr)
            *deleted = whole ? PendingDestroyDeleted::StoryAndChronicle : PendingDestroyDeleted::Story;
        return true;
    }
    using StopKey = std::tuple<StoryId, RecordingGroupId, int, std::string>;

    static StopKey stopKey(StoryId id, RecordingGroupId group, int role, std::string const& endpoint)
    {
        return StopKey{id, group, role, endpoint};
    }

    // CL_ERR_ACQUIRED or CL_ERR_DESTROY_PENDING when the story must not be
    // deleted yet, CL_SUCCESS otherwise.
    int deleteBlockedLocked(StoryId id) const
    {
        for(auto const& entry: acquisitions_)
            if(entry.first.first == id)
                return CL_ERR_ACQUIRED;
        for(auto const& entry: pendingDestroys_)
            if(entry.first.first == id)
                return CL_ERR_DESTROY_PENDING;
        return CL_SUCCESS;
    }

    bool groupsStoredLocked(std::vector<RecordingGroupId> const& groups) const
    {
        for(RecordingGroupId group: groups)
            if(groups_.count(group) == 0)
                return false;
        return true;
    }

    void eraseStoriesOfLocked(ChronicleId id)
    {
        for(auto it = stories_.begin(); it != stories_.end();)
        {
            if(it->second.chronicleId == id)
            {
                recordings_.erase(it->first);
                it = stories_.erase(it);
            }
            else
                ++it;
        }
    }

    bool heldLocked(StoryId id) const
    {
        auto it = acquisitions_.lower_bound({id, ClientId{}});
        return it != acquisitions_.end() && it->first.first == id;
    }

    // When the story has no acquisition left: deletes its recording and
    // inserts its rows of `stops`.
    void releaseUnheldLocked(StoryId id, std::vector<CatalogPendingStop> const& stops)
    {
        releaseUnheldLocked(std::vector<StoryId>{id}, stops);
    }

    void releaseUnheldLocked(std::vector<StoryId> const& ids, std::vector<CatalogPendingStop> const& stops)
    {
        std::vector<StoryId> unheld;
        for(StoryId id: ids)
            if(!heldLocked(id))
            {
                recordings_.erase(id);
                unheld.push_back(id);
            }
        for(auto const& stop: stopsOfStories(unheld, stops))
            pendingStops_.emplace(stopKey(stop.story, stop.group, stop.role, stop.endpoint), stop);
    }

    void eraseAcquisitionsOfLocked(ClientId client, std::vector<CatalogPendingStop> const& stops)
    {
        std::vector<StoryId> held;
        for(auto it = acquisitions_.begin(); it != acquisitions_.end();)
        {
            if(it->first.second == client)
            {
                held.push_back(it->first.first);
                it = acquisitions_.erase(it);
            }
            else
                ++it;
        }
        releaseUnheldLocked(held, stops);
    }

    std::mutex mutex_;
    uint64_t lastClaimNumber_ = initialClaimNumber();
    std::map<ChronicleId, ChronicleRow> chronicles_;
    uint64_t lastIncarnation_ = 0;
    std::map<StoryId, StoryRow> stories_;
    std::map<std::pair<StoryId, ClientId>, CatalogAcquisition> acquisitions_;
    std::map<StoryId, CatalogRecording> recordings_;
    std::map<ClientId, uint32_t> clients_; // client -> lease_secs
    std::set<RecordingGroupId> groups_;
    std::map<std::pair<StoryId, RecordingGroupId>, CatalogPendingDestroy> pendingDestroys_;
    std::map<StopKey, CatalogPendingStop> pendingStops_;
};

} // namespace chronolog

#endif // CHRONOLOG_IN_MEMORY_CATALOG_STORE_H
