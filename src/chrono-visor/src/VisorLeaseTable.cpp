#include <VisorLeaseTable.h>

#include <algorithm>

#include <client_errcode.h>

namespace chronolog
{

VisorLeaseTable::VisorLeaseTable(Now now)
    : now_(std::move(now))
{}

void VisorLeaseTable::setClock(Now now)
{
    std::lock_guard<std::mutex> lock(mutex_);
    now_ = std::move(now);
}

VisorLeaseTable::Clock::time_point VisorLeaseTable::now() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return now_();
}

VisorLeaseTable::Clock::time_point VisorLeaseTable::after(uint32_t secs) const
{
    return now_() + std::chrono::seconds(secs);
}

void VisorLeaseTable::eraseHoldLocked(std::map<HoldKey, Hold>::iterator it)
{
    auto record = clients_.find(it->first.first);
    if(record != clients_.end() && record->second.holds > 0)
        --record->second.holds;
    holds_.erase(it);
}

void VisorLeaseTable::grant(StoryId story,
                            ClientId client,
                            std::string const& chronicle,
                            std::string const& storyName,
                            uint32_t secs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto [it, inserted] =
            holds_.insert_or_assign(HoldKey{client, story}, Hold{after(secs), secs, chronicle, storyName});
    // A hold always has a record: a loaded acquisition's client is loaded
    // with it, and Connect comes before any acquire. An acquire renews the
    // record too.
    auto record = clients_.try_emplace(client, Record{after(secs), secs}).first;
    record->second.deadline = std::max(record->second.deadline, after(record->second.secs));
    if(inserted)
        ++record->second.holds;
}

void VisorLeaseTable::remove(StoryId story, ClientId client)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = holds_.find(HoldKey{client, story});
    if(it != holds_.end())
        eraseHoldLocked(it);
}

bool VisorLeaseTable::holds(StoryId story, ClientId client) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return holds_.count(HoldKey{client, story}) != 0;
}

void VisorLeaseTable::addClient(ClientId client, uint32_t secs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto& record = clients_[client];
    record.deadline = after(secs);
    record.secs = secs;
}

void VisorLeaseTable::removeClient(ClientId client)
{
    std::lock_guard<std::mutex> lock(mutex_);
    holds_.erase(holds_.lower_bound(HoldKey{client, 0}), holds_.upper_bound(HoldKey{client, UINT64_MAX}));
    clients_.erase(client);
}

bool VisorLeaseTable::knows(ClientId client) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return clients_.count(client) != 0;
}

int VisorLeaseTable::renew(ClientId client, std::vector<StoryId> const& stories, std::vector<StoryId>& notHeld)
{
    notHeld.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    auto record = clients_.find(client);
    if(record == clients_.end())
    {
        notHeld = stories;
        return CL_ERR_NO_CONNECTION;
    }
    record->second.deadline = after(record->second.secs);
    for(auto story: stories)
    {
        auto it = holds_.find(HoldKey{client, story});
        if(it == holds_.end())
            notHeld.push_back(story);
        else
            it->second.deadline = after(it->second.secs);
    }
    return CL_SUCCESS;
}

void VisorLeaseTable::expired(std::vector<ExpiredHold>& holds, std::vector<ClientId>& clients) const
{
    holds.clear();
    clients.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    auto now = now_();
    std::map<ClientId, std::size_t> expiring;
    for(auto const& [key, hold]: holds_)
        if(hold.deadline <= now)
        {
            holds.push_back(ExpiredHold{key.second, key.first, hold.chronicle, hold.story});
            ++expiring[key.first];
        }
    // A client whose holds all expire with it is listed after them: once
    // they are gone, its record has none left.
    for(auto const& [client, record]: clients_)
        if(record.deadline <= now)
        {
            auto it = expiring.find(client);
            if(record.holds == (it == expiring.end() ? 0 : it->second))
                clients.push_back(client);
        }
}

std::optional<uint32_t> VisorLeaseTable::claimHold(StoryId story, ClientId client)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = holds_.find(HoldKey{client, story});
    if(it == holds_.end() || it->second.deadline > now_())
        return std::nullopt;
    auto const lease = it->second.secs;
    eraseHoldLocked(it);
    return lease;
}

std::optional<uint32_t> VisorLeaseTable::claimClient(ClientId client)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto record = clients_.find(client);
    if(record == clients_.end() || record->second.holds != 0 || record->second.deadline > now_())
        return std::nullopt;
    auto const lease = record->second.secs;
    clients_.erase(record);
    return lease;
}

void VisorLeaseTable::retryHold(ExpiredHold const& hold, uint32_t secs, Clock::duration delay)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto [it, inserted] = holds_.insert_or_assign(HoldKey{hold.client, hold.story},
                                                  Hold{now_() + delay, secs, hold.chronicle, hold.storyName});
    if(inserted)
    {
        auto record = clients_.try_emplace(hold.client, Record{now_() + delay, secs}).first;
        ++record->second.holds;
    }
}

void VisorLeaseTable::retryClient(ClientId client, uint32_t secs, Clock::duration delay)
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto& record = clients_[client];
    record.deadline = now_() + delay;
    record.secs = secs;
}

VisorLeaseTable::Clock::time_point VisorLeaseTable::nextDeadline() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = Clock::time_point::max();
    for(auto const& [key, hold]: holds_) next = std::min(next, hold.deadline);
    // A record with holds cannot expire before they do.
    for(auto const& [client, record]: clients_)
        if(record.holds == 0)
            next = std::min(next, record.deadline);
    return next;
}

} // namespace chronolog
