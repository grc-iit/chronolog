#include "LeaseRenewal.h"
#include <algorithm>
#include <unordered_set>
#include <chrono_monitor.h>
#include <client_errcode.h>
namespace chronolog
{
LeaseRenewal::LeaseRenewal(Send send, List list, MarkNotHeld markNotHeld)
    : send_(std::move(send))
    , list_(std::move(list))
    , markNotHeld_(std::move(markNotHeld))
{}
LeaseRenewal::~LeaseRenewal() { join(); }
void LeaseRenewal::start(ClientId client, std::chrono::milliseconds lease)
{
    join();
    std::lock_guard<std::mutex> lock(mutex_);
    stopped_ = false;
    ++epoch_;
    client_ = client;
    reportedNoConnection_ = false;
    lease_ = lease > std::chrono::milliseconds::zero() ? Clock::duration(lease) : Clock::duration(DefaultLease);
    last_ = Clock::now();
    next_ = last_ + lease_ / 3;
    try
    {
        thread_ = std::thread(&LeaseRenewal::loop, this, epoch_);
    }
    catch(...)
    {
        stopped_ = true;
        throw;
    }
}
void LeaseRenewal::observeLease(std::chrono::milliseconds lease)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(lease <= std::chrono::milliseconds::zero() || Clock::duration(lease) >= lease_)
        return;
    lease_ = lease;
    next_ = std::min(next_, last_ + lease_ / 3);
    wake_.notify_all();
}
void LeaseRenewal::stop() noexcept
{
    std::lock_guard<std::mutex> lock(mutex_);
    stopped_ = true;
    wake_.notify_all();
}
void LeaseRenewal::join()
{
    stop();
    if(!thread_.joinable())
        return;
    // The last owner of the client context can only be dropped on this
    // thread if the context was never handed to its runtime; never join self.
    if(thread_.get_id() == std::this_thread::get_id())
        thread_.detach();
    else
        thread_.join();
}
bool LeaseRenewal::running() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return !stopped_;
}
void LeaseRenewal::loop(uint64_t epoch)
{
    std::unique_lock<std::mutex> lock(mutex_);
    auto current = [&] { return !stopped_ && epoch_ == epoch; };
    while(current())
    {
        // next_ moves earlier when a shorter lease arrives: wait again on the
        // new value after each wake.
        while(current() && Clock::now() < next_) wake_.wait_until(lock, next_);
        if(!current())
            return;
        auto client = client_;
        last_ = Clock::now();
        lock.unlock();
        auto held = list_();
        std::vector<StoryId> stories;
        stories.reserve(held.size());
        for(auto const& story: held) stories.push_back(story.story);
        auto reply = send_(client, stories);
        lock.lock();
        if(!current())
            return;
        next_ = last_ + lease_ / 3;
        if(!reply)
        {
            LOG_WARNING("[LeaseRenewal] ClientID={} renewal of {} stories was not sent or not answered",
                        client,
                        stories.size());
            continue;
        }
        int status = reply->getErrorCode();
        // CL_ERR_NO_CONNECTION: the Visor has no record of this client and
        // lists every story. Any other failure says nothing about the holds.
        if(status != CL_SUCCESS && status != CL_ERR_NO_CONNECTION)
        {
            LOG_WARNING("[LeaseRenewal] ClientID={} renewal refused: {}", client, status);
            continue;
        }
        if(status == CL_ERR_NO_CONNECTION && !reportedNoConnection_)
        {
            reportedNoConnection_ = true;
            LOG_WARNING("[LeaseRenewal] The Visor has no record of ClientID={}; its stories are no longer held. "
                        "Call Disconnect and then Connect to register the client again",
                        client);
        }
        // One pass over each list: after CL_ERR_NO_CONNECTION every held
        // story is listed.
        auto const& listed = reply->getNotHeld();
        std::unordered_set<StoryId> const notHeld(listed.begin(), listed.end());
        std::vector<HeldStory> lost;
        for(auto const& entry: held)
            if(notHeld.count(entry.story) != 0)
                lost.push_back(entry);
        if(lost.empty())
            continue;
        LOG_WARNING("[LeaseRenewal] ClientID={} no longer holds {} stories (status {})", client, lost.size(), status);
        lock.unlock();
        markNotHeld_(lost);
        lock.lock();
    }
}
} // namespace chronolog
