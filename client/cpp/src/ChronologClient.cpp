#include "ChronologClientImpl.h"

#include <set>

chronolog::Client::Client(chronolog::ClientPortalServiceConf const& visorClientPortalServiceConf)
{
    chronologClientImpl =
            chronolog::ChronologClientImpl::GetClientImplInstance(visorClientPortalServiceConf,
                                                                  chronolog::WRITER_MODE,
                                                                  chronolog::ClientQueryServiceConf{"", "", 0, 0});
}

chronolog::Client::Client(chronolog::ClientPortalServiceConf const& visorClientPortalServiceConf,
                          chronolog::ClientQueryServiceConf const& clientQueryServiceConf)
{
    chronologClientImpl = chronolog::ChronologClientImpl::GetClientImplInstance(visorClientPortalServiceConf,
                                                                                chronolog::READER_MODE,
                                                                                clientQueryServiceConf);
}

chronolog::Client::~Client() = default;

int chronolog::Client::SetRpcTimeoutPolicy(RpcTimeoutPolicy const& policy)
{
    return chronologClientImpl->SetRpcTimeoutPolicy(policy);
}

int chronolog::Client::Connect() { return chronologClientImpl->Connect(chronolog::rpc::RpcDeadline::Clock::now()); }

int chronolog::Client::Disconnect()
{
    return chronologClientImpl->Disconnect(chronolog::rpc::RpcDeadline::Clock::now());
}

chronolog::ClientId chronolog::Client::client_id() const { return chronologClientImpl->client_id(); }

int chronolog::Client::CreateChronicle(std::string const& chronicle_name)
{
    return chronologClientImpl->CreateChronicle(chronicle_name, chronolog::rpc::RpcDeadline::Clock::now());
}

int chronolog::Client::DestroyChronicle(std::string const& chronicle_name)
{
    return chronologClientImpl->DestroyChronicle(chronicle_name, chronolog::rpc::RpcDeadline::Clock::now());
}

std::pair<int, chronolog::StoryHandle*> chronolog::Client::AcquireStory(std::string const& chronicle_name,
                                                                        std::string const& story_name)
{
    return chronologClientImpl->AcquireStory(chronicle_name, story_name, chronolog::rpc::RpcDeadline::Clock::now());
}

std::pair<int, chronolog::StoryHandle*> chronolog::Client::AcquireExistingStory(std::string const& chronicle_name,
                                                                                std::string const& story_name)
{
    return chronologClientImpl->AcquireExistingStory(chronicle_name,
                                                     story_name,
                                                     chronolog::rpc::RpcDeadline::Clock::now());
}

int chronolog::Client::ReleaseStory(std::string const& chronicle_name, std::string const& story_name)
{
    return chronologClientImpl->ReleaseStory(chronicle_name, story_name, chronolog::rpc::RpcDeadline::Clock::now());
}

int chronolog::Client::DestroyStory(std::string const& chronicle_name, std::string const& story_name)
{
    return chronologClientImpl->DestroyStory(chronicle_name, story_name, chronolog::rpc::RpcDeadline::Clock::now());
}

std::pair<int, std::vector<std::string>> chronolog::Client::ShowChronicles()
{
    return chronologClientImpl->ShowChronicles(chronolog::rpc::RpcDeadline::Clock::now());
}

std::pair<int, std::vector<std::string>> chronolog::Client::ShowStories(std::string const& chronicle_name)
{
    return chronologClientImpl->ShowStories(chronicle_name, chronolog::rpc::RpcDeadline::Clock::now());
}

chronolog::TaskClaimReply chronolog::Client::ClaimTask(TaskClaimRequest const& request)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::claimTask(chronologClientImpl->context(), request, false, started);
}

chronolog::TaskClaimReply chronolog::Client::ExtendTaskClaim(std::string const& chronicle,
                                                             std::string const& task,
                                                             uint64_t number,
                                                             uint64_t seconds,
                                                             std::optional<std::string> const& note)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::extendTaskClaim(chronologClientImpl->context(),
                                                chronicle,
                                                task,
                                                number,
                                                seconds,
                                                note,
                                                started);
}

chronolog::TaskClaimReply chronolog::Client::FinishTaskClaim(std::string const& chronicle,
                                                             std::string const& task,
                                                             uint64_t number,
                                                             TaskClaimState outcome,
                                                             std::optional<EventId> const& result,
                                                             std::optional<std::string> const& note)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::finishTaskClaim(chronologClientImpl->context(),
                                                chronicle,
                                                task,
                                                number,
                                                outcome,
                                                result,
                                                note,
                                                started);
}

chronolog::TaskClaimReply
chronolog::Client::ReleaseTaskClaim(std::string const& chronicle, std::string const& task, uint64_t number)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::releaseTaskClaim(chronologClientImpl->context(), chronicle, task, number, started);
}

chronolog::TaskClaimReply chronolog::Client::TakeOverTaskClaim(TaskClaimRequest const& request)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::claimTask(chronologClientImpl->context(), request, true, started);
}

chronolog::TaskClaimList chronolog::Client::ListTaskClaims(TaskClaimQuery const& query)
{
    auto started = rpc::RpcDeadline::Clock::now();
    return ChronologClientImpl::listTaskClaims(chronologClientImpl->context(), query, started);
}


int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   std::vector<chronolog::Event>& event_series)
{
    return ReplayStory(chronicle_name, story_name, start_time, end_time, {}, event_series);
}

int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   chronolog::EventPredicate const& predicate,
                                   std::vector<chronolog::Event>& event_series)
{
    auto started = chronolog::rpc::RpcDeadline::Clock::now();
    return chronologClientImpl
            ->replay_story(chronicle_name, story_name, start_time, end_time, predicate, event_series, started);
}

int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   std::vector<chronolog::Event>& event_series,
                                   chronolog::ReplayInfo& info)
{
    return ReplayStory(chronicle_name, story_name, start_time, end_time, {}, event_series, info);
}

int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   chronolog::EventPredicate const& predicate,
                                   std::vector<chronolog::Event>& event_series,
                                   chronolog::ReplayInfo& info)
{
    auto started = chronolog::rpc::RpcDeadline::Clock::now();
    return chronologClientImpl
            ->replay_story(chronicle_name, story_name, start_time, end_time, predicate, event_series, info, started);
}

int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   chronolog::Client::EventCallback callback)
{
    return ReplayStory(chronicle_name, story_name, start_time, end_time, {}, std::move(callback));
}

int chronolog::Client::ReplayStory(std::string const& chronicle_name,
                                   std::string const& story_name,
                                   uint64_t start_time,
                                   uint64_t end_time,
                                   chronolog::EventPredicate const& predicate,
                                   chronolog::Client::EventCallback callback)
{
    auto started = chronolog::rpc::RpcDeadline::Clock::now();
    return chronologClientImpl
            ->replay_story(chronicle_name, story_name, start_time, end_time, predicate, std::move(callback), started);
}

int chronolog::Client::TailStory(std::string const& chronicle_name,
                                 std::string const& story_name,
                                 chronolog::TailPosition const& after,
                                 std::size_t max_events,
                                 std::vector<chronolog::Event>& event_series,
                                 chronolog::TailInfo& info)
{
    return TailStory(chronicle_name, story_name, after, max_events, {}, event_series, info);
}

int chronolog::Client::TailStory(std::string const& chronicle_name,
                                 std::string const& story_name,
                                 chronolog::TailPosition const& after,
                                 std::size_t max_events,
                                 chronolog::EventPredicate const& predicate,
                                 std::vector<chronolog::Event>& event_series,
                                 chronolog::TailInfo& info)
{
    auto started = chronolog::rpc::RpcDeadline::Clock::now();
    return chronologClientImpl
            ->tail_story(chronicle_name, story_name, after, max_events, predicate, event_series, info, started);
}

int chronolog::Client::FindLinksTo(std::string const& chronicle,
                                   std::string const& story,
                                   std::vector<EventId> const& targets,
                                   std::string const& type,
                                   uint64_t start,
                                   uint64_t end,
                                   std::vector<FoundLink>& found,
                                   ReplayInfo& info)
{
    std::vector<FoundLink> matches;
    ReplayInfo replayInfo;
    // The input names can refer to either output from a previous call.
    auto finish = [&](int status)
    {
        replayInfo.status = status;
        found = std::move(matches);
        info = std::move(replayInfo);
        return status;
    };

    EventPredicate predicate;
    predicate.links.push_back({type, std::nullopt});
    if(predicate.validate() != CL_SUCCESS)
        return finish(CL_ERR_INVALID_ARG);

    if(targets.empty())
        return finish(CL_SUCCESS);

    EventFields fields;
    fields.links.push_back({type, {}});
    for(auto const& target: targets)
    {
        fields.links.front().target = target;
        if(checkEventFields(fields) != CL_SUCCESS)
            return finish(CL_ERR_INVALID_ARG);
    }

    std::set<EventId> const wanted(targets.begin(), targets.end());
    if(wanted.size() == 1)
        predicate.links.front().target = *wanted.begin();

    std::vector<Event> events;
    int const status = ReplayStory(chronicle, story, start, end, predicate, events, replayInfo);
    for(auto& stored: events)
    {
        auto const event = std::move(stored);
        for(auto const& link: event.fields().links)
        {
            if(link.type == type && wanted.count(link.target))
                matches.push_back(
                        {{chronicle, story, event.time(), event.client_id(), event.index()}, link.type, link.target});
        }
    }
    return finish(status);
}
