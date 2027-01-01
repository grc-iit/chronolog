#ifndef CHRONOLOG_CLIENT_IMPL_H
#define CHRONOLOG_CLIENT_IMPL_H
#include "ClientRpcContext.h"
#include <chronolog_client.h>
#include <memory>
#include <mutex>
namespace chronolog
{
enum ClientMode
{
    WRITER_MODE = 0,
    READER_MODE = 1
};
class AcquireStoryResponseMsg;
class ChronologClientImpl
{
public:
    using Clock = rpc::RpcDeadline::Clock;
    static std::shared_ptr<ChronologClientImpl> GetClientImplInstance(ClientPortalServiceConf const&,
                                                                      ClientMode const&,
                                                                      ClientQueryServiceConf const&,
                                                                      ChronologTimer::RawSource = {});
    ChronologClientImpl(ChronologClientImpl const&) = delete;
    ChronologClientImpl& operator=(ChronologClientImpl const&) = delete;
    ~ChronologClientImpl();
    int SetRpcTimeoutPolicy(RpcTimeoutPolicy const&);
    int Connect(Clock::time_point = Clock::now());
    int Disconnect(Clock::time_point = Clock::now());
    ClientId client_id() const { return context_->clientId.load(std::memory_order_acquire); }
    int CreateChronicle(std::string const&, Clock::time_point = Clock::now());
    int DestroyChronicle(std::string const&, Clock::time_point = Clock::now());
    std::pair<int, StoryHandle*> AcquireStory(std::string const&, std::string const&, Clock::time_point = Clock::now());
    std::pair<int, StoryHandle*>
    AcquireExistingStory(std::string const&, std::string const&, Clock::time_point = Clock::now());
    int ReleaseStory(std::string const&, std::string const&, Clock::time_point = Clock::now());
    int DestroyStory(std::string const&, std::string const&, Clock::time_point = Clock::now());
    std::pair<int, std::vector<std::string>> ShowChronicles(Clock::time_point = Clock::now());
    std::pair<int, std::vector<std::string>> ShowStories(std::string const&, Clock::time_point = Clock::now());
    // The public call keeps the context independently of the Client facade.
    static TaskClaimReply
    claimTask(std::shared_ptr<ClientRpcContext>, TaskClaimRequest const&, bool takeOver, Clock::time_point);
    static TaskClaimReply extendTaskClaim(std::shared_ptr<ClientRpcContext>,
                                          std::string const&,
                                          std::string const&,
                                          uint64_t,
                                          uint64_t,
                                          std::optional<std::string> const&,
                                          Clock::time_point);
    static TaskClaimReply finishTaskClaim(std::shared_ptr<ClientRpcContext>,
                                          std::string const&,
                                          std::string const&,
                                          uint64_t,
                                          TaskClaimState,
                                          std::optional<EventId> const&,
                                          std::optional<std::string> const&,
                                          Clock::time_point);
    static TaskClaimReply releaseTaskClaim(std::shared_ptr<ClientRpcContext>,
                                           std::string const&,
                                           std::string const&,
                                           uint64_t,
                                           Clock::time_point);
    static TaskClaimList listTaskClaims(std::shared_ptr<ClientRpcContext>, TaskClaimQuery const&, Clock::time_point);
    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     std::vector<Event>&,
                     Clock::time_point = Clock::now());
    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     std::vector<Event>&,
                     ReplayInfo&,
                     Clock::time_point = Clock::now());
    int replay_story(ChronicleName const&,
                     StoryName const&,
                     uint64_t,
                     uint64_t,
                     EventPredicate const&,
                     Client::EventCallback,
                     Clock::time_point = Clock::now());
    int tail_story(ChronicleName const&,
                   StoryName const&,
                   TailPosition const&,
                   std::size_t,
                   EventPredicate const&,
                   std::vector<Event>&,
                   TailInfo&,
                   Clock::time_point = Clock::now());
    // Private producers: acquire while this facade is alive. Work retains the
    // actual context, never a facade/output buffer or an engine copy alone.
    std::shared_ptr<ClientRpcContext> context() const noexcept { return context_; }
    std::shared_ptr<rpc::RpcRuntime> runtime() const noexcept { return runtime_; }

private:
    friend class TaskClaims;
    enum class Action
    {
        Connect,
        Disconnect,
        CreateChronicle,
        DestroyChronicle,
        AcquireStory,
        AcquireExistingStory,
        ReleaseStory,
        DestroyStory,
        ShowChronicles,
        ShowStories
    };
    struct Reply
    {
        int status = CL_ERR_UNKNOWN;
        StoryHandle* handle = nullptr;
        std::vector<std::string> names;
        ClientId id = 0;
        std::shared_ptr<AcquireStoryResponseMsg> acquisition{};
        uint32_t leaseSecs = 0; // the Visor's lease, from a Connect reply
    };
    class Work;
    ChronologClientImpl(std::shared_ptr<ClientRpcContext>, std::shared_ptr<rpc::RpcRuntime>, bool);
    Reply invoke(Action, std::string const&, std::string const&, Clock::time_point);
    int replay_story_vector(ChronicleName const&,
                            StoryName const&,
                            uint64_t,
                            uint64_t,
                            EventPredicate const&,
                            std::vector<Event>&,
                            ReplayInfo*,
                            Clock::time_point started,
                            Clock::time_point cap = Clock::time_point::max());
    // Reader-mode admission shared by ReplayStory and TailStory: native lease,
    // reader mode, optional callback check, policy snapshot, replay deadline
    // and reader admission. Invoke runs only after those succeed.
    template <typename Invoke>
    int withReaderCall(Clock::time_point started,
                       bool checkCallback,
                       Client::EventCallback const* callback,
                       Invoke&& invoke,
                       Clock::time_point cap = Clock::time_point::max());
    static MetadataOperationState::Kind mutationKind(Action);
    static bool acquires(Action action)
    {
        return action == Action::AcquireStory || action == Action::AcquireExistingStory;
    }
    static std::mutex factoryMutex_;
    static std::weak_ptr<ClientRpcContext> instance_;
    std::shared_ptr<ClientRpcContext> context_;
    std::shared_ptr<rpc::RpcRuntime> runtime_;
    bool facadeAdmitted_;
};
} // namespace chronolog
#endif
