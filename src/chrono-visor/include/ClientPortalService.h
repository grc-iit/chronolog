#ifndef CLIENT_PORTAL_SERVICE_H
#define CLIENT_PORTAL_SERVICE_H
#include <VisorClientPortal.h>
#include <TaskClaimWire.h>
#include <chrono_monitor.h>
#include <private/RpcBulkLifetime.h>
#include <private/RpcReply.h>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>
namespace chronolog
{
// The answer to a client that has gone may never complete, and the visor's
// stop waits for every task claim call. The largest list, 1,000 claims with
// texts of full length, needs a small part of this time; shutdown_ms is 30 s.
inline constexpr std::chrono::milliseconds kTaskClaimAnswerLimit{2000};

// False when the answer was not sent. The catalog keeps the change: the client
// sees no answer and repeats its request.
template <typename Reply>
bool respondToTaskClaim(thallium::request const& request, Reply const& reply) noexcept
{
    try
    {
        return rpc::respondWithin(request, reply, kTaskClaimAnswerLimit) == HG_SUCCESS;
    }
    catch(...)
    {
        return false;
    }
}

class ClientPortalService: public thallium::provider<ClientPortalService>
{
public:
    static ClientPortalService*
    CreateClientPortalService(thallium::engine& engine, uint16_t id, std::shared_ptr<VisorClientPortal::Core> core)
    {
        auto service = new ClientPortalService(engine, id, core);
        service->legacyCore_ = std::move(core);
        service->legacy_ = true;
        service->registerProcedures();
        engine.push_finalize_callback(service, [service] { delete service; });
        return service;
    }
    static ClientPortalService* CreateOwned(thallium::engine& engine,
                                            uint16_t id,
                                            std::shared_ptr<VisorClientPortal::Core> const& core,
                                            std::shared_ptr<ClientPortalService>& root)
    {
        if(root)
            throw std::logic_error("Portal provider already exists for this MID");
        root.reset(new ClientPortalService(engine, id, core));
        root->registerProcedures(); // Retain partial registration before exposure.
        return root.get();
    }
    ~ClientPortalService()
    {
        if(legacy_)
            get_engine().pop_finalize_callback(this);
        // Engine finalization fences both sets of handlers before these joins.
        if(!renewalStream_->is_null())
        {
            try
            {
                renewalStream_->join();
            }
            catch(std::exception const&)
            {}
        }
        if(!taskClaimStream_->is_null())
        {
            try
            {
                taskClaimStream_->join();
            }
            catch(std::exception const&)
            {}
        }
    }

private:
    ClientPortalService(thallium::engine& engine, uint16_t id, std::shared_ptr<VisorClientPortal::Core> c)
        : thallium::provider<ClientPortalService>(engine, id)
        , core_(std::move(c))
    {}
    void registerProcedures()
    {
        // Renewals run on a stream of their own. The two handler streams of
        // the portal's engine each hold a control request until its work ends,
        // up to control_ms behind operationMutex; a renewal queued behind them
        // would time out on the client. A renewal takes no slot and no lock
        // but the lease table's.
        try
        {
            renewalPool_ = thallium::pool::create(thallium::pool::access::mpmc, thallium::pool::kind::fifo_wait);
            renewalStream_ = thallium::xstream::create(thallium::scheduler::predef::basic_wait, *renewalPool_);
            define("RenewAcquisitions", &ClientPortalService::RenewAcquisitions, *renewalPool_);
        }
        catch(std::exception const& e)
        {
            LOG_ERROR("[ClientPortalService] Cannot start the renewal stream ({}); renewals share the handler streams",
                      e.what());
            renewalStream_ = thallium::managed<thallium::xstream>();
            renewalPool_ = thallium::managed<thallium::pool>();
            define("RenewAcquisitions", &ClientPortalService::RenewAcquisitions);
        }
        // Catalog writes may wait for disk. Keep them off the renewal stream.
        try
        {
            taskClaimPool_ = thallium::pool::create(thallium::pool::access::mpmc, thallium::pool::kind::fifo_wait);
            taskClaimStream_ = thallium::xstream::create(thallium::scheduler::predef::basic_wait, *taskClaimPool_);
        }
        catch(std::exception const& e)
        {
            LOG_ERROR("[ClientPortalService] Cannot start the task claim stream ({}); task claims share the handler "
                      "streams",
                      e.what());
            taskClaimPool_ = thallium::managed<thallium::pool>();
        }
        // A null pool selects the engine's shared handler pool.
        define("ClaimTask", &ClientPortalService::ClaimTask, *taskClaimPool_);
        define("ExtendTaskClaim", &ClientPortalService::ExtendTaskClaim, *taskClaimPool_);
        define("FinishTaskClaim", &ClientPortalService::FinishTaskClaim, *taskClaimPool_);
        define("ReleaseTaskClaim", &ClientPortalService::ReleaseTaskClaim, *taskClaimPool_);
        define("TakeOverTaskClaim", &ClientPortalService::TakeOverTaskClaim, *taskClaimPool_);
        define("ListTaskClaims", &ClientPortalService::ListTaskClaims, *taskClaimPool_);
        define("Connect", &ClientPortalService::Connect);
        define("Disconnect", &ClientPortalService::Disconnect);
        define("CreateChronicle", &ClientPortalService::CreateChronicle);
        define("DestroyChronicle", &ClientPortalService::DestroyChronicle);
        define("AcquireStory", &ClientPortalService::AcquireStory);
        define("AcquireExistingStory", &ClientPortalService::AcquireExistingStory);
        define("ReleaseStory", &ClientPortalService::ReleaseStory);
        define("DestroyStory", &ClientPortalService::DestroyStory);
        define("ShowChronicles", &ClientPortalService::ShowChronicles);
        define("ShowStories", &ClientPortalService::ShowStories);
    }
    void Connect(thallium::request const& r, uint32_t account, ClientId id, uint32_t version)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::Connect, id, "", "", account, version);
    }
    void Disconnect(thallium::request const& r, ClientId id)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::Disconnect, id);
    }
    void CreateChronicle(thallium::request const& r, ClientId id, std::string const& name)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::CreateChronicle, id, name);
    }
    void DestroyChronicle(thallium::request const& r, ClientId id, std::string const& name)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::DestroyChronicle, id, name);
    }
    void AcquireStory(thallium::request const& r, ClientId id, std::string const& name, std::string const& story)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::Acquire, id, name, story);
    }
    void
    AcquireExistingStory(thallium::request const& r, ClientId id, std::string const& name, std::string const& story)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::AcquireExisting, id, name, story);
    }
    void ReleaseStory(thallium::request const& r, ClientId id, std::string const& name, std::string const& story)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::Release, id, name, story);
    }
    void DestroyStory(thallium::request const& r, ClientId id, std::string const& name, std::string const& story)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::DestroyStory, id, name, story);
    }
    void ShowChronicles(thallium::request const& r, ClientId id)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::ShowChronicles, id);
    }
    void ShowStories(thallium::request const& r, ClientId id, std::string const& name)
    {
        if(auto core = core_.lock())
            core->Dispatch(r, VisorControlAction::ShowStories, id, name);
    }
    void RenewAcquisitions(thallium::request const& r, ClientId id, std::vector<StoryId> const& stories)
    {
        auto core = core_.lock();
        rpc::respond(r, core ? core->Renew(id, stories) : RenewAcquisitionsResponseMsg(CL_ERR_SHUTDOWN_INCOMPLETE, {}));
    }
    template <typename Reply = TaskClaimReply, typename Handler, typename... Args>
    void dispatchTaskClaim(thallium::request const& r, Handler handler, Args const&... args)
    {
        if(auto core = core_.lock())
        {
            ((*core).*handler)(r, args...);
        }
        else
        {
            Reply reply;
            reply.status = CL_ERR_SHUTDOWN_INCOMPLETE;
            respondToTaskClaim(r, reply);
        }
    }
    void startTaskClaim(thallium::request const& r, ClientId id, TaskClaimRequest const& claim, bool takeOver)
    {
        if(auto core = core_.lock())
        {
            core->ClaimTask(r, id, claim, takeOver);
        }
        else
        {
            TaskClaimReply reply;
            reply.status = CL_ERR_SHUTDOWN_INCOMPLETE;
            reply.request_id = claim.request_id;
            respondToTaskClaim(r, reply);
        }
    }
    void ClaimTask(thallium::request const& r, ClientId id, TaskClaimRequest const& claim)
    {
        startTaskClaim(r, id, claim, false);
    }
    void ExtendTaskClaim(thallium::request const& r,
                         ClientId id,
                         std::string const& chronicle,
                         std::string const& task,
                         uint64_t number,
                         uint64_t seconds,
                         TaskClaimWireNote const& note)
    {
        dispatchTaskClaim(r,
                          &VisorClientPortal::Core::ExtendTaskClaim,
                          id,
                          chronicle,
                          task,
                          number,
                          seconds,
                          note.value);
    }
    void FinishTaskClaim(thallium::request const& r,
                         ClientId id,
                         std::string const& chronicle,
                         std::string const& task,
                         uint64_t number,
                         TaskClaimState state,
                         TaskClaimWireResult const& result,
                         TaskClaimWireNote const& note)
    {
        dispatchTaskClaim(r,
                          &VisorClientPortal::Core::FinishTaskClaim,
                          id,
                          chronicle,
                          task,
                          number,
                          state,
                          result.value,
                          note.value);
    }
    void ReleaseTaskClaim(thallium::request const& r,
                          ClientId id,
                          std::string const& chronicle,
                          std::string const& task,
                          uint64_t number)
    {
        dispatchTaskClaim(r, &VisorClientPortal::Core::ReleaseTaskClaim, id, chronicle, task, number);
    }
    void TakeOverTaskClaim(thallium::request const& r, ClientId id, TaskClaimRequest const& claim)
    {
        startTaskClaim(r, id, claim, true);
    }
    void ListTaskClaims(thallium::request const& r, ClientId id, TaskClaimQuery const& query)
    {
        dispatchTaskClaim<TaskClaimList>(r, &VisorClientPortal::Core::ListTaskClaims, id, query);
    }
    std::weak_ptr<VisorClientPortal::Core> core_;
    thallium::managed<thallium::pool> renewalPool_;
    thallium::managed<thallium::xstream> renewalStream_;
    thallium::managed<thallium::pool> taskClaimPool_;
    thallium::managed<thallium::xstream> taskClaimStream_;
    std::shared_ptr<VisorClientPortal::Core> legacyCore_;
    bool legacy_ = false;
};
} // namespace chronolog
#endif
