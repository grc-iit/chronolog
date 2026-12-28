#ifndef CLIENT_PORTAL_SERVICE_H
#define CLIENT_PORTAL_SERVICE_H
#include <VisorClientPortal.h>
#include <chrono_monitor.h>
#include <private/RpcReply.h>
#include <thallium/serialization/stl/string.hpp>
#include <thallium/serialization/stl/vector.hpp>
namespace chronolog
{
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
        // The provider goes after the engine's finalize, so no renewal is
        // dispatched any more; one under way finishes before the join returns.
        if(!renewalStream_->is_null())
        {
            try
            {
                renewalStream_->join();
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
    std::weak_ptr<VisorClientPortal::Core> core_;
    thallium::managed<thallium::pool> renewalPool_;
    thallium::managed<thallium::xstream> renewalStream_;
    std::shared_ptr<VisorClientPortal::Core> legacyCore_;
    bool legacy_ = false;
};
} // namespace chronolog
#endif
