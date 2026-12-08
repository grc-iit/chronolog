#ifndef CHRONOLOG_GRAPHER_REG_CLIENT_H
#define CHRONOLOG_GRAPHER_REG_CLIENT_H
#include <chrono_monitor.h>
#include <GrapherRegistrationMsg.h>
#include <GrapherStatsMsg.h>
#include <private/RegistrySession.h>
namespace chronolog
{
class GrapherRegistryClient
{
public:
    static GrapherRegistryClient*
    CreateRegistryClient(thallium::engine& engine, std::string const& address, uint16_t provider)
    {
        auto owner = rpc::RpcBulkOwner::Find(engine.get_margo_instance());
        if(!owner)
            return nullptr;
        return CreateRegistryClient(owner,
                                    address,
                                    provider,
                                    rpc::RpcDeadline::after(std::chrono::milliseconds(owner->policy.startup_ms)));
    }
    static GrapherRegistryClient* CreateRegistryClient(std::shared_ptr<rpc::RpcBulkOwner> const& owner,
                                                       std::string const& address,
                                                       uint16_t provider,
                                                       rpc::RpcDeadline const& deadline,
                                                       std::shared_ptr<thallium::engine> const& sendingEngine = {})
    {
        auto session = rpc::RegistrySession::Create(owner, "grapher", address, provider, deadline, sendingEngine);
        return session ? new GrapherRegistryClient(std::move(session), owner->policy) : nullptr;
    }
    int send_register_msg(GrapherRegistrationMsg const& message)
    {
        return send_register_msg(message, rpc::RpcDeadline::after(std::chrono::milliseconds(policy_.attempt_ms)));
    }
    int send_register_msg(GrapherRegistrationMsg const& message,
                          rpc::RpcDeadline const& deadline,
                          volatile sig_atomic_t const* interrupt = nullptr)
    {
        return session_->send(rpc::RegistrySession::Register, message, deadline, true, interrupt);
    }
    int send_unregister_msg(GrapherIdCard const& id)
    {
        return send_unregister_msg(id, rpc::RpcDeadline::after(std::chrono::milliseconds(policy_.attempt_ms)));
    }
    int send_unregister_msg(GrapherIdCard const& id, rpc::RpcDeadline const& deadline)
    {
        return session_->send(rpc::RegistrySession::Unregister, id, deadline);
    }
    // Starts a stats message without waiting; main never waits for a stats
    // RPC before TERM. take_stats_reply() gives the visor's answer:
    // CL_SUCCESS, or CL_ERR_NOT_REGISTERED from a visor that does not know
    // this process.
    int start_stats_msg(GrapherStatsMsg const& message)
    {
        return session_->start(rpc::RegistrySession::Stats,
                               message,
                               rpc::RpcDeadline::after(std::chrono::milliseconds(policy_.attempt_ms)));
    }
    std::optional<rpc::RegistrySession::Reply> take_stats_reply()
    {
        return session_->take(rpc::RegistrySession::Stats);
    }
    // Registers again, without waiting, after the visor stopped knowing this
    // process; take_register_reply() gives the outcome.
    int start_register_again_msg(GrapherRegistrationMsg const& message)
    {
        return session_->start(rpc::RegistrySession::Register,
                               message,
                               rpc::RpcDeadline::after(std::chrono::milliseconds(policy_.attempt_ms)));
    }
    std::optional<rpc::RegistrySession::Reply> take_register_reply()
    {
        return session_->take(rpc::RegistrySession::Register);
    }
    ~GrapherRegistryClient() = default;

private:
    GrapherRegistryClient(std::shared_ptr<rpc::RegistrySession> session, RpcTimeoutPolicy policy)
        : session_(std::move(session))
        , policy_(policy)
    {}
    std::shared_ptr<rpc::RegistrySession> session_;
    RpcTimeoutPolicy const policy_;
};

// Puts the store's finished destroys (GrapherDataStore::finishedDestroys) in
// every stats message the client starts, and has the store forget them only
// when the visor answers that message with CL_SUCCESS. A stats message that
// gets no answer, or any other answer (a visor that does not know this
// grapher, or one shutting down), leaves them for the next one. Stands in for
// the client in pumpRegistration.
//
// It keeps one in-flight mark, so it relies on RegistrationMonitor never
// starting a stats message while another is in flight. The message it sends
// is built from the given message's id card and active story count only; any
// finished_destroys in the given message are replaced by the store's.
template <class Client, class Store>
class GrapherStatsReporter
{
public:
    GrapherStatsReporter(Client& client, Store& store)
        : client_(client)
        , store_(store)
    {}
    int start_stats_msg(GrapherStatsMsg const& message)
    {
        auto finished = store_.finishedDestroys();
        int const status = client_.start_stats_msg(GrapherStatsMsg(message.getGrapherIdCard(),
                                                                   message.getActiveStoryCount(),
                                                                   std::move(finished.stories)));
        if(status == CL_SUCCESS)
            inFlightUpTo_ = finished.upTo;
        return status;
    }
    std::optional<rpc::RegistrySession::Reply> take_stats_reply()
    {
        auto reply = client_.take_stats_reply();
        if(reply && inFlightUpTo_)
        {
            if(reply->answered && reply->status == CL_SUCCESS)
                store_.acknowledgeFinishedDestroys(*inFlightUpTo_);
            inFlightUpTo_.reset();
        }
        return reply;
    }
    template <class RegistrationMsg>
    int start_register_again_msg(RegistrationMsg const& message)
    {
        return client_.start_register_again_msg(message);
    }
    std::optional<rpc::RegistrySession::Reply> take_register_reply() { return client_.take_register_reply(); }

private:
    Client& client_;
    Store& store_;
    std::optional<uint64_t> inFlightUpTo_;
};
} // namespace chronolog
#endif
