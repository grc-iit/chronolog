#ifndef CHRONOLOG_RPC_CALL_STATE_H
#define CHRONOLOG_RPC_CALL_STATE_H
#include <private/RpcPostedCall.h>
#include <margo.h>
#include <thallium.hpp>
#include <thallium/proc_object.hpp>
#include <optional>
#include <stdexcept>
#include <tuple>
namespace chronolog::rpc
{
// Per charged work, never a shared route descriptor or an engine owner. The
// containing work retains its actual engine owner and arguments until cleanup.
class RpcCallState
{
public:
    using Call = decltype(std::declval<thallium::remote_procedure>().on(std::declval<thallium::provider_handle>()));
    RpcCallState() = default;
    RpcCallState(RpcCallState const&) = delete;
    RpcCallState& operator=(RpcCallState const&) = delete;
    void bind(thallium::engine& engine,
              thallium::remote_procedure const& remote,
              std::string const& address,
              uint16_t provider)
    {
        checkEmpty();
        endpoint_.emplace(engine.lookup(address));
        bindPeer(remote, provider);
    }
    void bind(thallium::remote_procedure const& remote, thallium::endpoint const& endpoint, uint16_t provider)
    {
        checkEmpty();
        endpoint_.emplace(endpoint);
        bindPeer(remote, provider);
    }
    Call& callable() { return call_.value(); }
    // The untimed forward passes a zero timeout, so Margo arms no timer.
    // The charged worker can cancel after the post. waitPostedRpc keeps the
    // handle and encode state alive through the completion callback.
    uint64_t
    forwardBulkUntil(thallium::engine& engine, hg_id_t rpcId, thallium::bulk& source, PostedRpcDeadline const& bound)
    {
        if(!endpoint_ || !provider_)
            throw std::logic_error("Cannot forward an unbound bulk RPC");
        margo_instance_id const mid = engine.get_margo_instance();
        hg_handle_t handle = HG_HANDLE_NULL;
        hg_return_t rc = margo_create(mid, endpoint_->get_addr(), rpcId, &handle);
        if(rc != HG_SUCCESS)
            throw std::runtime_error("margo_create failed for a bulk forward");
        struct Handle
        {
            hg_handle_t handle;
            ~Handle()
            {
                if(handle != HG_HANDLE_NULL)
                    margo_destroy(handle);
            }
        } owned{handle};
        auto args = std::make_tuple(std::cref(source));
        std::tuple<> context;
        thallium::meta_proc_fn encode = [&args, mid, &context](hg_proc_t proc)
        { return thallium::proc_object_encode(proc, args, mid, context); };
        margo_request request = nullptr;
        rc = margo_provider_iforward(*provider_,
                                     handle,
                                     const_cast<void*>(static_cast<void const*>(&encode)),
                                     &request);
        if(rc != HG_SUCCESS)
            throw std::runtime_error("margo_provider_iforward failed");
        rc = waitPostedRpc(request, handle, bound);
        if(rc == HG_CANCELED)
            throw std::runtime_error("bulk forward cancelled at its deadline");
        if(rc != HG_SUCCESS)
            throw std::runtime_error("bulk forward failed");
        std::tuple<uint64_t> decoded{};
        thallium::meta_proc_fn decode = [&decoded, mid, &context](hg_proc_t proc)
        { return thallium::proc_object_decode(proc, decoded, mid, context); };
        rc = margo_get_output(handle, &decode);
        if(rc != HG_SUCCESS)
            throw std::runtime_error("bulk forward reply could not be decoded");
        rc = margo_free_output(handle, &decode);
        if(rc != HG_SUCCESS)
            throw std::runtime_error("bulk forward reply could not be freed");
        return std::get<0>(decoded);
    }
    // Only after a fully decoded known reply, on the charged worker. Unknown
    // work retains every native field; its destructor is not a settlement fence.
    void clearKnown()
    {
        call_.reset();
        peer_.reset();
        endpoint_.reset();
        provider_.reset();
    }

private:
    void checkEmpty() const
    {
        if(call_)
            throw std::logic_error("Cannot replace an unsettled RPC callable");
    }
    void bindPeer(thallium::remote_procedure const& remote, uint16_t provider)
    {
        peer_.emplace(*endpoint_, provider);
        call_.emplace(remote.on(*peer_));
        provider_ = provider;
    }
    std::optional<thallium::endpoint> endpoint_;
    std::optional<thallium::provider_handle> peer_;
    std::optional<Call> call_;
    std::optional<uint16_t> provider_;
};
} // namespace chronolog::rpc
#endif
