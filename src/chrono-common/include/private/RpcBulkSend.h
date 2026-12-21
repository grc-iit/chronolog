#ifndef CHRONOLOG_RPC_BULK_SEND_H
#define CHRONOLOG_RPC_BULK_SEND_H
#include <RpcRuntime.h>
#include <chronolog_errcode.h>
#include <ChunkReceipt.h>
#include <ServiceId.h>
#include <thallium/serialization/stl/string.hpp>
#include <private/RpcCallState.h>
#include <private/RpcBulkLifetime.h>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
namespace chronolog::rpc
{
// The bytes a bulk send exposes: owned by this send, or shared read-only with
// other sends of the same data, such as the one serialized copy of a keeper
// partial chunk that its player and grapher sends and every retry use.
class BulkPayload
{
public:
    BulkPayload() = default;
    BulkPayload(std::string bytes)
        : bytes_(std::make_shared<std::string const>(std::move(bytes)))
    {}
    BulkPayload(std::shared_ptr<std::string const> bytes)
        : bytes_(std::move(bytes))
    {}
    bool empty() const noexcept { return !bytes_ || bytes_->empty(); }
    std::size_t size() const noexcept { return bytes_ ? bytes_->size() : 0; }
    // Exposed read-only; the cast is for the registration API only.
    void* data() const noexcept { return bytes_ ? const_cast<char*>(bytes_->data()) : nullptr; }
    void reset() noexcept { bytes_.reset(); }

private:
    std::shared_ptr<std::string const> bytes_;
};

template <class Reply>
struct BulkReplyState
{
    std::atomic<bool> known{false};
    int status = CL_ERR_OUTCOME_UNCONFIRMED;
    Reply reply{};
};
// One attempt. A send with no retain function stays untimed: the runtime's
// waiter can expire while this continuation is still inside the forward, and
// that in-flight call keeps its slot. A send that can park (retain is set)
// posts with margo_provider_iforward and cancels with HG_Cancel after its
// forward deadline, then waits until Mercury has finished with the handle.
// A decoded reply means the peer finished with the source before it
// responded. A forward that returns by throwing or by cancellation has
// finished this call, but a transport error does not prove a live peer will
// not read the source: when retain accepts the exposed source, the
// registration and the bytes move to the owner and the reply only returns
// the slot and the permit. Without retain, or if retain declines or throws,
// the work keeps ownership and stays quarantined with the source. The hold
// keeps at most 64 sources and 64 MiB. A reply larger than 64 MiB, or a
// park after the hold is full or released, is declined: the slot and the
// permit stay quarantined for the life of the player, because freeing the
// registration does not wait for a read the provider has already queued.
template <class Reply>
class BulkSendWork final: public OwnedRpcWork<Reply>
{
public:
    BulkSendWork(std::shared_ptr<void> owner,
                 thallium::engine& engine,
                 thallium::remote_procedure remote,
                 std::function<int(RpcDeadline const&)> provision,
                 ServiceId route,
                 BulkPayload payload,
                 BulkPermits::Permit permit,
                 ServiceId reporter = {},
                 std::shared_ptr<BulkReplyState<Reply>> state = {},
                 std::function<BulkPayload()> prepare = {},
                 std::function<void()> afterKnown = {},
                 uint32_t checksum = 0)
        : owner_(std::move(owner))
        , engine_(engine)
        , remote_(std::move(remote))
        , provision_(std::move(provision))
        , route_(std::move(route))
        , permit_(std::move(permit))
        , prepare_(std::move(prepare))
        , payload_(std::move(payload))
        , reporter_(std::move(reporter))
        , state_(std::move(state))
        , afterKnown_(std::move(afterKnown))
        , checksum_(checksum)
    {}
    // Playback only. A thrown or timed-out forward attempts to park the
    // registration and the bytes here; if retain returns true, the reply
    // releases the slot and the permit. If retain declines or throws (or
    // allocation fails), ownership stays on this work and it is quarantined
    // with its permit. A chunk send leaves this empty and stays quarantined.
    // Cannot be paired with BulkReplyState, which tracks known remote
    // outcomes for deduplication.
    void parkOn(std::function<bool(std::shared_ptr<void>, std::size_t)> retain)
    {
        if(retain && state_)
            throw std::logic_error("BulkSendWork::parkOn cannot be used with BulkReplyState");
        retain_ = std::move(retain);
    }
    // Playback only. The invoke waiter keeps the reservation deadline. This
    // bound is the one the posted forward waits for before HG_Cancel.
    void boundForwardUntil(PostedRpcDeadline deadline) { forwardBound_ = std::move(deadline); }
    ~BulkSendWork() override
    {
        // Reserved submission can expire without run(). Cleanup is worker-
        // owned too, and must resolve that definitely undispatched outcome.
        if(state_ && !dispatched_ && !state_->known.load(std::memory_order_acquire))
        {
            state_->status = CL_ERR_DEADLINE_EXCEEDED;
            state_->known.store(true, std::memory_order_release);
        }
        if(afterKnown_)
            afterKnown_();
    }
    RpcResult<Reply> run(OperationContext& operation) override
    {
        try
        {
            if(prepare_)
            {
                payload_ = prepare_();
                prepare_ = {};
            }
            if(payload_.empty())
                return knownFailure(CL_ERR_INVALID_ARG);
            if(operation.deadline().expired())
                return knownFailure(CL_ERR_DEADLINE_EXCEEDED);
            int status = provision_(operation.deadline());
            if(status != CL_SUCCESS)
                return knownFailure(status);
            std::string address;
            route_.get_service_as_string(address);
            call_.bind(engine_, remote_, address, route_.getProviderId());
            if(operation.deadline().expired())
                return knownFailure(CL_ERR_DEADLINE_EXCEEDED);
            bulk_.emplace(engine_.expose({{payload_.data(), payload_.size()}}, thallium::bulk_mode::read_only));
            if(!operation.tryBeginDispatch())
                return knownFailure(CL_ERR_DEADLINE_EXCEEDED);
            dispatched_ = true;
            Reply reply;
            if constexpr(std::is_same_v<Reply, ChunkReceipt>)
                reply = call_.callable()(*bulk_, reporter_, checksum_);
            else if(retain_)
            {
                PostedRpcDeadline const fallback{operation.deadline()};
                auto const& bound = forwardBound_ ? *forwardBound_ : fallback;
                reply = call_.forwardBulkUntil(engine_, remote_.id(), *bulk_, bound);
            }
            else
                reply = call_.callable()(*bulk_);
            // Every peer branch replying here must finish all source access
            // before sending its existing scalar/ChunkReceipt wire response.
            auto bytes = [&]
            {
                if constexpr(std::is_same_v<Reply, ChunkReceipt>)
                    return reply.bytes;
                else
                    return reply;
            }();
            int result = bytes == payload_.size() ? static_cast<int>(CL_SUCCESS)
                                                  : static_cast<int>(CL_ERR_STORY_CHUNK_EXTRACTION);
            // A busy receiver pulled nothing and says so.
            if constexpr(std::is_same_v<Reply, ChunkReceipt>)
                if(reply.status != 0)
                    result = reply.status;
            call_.clearKnown();
            bulk_.reset();
            payload_.reset();
            if(state_)
            {
                state_->reply = reply;
                state_->status = result;
                state_->known.store(true, std::memory_order_release);
            }
            return {result, true, std::move(reply)};
        }
        catch(...)
        {
            if(!dispatched_)
                return knownFailure(CL_ERR_UNKNOWN);
            // callable() throws only after the Margo forward has returned.
            // An untimed send uses margo_provider_forward. A send that can
            // park posts with margo_provider_iforward and returns only after
            // HG_Cancel, when needed, and margo_wait have finished with the
            // handle. Mercury then holds no reference to this handle. That
            // does not cover the registration: a transport error or a timeout
            // with no response leaves a live peer free to reconnect and read,
            // and fi_close of the memory region does not wait for a read the
            // provider has already queued. A playback send attempts to park the
            // registration and the bytes on the owner, then replies so this
            // slot and its permit are released. The owner drops them after
            // margo_finalize_and_wait, while Mercury is still there,
            // deregistering the bulk handle before freeing the bytes. If
            // parking fails (hold full/closed or allocation failure), ownership
            // stays on this work and it is quarantined with its permit.
            // clearKnown() is not called. A chunk send passes no retain
            // function: it returns no reply, so this work and the source stay
            // quarantined and the chunk is not sent again.
            if(retain_)
            {
                struct Exposed
                {
                    // Deregister the Mercury bulk handle before freeing the
                    // backing bytes; both declaration order and the destructor
                    // enforce this.
                    BulkPayload bytes;
                    std::optional<thallium::bulk> registration;

                    ~Exposed() noexcept
                    {
                        registration.reset();
                        bytes.reset();
                    }
                };
                static_assert(std::is_nothrow_move_assignable_v<BulkPayload>);
                static_assert(std::is_nothrow_move_constructible_v<thallium::bulk>);
                std::size_t const payloadBytes = payload_.size();
                std::shared_ptr<Exposed> exposed;
                try
                {
                    exposed = std::make_shared<Exposed>();
                }
                catch(...)
                {
                    return {CL_ERR_OUTCOME_UNCONFIRMED, true, std::nullopt};
                }
                exposed->bytes = std::move(payload_);
                if(bulk_)
                {
                    exposed->registration.emplace(std::move(*bulk_));
                    bulk_.reset();
                }
                bool parked = false;
                try
                {
                    parked = retain_(exposed, payloadBytes);
                }
                catch(...)
                {
                    parked = false;
                }
                if(parked)
                    return {CL_ERR_OUTCOME_UNCONFIRMED, true, Reply{}};
                // Parking was declined (hold full/closed) or threw. Restore
                // ownership before exposed is destroyed so neither the
                // registration nor the bytes are freed; RpcRuntime quarantines
                // this work and its permit.
                if(exposed.use_count() == 1)
                {
                    payload_ = std::move(exposed->bytes);
                    if(exposed->registration)
                    {
                        bulk_.emplace(std::move(*exposed->registration));
                        exposed->registration.reset();
                    }
                }
                return {CL_ERR_OUTCOME_UNCONFIRMED, true, std::nullopt};
            }
            return {CL_ERR_OUTCOME_UNCONFIRMED, true, std::nullopt};
        }
    }

private:
    RpcResult<Reply> knownFailure(int status)
    {
        if(state_)
        {
            state_->status = status;
            state_->known.store(true, std::memory_order_release);
        }
        return {status, false, std::nullopt};
    }
    std::shared_ptr<void> owner_;
    thallium::engine& engine_;
    thallium::remote_procedure remote_;
    std::function<int(RpcDeadline const&)> provision_;
    ServiceId route_;
    BulkPermits::Permit permit_;
    std::function<BulkPayload()> prepare_;
    BulkPayload payload_;
    ServiceId reporter_;
    std::shared_ptr<BulkReplyState<Reply>> state_;
    // Native state dies before source storage, descriptor or actual engine owner.
    std::function<void()> afterKnown_;
    // A chunk send carries the CRC-32C of payload_ for the receiver to check.
    uint32_t checksum_ = 0;
    std::function<bool(std::shared_ptr<void>, std::size_t)> retain_;
    std::optional<PostedRpcDeadline> forwardBound_;
    bool dispatched_ = false;
    RpcCallState call_;
    std::optional<thallium::bulk> bulk_;
};
} // namespace chronolog::rpc
#endif
