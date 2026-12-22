#ifndef CHRONOLOG_RPC_POSTED_CALL_H
#define CHRONOLOG_RPC_POSTED_CALL_H

#include <RpcDeadline.h>
#include <chrono_monitor.h>
#include <margo.h>
#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <thread>

namespace chronolog::rpc
{
struct PostedRpcDeadline
{
    RpcDeadline limit;
    // Returns an absolute limit on first observing closing.
    std::function<std::optional<RpcDeadline>()> closingLimit = {};
    uint32_t queryId = 0;
};

// Cancel only after a successful post. Mercury 2.4.1 marks the handle
// cancelled before calling NA_Cancel, so another HG_Cancel cannot retry it.
// Both libfabric TCP providers cancel receives only. A forward waiting for its
// reply can cancel that receive. A provider-accepted send still needs a
// completion: the provider can observe a killed reader's socket close and
// report an error, but a stopped reader's full socket can hold a send past
// this deadline. Keep all native state alive through margo_wait in either case.
inline hg_return_t waitPostedRpc(margo_request posted, hg_handle_t handle, PostedRpcDeadline const& bound)
{
    auto until = bound.limit.expiresAt();
    bool closingSeen = false;
    bool yielded = false;
    for(;;)
    {
        int done = 0;
        if(margo_test(posted, &done) != 0)
        {
            margo_wait(posted);
            return HG_OTHER_ERROR;
        }
        if(done)
            return margo_wait(posted);

        if(!closingSeen && bound.closingLimit)
        {
            if(auto limit = bound.closingLimit())
            {
                closingSeen = true;
                until = std::min(until, limit->expiresAt());
            }
        }
        if(RpcDeadline::Clock::now() >= until)
        {
            auto const rc = HG_Cancel(handle);
            if(rc != HG_SUCCESS)
            {
                try
                {
                    LOG_WARNING("query {} RPC {} HG_Cancel failed: {} ({})",
                                bound.queryId,
                                HG_Get_info(handle)->id,
                                HG_Error_to_string(rc),
                                static_cast<int>(rc));
                }
                catch(...)
                {}
            }
            return margo_wait(posted);
        }
        if(!yielded)
        {
            yielded = true;
            std::this_thread::yield();
        }
        else
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}
} // namespace chronolog::rpc
#endif
