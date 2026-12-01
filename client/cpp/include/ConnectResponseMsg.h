#ifndef CLIENT_CONNECT_RESPONSE_MSG_H
#define CLIENT_CONNECT_RESPONSE_MSG_H

#include <iostream>

#include "chronolog_types.h"
#include "client_errcode.h"

namespace chronolog
{

class ConnectResponseMsg
{
    int error_code;
    ClientId clientId;
    // The visor's acquisition lease, in seconds, so the client can renew
    // from Connect on; 0 when the Connect failed.
    uint32_t lease_secs;

public:
    ConnectResponseMsg()
        : error_code(chronolog::CL_SUCCESS)
        , clientId(0)
        , lease_secs(0)
    {}

    ConnectResponseMsg(int code, ClientId const& client_id, uint32_t lease = 0)
        : error_code(code)
        , clientId(client_id)
        , lease_secs(lease)
    {}

    ~ConnectResponseMsg() = default;

    int getErrorCode() const { return error_code; }

    ClientId const& getClientId() const { return clientId; }

    uint32_t getLeaseSecs() const { return lease_secs; }

    template <typename SerArchiveT>
    void serialize(SerArchiveT& serT)
    {
        serT & error_code;
        serT & clientId;
        serT & lease_secs;
    }
};

} // namespace chronolog


inline std::ostream& operator<<(std::ostream& out, chronolog::ConnectResponseMsg const& msg)
{
    out << "ConnectResponseMsg{" << msg.getErrorCode() << "}{client_id:" << msg.getClientId()
        << "}{lease_secs:" << msg.getLeaseSecs() << "}";
    return out;
}

#endif
