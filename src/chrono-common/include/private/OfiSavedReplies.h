#ifndef CHRONOLOG_OFI_SAVED_REPLIES_H
#define CHRONOLOG_OFI_SAVED_REPLIES_H

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <limits>

namespace chronolog::rpc
{
inline unsigned ofiTcpSavedReplyLimit(char const* value = std::getenv("FI_TCP_MAX_SAVED"))
{
    if(!value)
        return 64;
    // Libfabric reads integer parameters with strtol and base zero.
    errno = 0;
    char* end = nullptr;
    auto const limit = std::strtol(value, &end, 0);
    if(end == value || errno == ERANGE || limit < 0 || limit > std::numeric_limits<int>::max())
        return 64;
    return limit == 0 ? 1u : static_cast<unsigned>(limit);
}

inline bool ofiSavedReplyWarningDue(uint64_t count, uint64_t limit)
{
    // Round up and log only once when multiple fractions have the same count.
    return count == (limit + 3) / 4 || count == (limit + 1) / 2 || count == (3 * limit + 3) / 4 || count == limit;
}
} // namespace chronolog::rpc
#endif
