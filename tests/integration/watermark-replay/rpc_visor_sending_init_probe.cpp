// Test-only probe for the visor's sending engine startup.
#include <margo.h>
#include <dlfcn.h>
#include <cstdio>
#include <cstdlib>
#include <string>

extern "C" margo_instance_id margo_init_ext(char const* address, int mode, margo_init_info const* options)
{
    using Init = margo_instance_id (*)(char const*, int, margo_init_info const*);
    static auto initialize = reinterpret_cast<Init>(dlsym(RTLD_NEXT, "margo_init_ext"));
    if(!initialize)
        return MARGO_INSTANCE_NULL;

    auto const* retry = std::getenv("NA_OFI_OP_RETRY_TIMEOUT");
    auto const* saved = std::getenv("FI_TCP_MAX_SAVED");
    std::fprintf(stderr,
                 "visor-init mode=%s retry=%s saved=%s\n",
                 mode == MARGO_CLIENT_MODE ? "client" : "server",
                 retry ? retry : "unset",
                 saved ? saved : "unset");
    if(mode != MARGO_CLIENT_MODE)
        return initialize(address, mode, options);
    if(std::getenv("CHRONOLOG_TEST_VISOR_SENDING_INIT_FAIL"))
        return MARGO_INSTANCE_NULL;
    if(auto const* port = std::getenv("CHRONOLOG_TEST_VISOR_SENDING_PORT"))
    {
        auto forcedAddress = std::string(address) + ":" + port;
        return initialize(forcedAddress.c_str(), mode, options);
    }
    return initialize(address, mode, options);
}
