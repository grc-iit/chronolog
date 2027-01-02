// Test-only interposer: hold the first engine a daemon finalizes, so that its
// retirement goes on after the stop attempt's deadline. The daemon's own
// cleanup worker runs unchanged up to this call.
//
// CHRONOLOG_TEST_FINALIZE_GATE=<prefix> enables the gate.
// CHRONOLOG_TEST_FINALIZE_ONLY=<name>: act only in the executable of this name,
// so one daemon of a deployment can be chosen (e.g. "chrono-grapher").
// The first call writes <prefix>.entered and waits for <prefix>.release.
#include <margo.h>
#include <dlfcn.h>
#include <atomic>
#include <cstdlib>
#include <string>
#include <fcntl.h>
#include <unistd.h>

namespace
{
bool selected()
{
    auto only = std::getenv("CHRONOLOG_TEST_FINALIZE_ONLY");
    if(!only || !*only)
        return true;
    char executable[4096]{};
    auto length = readlink("/proc/self/exe", executable, sizeof(executable) - 1);
    std::string path = length > 0 ? std::string(executable, static_cast<size_t>(length)) : std::string();
    auto slash = path.rfind('/');
    return path.substr(slash == std::string::npos ? 0 : slash + 1) == only;
}
} // namespace

extern "C" void margo_finalize_and_wait(margo_instance_id mid)
{
    using Finalize = void (*)(margo_instance_id);
    static auto original = reinterpret_cast<Finalize>(dlsym(RTLD_NEXT, "margo_finalize_and_wait"));
    static std::atomic<bool> held{false};
    auto gate = std::getenv("CHRONOLOG_TEST_FINALIZE_GATE");
    if(gate && *gate && selected() && !held.exchange(true))
    {
        std::string prefix(gate);
        int descriptor = open((prefix + ".entered").c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
        if(descriptor >= 0)
            close(descriptor);
        auto release = prefix + ".release";
        while(access(release.c_str(), F_OK) != 0) usleep(10000);
    }
    original(mid);
}
