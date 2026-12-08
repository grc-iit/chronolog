#ifndef CHRONOLOG_VISOR_FORGET_GROUPS_H
#define CHRONOLOG_VISOR_FORGET_GROUPS_H

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <string>
#include <vector>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <chronolog_types.h>

#include "VisorCatalogStore.h"

namespace chronolog
{

// Takes every `--forget-recording-group <id>` (or `--forget-recording-group=<id>`)
// out of argv, leaving the other arguments in order for parse_conf_path_arg.
// CL_ERR_INVALID_ARG, with the reason in `error`, for a value that is not a
// group id or an id given twice.
inline int takeForgetRecordingGroups(int& argc, char** argv, std::vector<RecordingGroupId>& groups, std::string& error)
{
    static std::string const option = "--forget-recording-group";
    groups.clear();
    int kept = 1;
    for(int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        std::string value;
        if(arg == option)
        {
            if(i + 1 >= argc)
            {
                error = option + " needs a recording group id";
                return CL_ERR_INVALID_ARG;
            }
            value = argv[++i];
        }
        else if(arg.rfind(option + "=", 0) == 0)
            value = arg.substr(option.size() + 1);
        else
        {
            argv[kept++] = argv[i];
            continue;
        }
        // Digits only: strtoull would also take a sign or leading spaces.
        bool digits =
                !value.empty() && std::all_of(value.begin(), value.end(), [](char c) { return c >= '0' && c <= '9'; });
        char* end = nullptr;
        errno = 0;
        unsigned long long parsed = digits ? std::strtoull(value.c_str(), &end, 10) : 0;
        if(!digits || errno != 0 || parsed > static_cast<unsigned long long>(static_cast<RecordingGroupId>(-1)))
        {
            error = option + " " + value + " is not a recording group id";
            return CL_ERR_INVALID_ARG;
        }
        auto group = static_cast<RecordingGroupId>(parsed);
        if(std::find(groups.begin(), groups.end(), group) != groups.end())
        {
            error = option + " " + value + " is given twice";
            return CL_ERR_INVALID_ARG;
        }
        groups.push_back(group);
    }
    argv[kept] = nullptr;
    argc = kept;
    return CL_SUCCESS;
}

// Drops each group's pending destroys, pending stops and recording_groups row
// before the catalog is loaded, and logs what went. No process can be
// registered at startup. CL_ERR_ACQUIRED when the store refuses because a
// story it would delete is held; the visor then exits. A group the catalog
// does not know is logged and skipped.
inline int forgetRecordingGroups(VisorCatalogStore& store, std::vector<RecordingGroupId> const& groups)
{
    if(groups.empty())
        return CL_SUCCESS;
    // Read once for the counts: each group's rows are its own, so forgetting
    // one does not change another's.
    CatalogSnapshot before;
    if(int status = store.load(before); status != CL_SUCCESS)
    {
        LOG_ERROR("[ChronoVisor] --forget-recording-group: cannot read the catalog ({})", status);
        return status;
    }
    for(auto group: groups)
    {
        auto destroys = std::count_if(before.pending_destroys.begin(),
                                      before.pending_destroys.end(),
                                      [group](CatalogPendingDestroy const& row) { return row.group == group; });
        auto stops = std::count_if(before.pending_stops.begin(),
                                   before.pending_stops.end(),
                                   [group](CatalogPendingStop const& row) { return row.group == group; });
        int status = store.forgetRecordingGroup(group);
        if(status == CL_ERR_NOT_EXIST)
        {
            LOG_WARNING("[ChronoVisor] --forget-recording-group {}: the catalog does not know this recording group",
                        group);
            continue;
        }
        if(status != CL_SUCCESS)
        {
            LOG_ERROR("[ChronoVisor] --forget-recording-group {} refused ({}){}; exiting",
                      group,
                      status,
                      status == CL_ERR_ACQUIRED ? ": a story it would delete is held" : "");
            return status;
        }
        LOG_INFO("[ChronoVisor] Forgot recording group {}: dropped {} pending destroys and {} pending stops",
                 group,
                 destroys,
                 stops);
    }
    return CL_SUCCESS;
}

} // namespace chronolog

#endif // CHRONOLOG_VISOR_FORGET_GROUPS_H
