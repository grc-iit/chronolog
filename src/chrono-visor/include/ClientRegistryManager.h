//
// Created by kfeng on 7/11/22.
//

#ifndef CHRONOLOG_CLIENTREGISTRYMANAGER_H
#define CHRONOLOG_CLIENTREGISTRYMANAGER_H

#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include <chronolog_types.h>

#include "ClientInfo.h"


class ChronicleMetaDirectory;

class ClientRegistryManager
{
public:
    ClientRegistryManager();

    ~ClientRegistryManager();

    void setChronicleMetaDirectory(ChronicleMetaDirectory* pChronicleMetaDirectory)
    {
        chronicleMetaDirectory_ = pChronicleMetaDirectory;
    }

    ClientInfo* get_client_info(chronolog::ClientId const& client_id);

    int get_acquired_stories_snapshot(chronolog::ClientId const& client_id,
                                      std::vector<std::pair<uint64_t, Story*>>& snapshot);

    int add_story_acquisition(chronolog::ClientId const& client_id, uint64_t& sid, Story* pStory);

    int remove_story_acquisition(chronolog::ClientId const& client_id, uint64_t& sid);

    int add_client_record(chronolog::ClientId const& client_id, const ClientInfo& record);

    // A record rebuilt from the catalog at startup, with the client id only.
    int add_loaded_client(chronolog::ClientId const& client_id);

    // A Connect from a client whose record was loaded fills the record in
    // once: CL_SUCCESS. CL_ERR_INVALID_ARG for a record a Connect already
    // made, CL_ERR_NOT_EXIST when there is none.
    int claim_loaded_client(chronolog::ClientId const& client_id, const ClientInfo& record);

    int remove_client_record(chronolog::ClientId const& client_id);

    // Drops every record, after a failed load.
    void clear();

private:
    std::unordered_map<chronolog::ClientId, ClientInfo>* clientRegistry_;
    std::mutex g_clientRegistryMutex_;
    ChronicleMetaDirectory* chronicleMetaDirectory_{};
};

#endif //CHRONOLOG_CLIENTREGISTRYMANAGER_H
