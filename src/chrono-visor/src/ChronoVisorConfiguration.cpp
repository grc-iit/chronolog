#include <cstdint>

#include <chronolog_errcode.h>
#include <ConfigurationBlocks.h>

#include <ChronoVisorConfiguration.h>

namespace chl = chronolog;


int chronolog::VisorConfiguration::parseJsonConf(json_object* json_conf)
{
    if(json_conf == nullptr || !json_object_is_type(json_conf, json_type_object))
    {
        return chl::CL_ERR_INVALID_CONF;
    }

    RpcTimeoutPolicy policy;
    json_object* policy_object = nullptr;
    if(json_object_object_get_ex(json_conf, "RpcPolicy", &policy_object) &&
       parseRpcPolicyConf(policy_object, policy) != chl::CL_SUCCESS)
        return chl::CL_ERR_INVALID_CONF;
    RPC_POLICY = policy;

    json_object_object_foreach(json_conf, key, val)
    {
        if(strcmp(key, "RpcPolicy") == 0)
            continue;
        if(strcmp(key, "VisorClientPortalService") == 0)
        {
            if(!json_object_is_type(val, json_type_object))
            {
                std::cerr << "[VisorConfiguration] Invalid 'VisorClientPortalService': expected object" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            json_object* visor_client_portal_service_conf =
                    json_object_object_get(json_conf, "VisorClientPortalService");
            json_object_object_foreach(visor_client_portal_service_conf, key, val)
            {
                if(strcmp(key, "rpc") == 0)
                {
                    if(VISOR_CLIENT_PORTAL_SERVICE_CONF.parseJsonConf(val) != chl::CL_SUCCESS)
                        return chl::CL_ERR_INVALID_CONF;
                }
                else
                {
                    std::cerr << "[VisorConfiguration] [chrono_visor] Unknown VisorClientPortalService "
                                 "configuration: "
                              << key << std::endl;
                }
            }
        }
        else if(strcmp(key, "VisorKeeperRegistryService") == 0)
        {
            if(!json_object_is_type(val, json_type_object))
            {
                std::cerr << "[VisorConfiguration] Invalid 'VisorKeeperRegistryService': expected object" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            json_object* visor_keeper_registry_service_conf =
                    json_object_object_get(json_conf, "VisorKeeperRegistryService");
            json_object_object_foreach(visor_keeper_registry_service_conf, key, val)
            {
                if(strcmp(key, "rpc") == 0)
                {
                    if(VISOR_KEEPER_REGISTRY_SERVICE_CONF.parseJsonConf(val) != chl::CL_SUCCESS)
                        return chl::CL_ERR_INVALID_CONF;
                }
                else
                {
                    std::cerr << "[VisorConfiguration]  Unknown VisorKeeperRegistryService "
                                 "configuration: "
                              << key << std::endl;
                }
            }
        }
        else if(strcmp(key, "Monitoring") == 0)
        {
            if(!json_object_is_type(val, json_type_object))
            {
                std::cerr << "[VisorConfiguration] Invalid 'Monitoring': expected object" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            json_object* chronovisor_log = json_object_object_get(json_conf, "Monitoring");
            if(VISOR_LOG_CONF.parseJsonConf(chronovisor_log) != chl::CL_SUCCESS)
                return chl::CL_ERR_INVALID_CONF;
        }
        else if(strcmp(key, "delayed_data_admin_exit_in_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[VisorConfiguration] Invalid 'delayed_data_admin_exit_in_secs': expected integer"
                          << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            int delayed_exit_value = json_object_get_int(val);
            DELAYED_DATA_ADMIN_EXIT_IN_SECS =
                    ((0 < delayed_exit_value && delayed_exit_value < 60) ? delayed_exit_value : 5);
        }
        else if(strcmp(key, "rpc_slots") == 0)
        {
            // Refused rather than clamped: a wrong value would either starve
            // every acquire of a large recording group or start many threads.
            int64_t slots = json_object_is_type(val, json_type_int) ? json_object_get_int64(val) : 0;
            if(slots < 1 || slots > 255)
            {
                std::cerr << "[VisorConfiguration] Invalid 'rpc_slots': expected an integer from 1 to 255" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            RPC_SLOTS = static_cast<size_t>(slots);
        }
        else if(strcmp(key, "catalog_db_path") == 0)
        {
            if(!json_object_is_type(val, json_type_string) || json_object_get_string_len(val) == 0)
            {
                std::cerr << "[VisorConfiguration] Invalid 'catalog_db_path': expected a non-empty string" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            CATALOG_DB_PATH = json_object_get_string(val);
        }
        else if(strcmp(key, "acquisition_lease_secs") == 0)
        {
            int64_t secs = json_object_is_type(val, json_type_int) ? json_object_get_int64(val) : 0;
            // The lease goes to clients as a uint32_t.
            if(secs < 3 || secs > static_cast<int64_t>(UINT32_MAX))
            {
                std::cerr << "[VisorConfiguration] Invalid 'acquisition_lease_secs': expected an integer from 3 to "
                          << UINT32_MAX << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            ACQUISITION_LEASE_SECS = static_cast<size_t>(secs);
        }
        else if(strcmp(key, "task_claim_max_secs") == 0)
        {
            int64_t secs = json_object_is_type(val, json_type_int) ? json_object_get_int64(val) : 0;
            if(secs < 1 || secs > static_cast<int64_t>(UINT32_MAX))
            {
                std::cerr << "[VisorConfiguration] Invalid 'task_claim_max_secs': expected an integer from 1 to "
                          << UINT32_MAX << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            TASK_CLAIM_MAX_SECS = static_cast<uint32_t>(secs);
        }
        else
        {
            std::cerr << "[VisorConfiguration] Unknown Visor configuration: " << key << std::endl;
        }
    }
    return chronolog::CL_SUCCESS;
}
