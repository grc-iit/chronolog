#include <ClientConfiguration.h>
#include <ConfigurationBlocks.h>


namespace chl = chronolog;


int chronolog::ClockConf::parseJsonConf(json_object* clock_conf)
{
    json_object_object_foreach(clock_conf, key, val)
    {
        if(strcmp(key, "clocksource_type") == 0)
        {
            if(json_object_is_type(val, json_type_string))
            {
                const char* clocksource_type = json_object_get_string(val);
                if(strcmp(clocksource_type, "C_STYLE") == 0)
                    CLOCKSOURCE_TYPE = ClocksourceType::C_STYLE;
                else if(strcmp(clocksource_type, "CPP_STYLE") == 0)
                    CLOCKSOURCE_TYPE = ClocksourceType::CPP_STYLE;
                else if(strcmp(clocksource_type, "TSC") == 0)
                    CLOCKSOURCE_TYPE = ClocksourceType::TSC;
                else
                    std::cout << "[ClockConfiguration] Unknown clocksource type: " << clocksource_type << std::endl;
            }
            else
            {
                std::cerr << "[ClockConfiguration] Failed to parse configuration file: clocksource_type is not a string"
                          << std::endl;
                exit(chronolog::CL_ERR_INVALID_CONF);
            }
        }
        else if(strcmp(key, "drift_cal_sleep_sec") == 0)
        {
            if(json_object_is_type(val, json_type_int))
            {
                DRIFT_CAL_SLEEP_SEC = json_object_get_int(val);
            }
            else
            {
                std::cerr << "[ClockConfiguration] Failed to parse configuration file: drift_cal_sleep_sec is not an "
                             "integer"
                          << std::endl;
                return (chronolog::CL_ERR_INVALID_CONF);
            }
        }
        else if(strcmp(key, "drift_cal_sleep_nsec") == 0)
        {
            if(json_object_is_type(val, json_type_int))
            {
                DRIFT_CAL_SLEEP_NSEC = json_object_get_int(val);
            }
            else
            {
                std::cerr << "[ConfigurationManager] Failed to parse configuration file: drift_cal_sleep_nsec is not "
                             "an integer"
                          << std::endl;
                return (chronolog::CL_ERR_INVALID_CONF);
            }
        }
    }
    return chronolog::CL_SUCCESS;
}

int chronolog::AuthConf::parseJsonConf(json_object* auth_conf)
{
    if(auth_conf == nullptr || !json_object_is_type(auth_conf, json_type_object))
    {
        std::cerr << "[AuthConfiguration] Error while parsing configuration file. Authentication configuration is not "
                     "found or is not an object."
                  << std::endl;
        return (chronolog::CL_ERR_INVALID_CONF);
    }
    json_object_object_foreach(auth_conf, key, val)
    {
        if(strcmp(key, "auth_type") == 0)
        {
            if(json_object_is_type(val, json_type_string))
            {
                AUTH_TYPE = json_object_get_string(val);
            }
            else
            {
                std::cerr << "[AuthConfiguration] Failed to parse configuration file: auth_type is not a string"
                          << std::endl;
                return (chronolog::CL_ERR_INVALID_CONF);
            }
        }
        else if(strcmp(key, "module_location") == 0)
        {
            if(json_object_is_type(val, json_type_string))
            {
                MODULE_PATH = json_object_get_string(val);
            }
            else
            {
                std::cerr << "[AuthConfiguration] Failed to parse configuration file: module_location is not a string"
                          << std::endl;
                return (chronolog::CL_ERR_INVALID_CONF);
            }
        }
    }
    return chronolog::CL_SUCCESS;
}

int chronolog::RPCProviderConf::parseJsonConf(json_object* json_conf)
{
    json_object_object_foreach(json_conf, key, val)
    {
        if(strcmp(key, "protocol_conf") == 0)
        {
            if(!json_object_is_type(val, json_type_string))
            {
                std::cerr << "[RPCProviderConf] Invalid 'protocol_conf': expected string" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            PROTO_CONF = json_object_get_string(val);
        }
        else if(strcmp(key, "service_ip") == 0)
        {
            if(!json_object_is_type(val, json_type_string))
            {
                std::cerr << "[RPCProviderConf] Invalid 'service_ip': expected string" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            IP = json_object_get_string(val);
        }
        else if(strcmp(key, "service_base_port") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[RPCProviderConf] Invalid 'service_base_port': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            BASE_PORT = json_object_get_int(val);
        }
        else if(strcmp(key, "service_provider_id") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[RPCProviderConf] Invalid 'service_provider_id': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            SERVICE_PROVIDER_ID = json_object_get_int(val);
        }
        else
        {
            std::cerr << "[RPCProviderConf] Unknown client end configuration: " << key << std::endl;
        }
    }
    return chronolog::CL_SUCCESS;
}

int chronolog::LogConf::parseJsonConf(json_object* json_conf)
{

    if(!json_object_is_type(json_conf, json_type_object))
    {
        std::cerr << "[LogConf] Logger configuration is not found or is not an object." << std::endl;
        return (chronolog::CL_ERR_INVALID_CONF);
    }
    json_object_object_foreach(json_conf, key, json_val)
    {
        if(strcmp(key, "monitor") != 0)
        {
            std::cerr << "[LogConf] Unknown Log configuration key : " << key << std::endl;
            return (chronolog::CL_ERR_INVALID_CONF);
        }

        json_object_object_foreach(json_val, key, val)
        {
            if(strcmp(key, "type") == 0)
            {
                if(!json_object_is_type(val, json_type_string))
                {
                    std::cerr << "[LogConf] Invalid 'type': expected string" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                LOGTYPE = json_object_get_string(val);
            }
            else if(strcmp(key, "file") == 0)
            {
                if(!json_object_is_type(val, json_type_string))
                {
                    std::cerr << "[LogConf] Invalid 'file': expected string" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                LOGFILE = json_object_get_string(val);
            }
            else if(strcmp(key, "level") == 0)
            {
                if(!json_object_is_type(val, json_type_string))
                {
                    std::cerr << "[LogConf] Invalid 'level': expected string" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                parselogLevelConf(val, LOGLEVEL);
            }
            else if(strcmp(key, "name") == 0)
            {
                if(!json_object_is_type(val, json_type_string))
                {
                    std::cerr << "[LogConf] Invalid 'name': expected string" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                LOGNAME = json_object_get_string(val);
            }
            else if(strcmp(key, "filesize") == 0)
            {
                if(!json_object_is_type(val, json_type_int))
                {
                    std::cerr << "[LogConf] Invalid 'filesize': expected integer" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                LOGFILESIZE = json_object_get_int(val);
            }
            else if(strcmp(key, "filenum") == 0)
            {
                if(!json_object_is_type(val, json_type_int))
                {
                    std::cerr << "[LogConf] Invalid 'filenum': expected integer" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                LOGFILENUM = json_object_get_int(val);
            }
            else if(strcmp(key, "flushlevel") == 0)
            {
                if(!json_object_is_type(val, json_type_string))
                {
                    std::cerr << "[LogConf] Invalid 'flushlevel': expected string" << std::endl;
                    return chl::CL_ERR_INVALID_CONF;
                }
                parseFlushLevelConf(val, FLUSHLEVEL);
            }
            else
            {
                std::cerr << "[LogConf] Unknown log configuration: " << key << std::endl;
            }
        }
    }
    return chronolog::CL_SUCCESS;
}


int chronolog::DataStoreConf::parseJsonConf(json_object* data_store_json_conf)
{
    json_object_object_foreach(data_store_json_conf, key, val)
    {
        if(strcmp(key, "max_story_chunk_size") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'max_story_chunk_size': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            max_story_chunk_size = json_object_get_int(val);
        }
        else if(strcmp(key, "story_chunk_duration_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'story_chunk_duration_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            story_chunk_duration_secs = json_object_get_int(val);
        }
        else if(strcmp(key, "acceptance_window_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'acceptance_window_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            acceptance_window_secs = json_object_get_int(val);
        }
        else if(strcmp(key, "ingest_window_mode") == 0)
        {
            if(!json_object_is_type(val, json_type_string))
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_window_mode': expected string ('reject' or 'off')"
                          << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            const char* mode_str = json_object_get_string(val);
            int const mode_len = json_object_get_string_len(val);
            if(mode_len == 6 && memcmp(mode_str, "reject", 6) == 0)
            {
                ingest_window_mode = IngestWindowMode::Reject;
            }
            else if(mode_len == 3 && memcmp(mode_str, "off", 3) == 0)
            {
                ingest_window_mode = IngestWindowMode::Off;
            }
            else
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_window_mode': expected 'reject' or 'off', got '"
                          << std::string(mode_str, static_cast<size_t>(mode_len)) << "'" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
        }
        else if(strcmp(key, "ingest_late_bound_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_late_bound_secs': expected positive integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            int64_t const parsed_late_secs = json_object_get_int64(val);
            if(parsed_late_secs <= 0 || parsed_late_secs > INT32_MAX)
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_late_bound_secs': must be a positive integer, got "
                          << parsed_late_secs << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            ingest_late_bound_secs = static_cast<int>(parsed_late_secs);
        }
        else if(strcmp(key, "ingest_early_bound_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_early_bound_secs': expected positive integer"
                          << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            int64_t const parsed_early_secs = json_object_get_int64(val);
            if(parsed_early_secs <= 0 || parsed_early_secs > INT32_MAX)
            {
                std::cerr << "[DataStoreConf] Invalid 'ingest_early_bound_secs': must be a positive integer, got "
                          << parsed_early_secs << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            ingest_early_bound_secs = static_cast<int>(parsed_early_secs);
        }
        else if(strcmp(key, "inactive_story_delay_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'inactive_story_delay_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            inactive_story_delay_secs = json_object_get_int(val);
        }
        else if(strcmp(key, "tail_capacity") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'tail_capacity': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            // Range-checked because the keeper widens this to std::size_t: a negative
            // value would wrap (-1 becomes SIZE_MAX), enforceCapacity would never
            // fire, and the tail would grow until the keeper is OOM-killed. 0 is
            // rejected too -- it evicts every event as soon as a chunk is ingested,
            // so every tail read returns empty with CL_SUCCESS and callers poll
            // forever with nothing to show for it.
            int const parsed_tail_capacity = json_object_get_int(val);
            if(parsed_tail_capacity <= 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'tail_capacity': must be greater than 0, got "
                          << parsed_tail_capacity << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            tail_capacity = parsed_tail_capacity;
        }
        else if(strcmp(key, "live_tail_read") == 0)
        {
            if(!json_object_is_type(val, json_type_boolean))
            {
                std::cerr << "[DataStoreConf] Invalid 'live_tail_read': expected boolean" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            live_tail_read = json_object_get_boolean(val);
        }
        else if(strcmp(key, "retention_cap_mb") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'retention_cap_mb': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            // the keeper widens this to std::size_t and multiplies it by 1 MB, so a
            // negative value becomes a cap no amount of retained memory can cross
            // and the warning never fires
            int const parsed_cap_mb = json_object_get_int(val);
            if(parsed_cap_mb < 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'retention_cap_mb': must not be negative, got " << parsed_cap_mb
                          << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            retention_cap_mb = parsed_cap_mb;
        }
        else if(strcmp(key, "watermark_resend_timeout_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'watermark_resend_timeout_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            // the keeper compares an age against this as seconds. A negative value
            // makes every chunk look too young to send again, so nothing ever is;
            // 0 sends every unconfirmed chunk again on each pass, and since each
            // delivery gets a new receipt the grapher has to settle afresh, none
            // is ever confirmed
            int const parsed_resend_secs = json_object_get_int(val);
            if(parsed_resend_secs <= 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'watermark_resend_timeout_secs': must be positive, got "
                          << parsed_resend_secs << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            watermark_resend_timeout_secs = parsed_resend_secs;
        }
        else if(strcmp(key, "archive_visibility_delay_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'archive_visibility_delay_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            int const parsed_delay = json_object_get_int(val);
            if(parsed_delay < 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'archive_visibility_delay_secs': must not be negative, got "
                          << parsed_delay << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            archive_visibility_delay_secs = parsed_delay;
        }
        else if(strcmp(key, "shutdown_confirm_timeout_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'shutdown_confirm_timeout_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            int const parsed_timeout = json_object_get_int(val);
            if(parsed_timeout < 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'shutdown_confirm_timeout_secs': must not be negative, got "
                          << parsed_timeout << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            shutdown_confirm_timeout_secs = parsed_timeout;
        }
        else if(strcmp(key, "watermark_report_interval_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int))
            {
                std::cerr << "[DataStoreConf] Invalid 'watermark_report_interval_secs': expected integer" << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            // the grapher widens this to uint32_t seconds: a negative value becomes
            // an interval of about 136 years, so no keeper ever hears a watermark
            // and every keeper retains every chunk it has sealed
            int const parsed_report_secs = json_object_get_int(val);
            if(parsed_report_secs < 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'watermark_report_interval_secs': must not be negative, got "
                          << parsed_report_secs << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            watermark_report_interval_secs = parsed_report_secs;
        }
        else if(strcmp(key, "duplicate_receipt_hold_secs") == 0)
        {
            if(!json_object_is_type(val, json_type_int) || json_object_get_int(val) < 0)
            {
                std::cerr << "[DataStoreConf] Invalid 'duplicate_receipt_hold_secs': expected an integer of 0 or more"
                          << std::endl;
                return chl::CL_ERR_INVALID_CONF;
            }
            duplicate_receipt_hold_secs = json_object_get_int(val);
        }
        else
        {
            std::cerr << "[DataStoreConf] Unknown DataStoreInternals configuration: " << key << std::endl;
        }
    }


    return chronolog::CL_SUCCESS;
}

///////////////////

int chronolog::parseRpcPolicyConf(json_object* object, RpcTimeoutPolicy& policy) noexcept
{
    if(parseRpcTimeoutPolicy(object, policy) != CL_SUCCESS)
        return CL_ERR_INVALID_CONF;
    return CL_SUCCESS;
}
