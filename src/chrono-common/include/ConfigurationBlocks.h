#ifndef CHRONOLOG_CONFIGURATION_BLOCKS_H
#define CHRONOLOG_CONFIGURATION_BLOCKS_H

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <json-c/json.h>
#include <sstream>

#include <log_level.h>
#include <RpcPolicy.h>

#include "chronolog_errcode.h"

namespace chronolog
{

// Maps shared policy validation failures to the service configuration error.
int parseRpcPolicyConf(json_object*, RpcTimeoutPolicy&) noexcept;

enum ClocksourceType
{
    C_STYLE = 0,
    CPP_STYLE = 1,
    TSC = 2
};

inline const char* getClocksourceTypeString(ClocksourceType type)
{
    switch(type)
    {
        case C_STYLE:
            return "C_STYLE";
        case CPP_STYLE:
            return "CPP_STYLE";
        case TSC:
            return "TSC";
        default:
            return "UNKNOWN";
    }
}

struct ClockConf
{
    ClocksourceType CLOCKSOURCE_TYPE;
    uint64_t DRIFT_CAL_SLEEP_SEC;
    uint64_t DRIFT_CAL_SLEEP_NSEC;

    ClockConf()
    {
        /* Clock-related configurations */
        CLOCKSOURCE_TYPE = ClocksourceType::C_STYLE;
        DRIFT_CAL_SLEEP_SEC = 10;
        DRIFT_CAL_SLEEP_NSEC = 0;
    }

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const
    {
        return "CLOCKSOURCE_TYPE: " + std::string(getClocksourceTypeString(CLOCKSOURCE_TYPE)) +
               ", DRIFT_CAL_SLEEP_SEC: " + std::to_string(DRIFT_CAL_SLEEP_SEC) +
               ", DRIFT_CAL_SLEEP_NSEC: " + std::to_string(DRIFT_CAL_SLEEP_NSEC);
    }
};

struct AuthConf
{
    std::string AUTH_TYPE;
    std::string MODULE_PATH;

    AuthConf()
    {
        /* Authentication-related configurations */
        AUTH_TYPE = "RBAC";
        MODULE_PATH = "";
    }

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const { return "AUTH_TYPE: " + AUTH_TYPE + ", MODULE_PATH: " + MODULE_PATH; }
};

struct RPCProviderConf
{
    std::string PROTO_CONF;
    std::string IP;
    uint16_t BASE_PORT{};
    uint16_t SERVICE_PROVIDER_ID{};

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const
    {
        return "[PROTO_CONF: " + PROTO_CONF + ", IP: " + IP + ", BASE_PORT: " + std::to_string(BASE_PORT) +
               ", SERVICE_PROVIDER_ID: " + std::to_string(SERVICE_PROVIDER_ID) + ", PORTS: " + "]";
    }
};

struct LogConf
{
    std::string LOGTYPE;
    std::string LOGFILE;
    LogLevel LOGLEVEL{};
    std::string LOGNAME;
    size_t LOGFILESIZE{};
    size_t LOGFILENUM{};
    LogLevel FLUSHLEVEL{};

    void parselogLevelConf(json_object* json_conf, LogLevel& log_level)
    {
        if(json_object_is_type(json_conf, json_type_string))
        {
            const char* conf_str = json_object_get_string(json_conf);
            if(strcmp(conf_str, "trace") == 0)
            {
                log_level = LogLevel::trace;
            }
            else if(strcmp(conf_str, "info") == 0)
            {
                log_level = LogLevel::info;
            }
            else if(strcmp(conf_str, "debug") == 0)
            {
                log_level = LogLevel::debug;
            }
            else if(strcmp(conf_str, "warning") == 0)
            {
                log_level = LogLevel::warn;
            }
            else if(strcmp(conf_str, "error") == 0)
            {
                log_level = LogLevel::err;
            }
            else if(strcmp(conf_str, "critical") == 0)
            {
                log_level = LogLevel::critical;
            }
            else if(strcmp(conf_str, "off") == 0)
            {
                log_level = LogLevel::off;
            }
            else
            {
                std::cout << "[ConfigurationManager] Unknown log level: " << conf_str << std::endl;
            }
        }
        else
        {
            std::cerr << "[ConfigurationManager] Invalid Log Level implementation configuration" << std::endl;
        }
    }

    void parseFlushLevelConf(json_object* json_conf, LogLevel& flush_level)
    {
        if(json_object_is_type(json_conf, json_type_string))
        {
            const char* conf_str = json_object_get_string(json_conf);
            if(strcmp(conf_str, "trace") == 0)
            {
                flush_level = LogLevel::trace;
            }
            else if(strcmp(conf_str, "info") == 0)
            {
                flush_level = LogLevel::info;
            }
            else if(strcmp(conf_str, "debug") == 0)
            {
                flush_level = LogLevel::debug;
            }
            else if(strcmp(conf_str, "warning") == 0)
            {
                flush_level = LogLevel::warn;
            }
            else if(strcmp(conf_str, "error") == 0)
            {
                flush_level = LogLevel::err;
            }
            else if(strcmp(conf_str, "critical") == 0)
            {
                flush_level = LogLevel::critical;
            }
            else if(strcmp(conf_str, "off") == 0)
            {
                flush_level = LogLevel::off;
            }
            else
            {
                std::cout << "[ConfigurationManager] Unknown flush level: " << conf_str
                          << "Set it to default value: "
                             "Warning"
                          << std::endl;
                flush_level = LogLevel::warn;
            }
        }
        else
        {
            std::cerr << "[ConfigurationManager] Invalid Flush Level implementation configuration" << std::endl;
        }
    }

    static std::string LevelToString(LogLevel level)
    {
        switch(level)
        {
            case LogLevel::trace:
                return "TRACE";
            case LogLevel::debug:
                return "DEBUG";
            case LogLevel::info:
                return "INFO";
            case LogLevel::warn:
                return "WARN";
            case LogLevel::err:
                return "ERROR";
            case LogLevel::critical:
                return "CRITICAL";
            case LogLevel::off:
                return "OFF";
            default:
                return "UNKNOWN";
        }
    }

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const
    {
        return "[TYPE: " + LOGTYPE + ", FILE: " + LOGFILE + ", LEVEL: " + LevelToString(LOGLEVEL) +
               ", NAME: " + LOGNAME + ", LOGFILESIZE: " + std::to_string(LOGFILESIZE) +
               ", LOGFILENUM: " + std::to_string(LOGFILENUM) + ", FLUSH LEVEL: " + LevelToString(FLUSHLEVEL) + "]";
    }
};

enum class IngestWindowMode : uint8_t
{
    Reject,
    Off
};

inline const char* getIngestWindowModeString(IngestWindowMode mode)
{
    switch(mode)
    {
        case IngestWindowMode::Reject:
            return "reject";
        case IngestWindowMode::Off:
            return "off";
        default:
            return "unknown";
    }
}

struct DataStoreConf
{
    int max_story_chunk_size = 4096;
    int story_chunk_duration_secs = 30;
    int acceptance_window_secs = 60;
    IngestWindowMode ingest_window_mode = IngestWindowMode::Reject;
    int ingest_late_bound_secs = 5;
    int ingest_early_bound_secs = 30;
    int inactive_story_delay_secs = 180;
    // Max most-recent sealed events retained per story in the keeper tail for
    // last-N playback before they age out to the extraction/archive path.
    // Keeper-only knob; ignored by grapher/player.
    int tail_capacity = 65536;
    // Soft cap (MB) on the keeper's retained sealed-chunk memory. On exceed
    // the retention store WARNs (the grapher's persisted watermark is lagging,
    // e.g. an outage) but keeps retaining — unpersisted data is never dropped.
    // 0 disables the warning. Keeper-only knob; ignored by grapher/player.
    int retention_cap_mb = 4096;
    // Re-send a retained chunk whose grapher ack or covering watermark report
    // has not arrived after this long. Must exceed the grapher's
    // story_chunk_duration + acceptance_window, which is how long a healthy
    // chunk waits to be written, or healthy chunks are sent and written twice.
    // The template's grapher windows total 90 s, so this is a little over 3x.
    // Keeper-only knob.
    int watermark_resend_timeout_secs = 300;
    // After the grapher reports a chunk written, the keeper keeps the chunk
    // and serves its events as unconfirmed for this long, so a replay under
    // way when the report arrives still finds the events somewhere. The
    // grapher records a file in the archive manifest before it reports it
    // written, and a replay reads the manifest before it looks for files, so
    // this only has to cover one replay's round trip. 0 frees on the report.
    // Keeper-only knob.
    int archive_visibility_delay_secs = 10;
    // How long a keeper stopped with SIGTERM waits for the grapher to confirm
    // every chunk it holds written, sending unacked chunks again meanwhile.
    // Cover the grapher's story_chunk_duration + acceptance_window (the
    // template's 30+60). 0 exits without waiting. Keeper-only knob.
    int shutdown_confirm_timeout_secs = 150;
    // How often the grapher pushes dirty per-story persisted watermarks to
    // the contributing keepers. Grapher-only knob; ignored by keeper/player.
    int watermark_report_interval_secs = 1;
    // How long the grapher remembers a keeper partial chunk it received after
    // its events are written, so a keeper that resends it gets the first
    // receipt instead of the events being written twice. Keep it above the
    // keepers' watermark_resend_timeout_secs. Grapher-only knob.
    int duplicate_receipt_hold_secs = 600;
    // When true, playback()/tail reads also serve events from the active
    // (unsealed) timeline in addition to sealed chunks, cutting write-to-visible
    // latency from the seal window (chunk_duration + acceptance_window) down to
    // ~the ingestion tick. Reads inside the acceptance window are provisional
    // (a late arrival may sort behind an already-seen event). Keeper-only knob;
    // defaults false to preserve the sealed-only, final-result semantics.
    bool live_tail_read = false;

    DataStoreConf() {}

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const
    {
        return "[DATA_STORE_CONF: max_story_chunk_size: " + std::to_string(max_story_chunk_size) +
               " story_chunk_duration_secs: " + std::to_string(story_chunk_duration_secs) +
               " acceptance_window_secs: " + std::to_string(acceptance_window_secs) +
               " ingest_window_mode: " + getIngestWindowModeString(ingest_window_mode) +
               " ingest_late_bound_secs: " + std::to_string(ingest_late_bound_secs) +
               " ingest_early_bound_secs: " + std::to_string(ingest_early_bound_secs) +
               " inactive_story_delay_secs: " + std::to_string(inactive_story_delay_secs) +
               " tail_capacity: " + std::to_string(tail_capacity) +
               " retention_cap_mb: " + std::to_string(retention_cap_mb) +
               " watermark_resend_timeout_secs: " + std::to_string(watermark_resend_timeout_secs) +
               " archive_visibility_delay_secs: " + std::to_string(archive_visibility_delay_secs) +
               " shutdown_confirm_timeout_secs: " + std::to_string(shutdown_confirm_timeout_secs) +
               " watermark_report_interval_secs: " + std::to_string(watermark_report_interval_secs) +
               " duplicate_receipt_hold_secs: " + std::to_string(duplicate_receipt_hold_secs) +
               " live_tail_read: " + (live_tail_read ? "true" : "false") + "]";
    }
};

struct ExtractorReaderConf
{
    // The archive directory: the graphers' hdf5_archive_dir. The player finds
    // files through the manifest the graphers keep there. Player-only knob.
    std::string story_files_dir;

    int parseJsonConf(json_object*);

    [[nodiscard]] std::string to_String() const
    {
        return "[EXTRACTOR_READER_CONF: STORY_FILES_DIR: " + story_files_dir + "]";
    }
};

} // namespace chronolog

#endif //CHRONOLOG_CONFIGURATIONMANAGER_H
