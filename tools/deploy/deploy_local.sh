#!/bin/bash

# Deployment helper that runs directly from an installed ChronoLog tree.
# Supports starting, stopping, and cleaning a local single-user deployment
# without requiring the source repository.

set -e
ORIGINAL_ARGUMENTS=("$@")

# Colors
ERR='\033[7;37m\033[41m'
INFO='\033[7;49m\033[92m'
DEBUG='\033[0;33m'
NC='\033[0m' # No Color

# Defaults
NUM_KEEPERS=1
NUM_RECORDING_GROUPS=1

# $(pwd) and $(realpath) drop trailing newlines, so keep the path with a
# sentinel and strip only that. A work dir whose path ends in a newline
# would otherwise become the sibling without it.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd && printf x)"
SCRIPT_DIR="${SCRIPT_DIR%$'\nx'}"
DEFAULT_WORK_DIR="$(realpath -m -- "${SCRIPT_DIR}/.." && printf x)"
DEFAULT_WORK_DIR="${DEFAULT_WORK_DIR%$'\nx'}"
DEFAULT_INSTALL_WORK_DIR="$HOME/chronolog-install/chronolog"
WORK_DIR_USER_SET=false
OUTPUT_DIR_USER_SET=false
MONITOR_DIR_USER_SET=false
VISOR_BIN_USER_SET=false
KEEPER_BIN_USER_SET=false
GRAPHER_BIN_USER_SET=false
PLAYER_BIN_USER_SET=false
CONF_FILE_USER_SET=false
CLIENT_CONF_FILE_USER_SET=false

# Directories (initialize with defaults; may be overridden via CLI)
WORK_DIR="${DEFAULT_WORK_DIR}"
LIB_DIR="${WORK_DIR}/lib"
CONF_DIR="${WORK_DIR}/conf"
BIN_DIR="${WORK_DIR}/bin"
MONITOR_DIR="${WORK_DIR}/monitor"
OUTPUT_DIR="${WORK_DIR}/output"

# Files (with defaults)
VISOR_BIN="${BIN_DIR}/chrono-visor"
KEEPER_BIN="${BIN_DIR}/chrono-keeper"
GRAPHER_BIN="${BIN_DIR}/chrono-grapher"
PLAYER_BIN="${BIN_DIR}/chrono-player"
CONF_FILE="${CONF_DIR}/default-chrono-conf.json"
CLIENT_CONF_FILE="${CONF_DIR}/default-chrono-client-conf.json"

# Flags
start=false
stop=false
clean=false
restart=false
force=false
EXEC_MODE_COUNT=0
RESTART_KEEPER_INDEX=""
RESTART_VISOR=false
# The keeper WAL is on with --wal or WAL_ENABLED=1 in the environment, so the
# integration scripts can run with it without passing a new flag.
WAL_ENABLED="${WAL_ENABLED:-0}"
# live_tail_read is on in each generated keeper config with --live-tail or
# LIVE_TAIL=1. The template file is left as it is.
LIVE_TAIL="${LIVE_TAIL:-0}"

# Helper Methods -----------------------------------------------------------------------------------
# ofi+tcp binds the first interface libfabric picks unless FI_TCP_IFACE names
# one. On a single host every endpoint is 127.0.0.1, and a process bound to
# eth0 then cannot be answered over loopback (the stop controller's quiesce
# calls time out), so loopback deployments pin it to lo. A value already in the
# environment is kept.
select_tcp_iface() {
    [[ -n "${FI_TCP_IFACE:-}" || ! -f "${CONF_FILE}" ]] && return 0
    jq -e '([.. | objects | select(has("protocol_conf")) | .protocol_conf] | any(. == "ofi+tcp")) and
           ([.. | objects | select(has("service_ip")) | .service_ip] | all(startswith("127.")))' \
        "${CONF_FILE}" > /dev/null 2>&1 && export FI_TCP_IFACE=lo
    return 0
}

lifecycle() {
    select_tcp_iface
    python3 "${SCRIPT_DIR}/deployment_lifecycle.py" --work-dir "${WORK_DIR}" "$@"
}

start_service() {
    local bin="$1" config="$2" component="$3" monitor_file="$4"
    lifecycle launch --executable "$bin" --config "$config" --component "$component" \
        --output "${MONITOR_DIR}/${monitor_file}"
}

fence_mutation() {
    local operation="$1"
    if [[ -z "${CHRONOLOG_DEPLOYMENT_GUARD:-}" ]]; then
        select_tcp_iface
        exec python3 "${SCRIPT_DIR}/deployment_lifecycle.py" --work-dir "${WORK_DIR}" \
            --occupied-executable "${VISOR_BIN}" --occupied-executable "${GRAPHER_BIN}" \
            --occupied-executable "${PLAYER_BIN}" --occupied-executable "${KEEPER_BIN}" \
            "run-${operation}" -- bash "${BASH_SOURCE[0]}" "${ORIGINAL_ARGUMENTS[@]}"
    fi
    lifecycle guard
}

generate_config_files() {
    local num_keepers=$1
    local default_conf=$2
    local conf_dir=$3
    local output_dir=$4
    local num_recording_groups=$5
    local monitor_dir=$6
    local client_conf_file=$7
    # The keepers' WAL root, absolute; empty when the WAL is off, which leaves
    # the template's WAL block as it is.
    local wal_root=$8
    # The visor's catalog file, absolute; empty leaves the template's value.
    local catalog_db_path=${9:-}
    # Non-empty sets live_tail_read on each generated keeper config only.
    local live_tail=${10:-}

    mkdir -p "${monitor_dir}"

    # Check if default configuration files exist
    if [ ! -f "$default_conf" ]; then
        echo "Default configuration file $default_conf not found."
        exit 1
    fi

    if [ ! -f "$client_conf_file" ]; then
        echo "Default configuration file $client_conf_file not found."
        exit 1
    fi

    # Validate counts
    if (( num_keepers <= 0 || num_recording_groups <= 0 )); then
        echo "Number of keepers and recording groups must be greater than 0. Exiting..."
        exit 1
    fi

    if (( num_keepers < num_recording_groups )); then
        echo "Number of keepers must be greater than or equal to the number of recording groups. Exiting..."
        exit 1
    fi

    # A conf left by an earlier deploy with more keepers or groups would name a process this one does
    # not start; stop's exit-summary check would report that keeper's WAL as missing.
    rm -f "${conf_dir}"/chrono-keeper-conf-*.json "${conf_dir}"/chrono-grapher-conf-*.json \
        "${conf_dir}"/chrono-player-conf-*.json

    # Extract base ports
    local base_port_keeper_record base_port_keeper_drain base_port_keeper_datastore
    local base_port_grapher_drain base_port_grapher_datastore
    local base_port_player_datastore base_port_player_playback
    base_port_keeper_record=$(jq -r '.chrono_keeper.KeeperRecordingService.rpc.service_base_port' "$default_conf")
    base_port_keeper_drain=$(jq -r '.chrono_keeper.KeeperGrapherDrainService.rpc.service_base_port' "$default_conf")
    base_port_keeper_datastore=$(jq -r '.chrono_keeper.KeeperDataStoreAdminService.rpc.service_base_port' "$default_conf")
    base_port_grapher_drain=$(jq -r '.chrono_grapher.KeeperGrapherDrainService.rpc.service_base_port' "$default_conf")
    base_port_grapher_datastore=$(jq -r '.chrono_grapher.DataStoreAdminService.rpc.service_base_port' "$default_conf")
    base_port_player_datastore=$(jq -r '.chrono_player.PlayerStoreAdminService.rpc.service_base_port' "$default_conf")
    base_port_player_playback=$(jq -r '.chrono_player.PlaybackQueryService.rpc.service_base_port' "$default_conf")
    base_port_player_recording=$(jq -r '.chrono_player.PlayerRecordingService.rpc.service_base_port' "$default_conf")

    echo "Generating grapher configuration files ..."
    mkdir -p "${output_dir}"

    for (( i=0; i<num_recording_groups; i++ )); do
        local new_port_grapher_drain=$((base_port_grapher_drain + i))
        local new_port_grapher_datastore=$((base_port_grapher_datastore + i))

        local grapher_index=$((i + 1))
        local grapher_output_file="${conf_dir}/chrono-grapher-conf-${grapher_index}.json"

        jq --arg monitor_dir "$monitor_dir" \
            --arg output_dir "$output_dir" \
            --argjson new_port_grapher_drain $new_port_grapher_drain \
            --argjson new_port_grapher_datastore $new_port_grapher_datastore \
            --argjson grapher_index "$grapher_index" \
           '.chrono_grapher.RecordingGroup = $grapher_index |
            .chrono_grapher.KeeperGrapherDrainService.rpc.service_base_port = $new_port_grapher_drain |
            .chrono_grapher.DataStoreAdminService.rpc.service_base_port = $new_port_grapher_datastore |
            .chrono_grapher.Monitoring.monitor.file = ($monitor_dir + "/chrono-grapher-" + ($grapher_index | tostring) + ".log") |
            .chrono_grapher.ExtractionModule.extractors.hdf5_archive_extractor.hdf5_archive_dir = ($output_dir + "/")' "$default_conf" > "$grapher_output_file"

        echo "Generated $grapher_output_file with ports $new_port_grapher_drain and $new_port_grapher_datastore"
    done

    echo "Generating player configuration files ..."
    for (( i=0; i<num_recording_groups; i++ )); do
        local new_port_player_datastore=$((base_port_player_datastore + i))
        local new_port_player_playback=$((base_port_player_playback + i))
        local new_port_player_recording=$((base_port_player_recording + i))

        local player_index=$((i + 1))
        local player_output_file="${conf_dir}/chrono-player-conf-${player_index}.json"

        jq --arg monitor_dir "$monitor_dir" \
            --arg output_dir "$output_dir" \
            --argjson new_port_player_datastore $new_port_player_datastore \
            --argjson new_port_player_playback $new_port_player_playback \
            --argjson new_port_player_recording $new_port_player_recording \
            --argjson player_index "$player_index" \
           '.chrono_player.RecordingGroup = $player_index |
            .chrono_player.PlayerStoreAdminService.rpc.service_base_port = $new_port_player_datastore |
            .chrono_player.PlaybackQueryService.rpc.service_base_port = $new_port_player_playback |
            .chrono_player.PlayerRecordingService.rpc.service_base_port = $new_port_player_recording |
            .chrono_player.Monitoring.monitor.file = ($monitor_dir + "/chrono-player-" + ($player_index | tostring) + ".log") |
            .chrono_player.ArchiveReaders.story_files_dir = ($output_dir + "/")' "$default_conf" >"$player_output_file"

        echo "Generated $player_output_file with port $new_port_player_datastore"
    done

    echo "Generating keeper configuration files ..."
    for (( i=0; i<num_keepers; i++ )); do
        local new_port_keeper_record=$((base_port_keeper_record + i))
        local new_port_keeper_datastore=$((base_port_keeper_datastore + i))
        local grapher_index=$((i % num_recording_groups + 1))
        # The keeper drains to its recording group's grapher, so the endpoint has to
        # follow that grapher rather than keep the template's fixed port. This
        # mirrors the ports assigned above: grapher i listens on
        # base_port_grapher_drain + i.
        local new_port_keeper_drain=$((base_port_keeper_drain + grapher_index - 1))

        local keeper_index=$((i + 1))
        local keeper_output_file="${conf_dir}/chrono-keeper-conf-${keeper_index}.json"
        # a dual_endpoint_rdma_extractor also ships to the group's player
        local new_port_keeper_player_drain=$((base_port_player_recording + grapher_index - 1))

        # Selected by extractor TYPE, not by the template's extractor name, and
        # covering both RDMA types: a conf that asks for dual_endpoint_rdma_extractor
        # would otherwise keep the template's 127.0.0.1 endpoints and every keeper
        # would drain into its own node.
        jq --arg monitor_dir "$monitor_dir" \
            --arg output_dir "$output_dir" \
            --argjson new_port_keeper_record $new_port_keeper_record \
            --argjson new_port_keeper_drain $new_port_keeper_drain \
            --argjson new_port_keeper_player_drain $new_port_keeper_player_drain \
            --argjson new_port_keeper_datastore $new_port_keeper_datastore \
            --argjson grapher_index "$grapher_index" \
            --arg keeper_index "$keeper_index" \
            '.chrono_keeper.KeeperRecordingService.rpc.service_base_port = $new_port_keeper_record |
            .chrono_keeper.KeeperDataStoreAdminService.rpc.service_base_port = $new_port_keeper_datastore |
            ((.chrono_keeper.ExtractionModule.extractors[] | select(.type == "single_endpoint_rdma_extractor") | .receiving_endpoint.service_base_port) |= $new_port_keeper_drain) |
            ((.chrono_keeper.ExtractionModule.extractors[] | select(.type == "dual_endpoint_rdma_extractor") | .grapher_receiving_endpoint.service_base_port) |= $new_port_keeper_drain) |
            ((.chrono_keeper.ExtractionModule.extractors[] | select(.type == "dual_endpoint_rdma_extractor") | .player_receiving_endpoint.service_base_port) |= $new_port_keeper_player_drain) |
            .chrono_keeper.RecordingGroup = $grapher_index |
            .chrono_keeper.Monitoring.monitor.file = ($monitor_dir + "/chrono-keeper-" + ($keeper_index | tostring) + ".log")' "$default_conf" > "$keeper_output_file"
        echo "Generated $keeper_output_file with ports $new_port_keeper_record, $new_port_keeper_datastore, drain $new_port_keeper_drain"

        if [[ -n "${wal_root}" ]]; then
            local keeper_wal_dir="${wal_root}/keeper-${keeper_index}"
            jq --arg wal_dir "$keeper_wal_dir" \
                '.chrono_keeper.WAL.enabled = true | .chrono_keeper.WAL.dir = $wal_dir' \
                "$keeper_output_file" > "${keeper_output_file}.tmp"
            mv -f "${keeper_output_file}.tmp" "$keeper_output_file"
            echo "Keeper ${keeper_index} WAL directory: ${keeper_wal_dir}"
        fi

        if [[ -n "${live_tail}" ]]; then
            jq '.chrono_keeper.DataStoreInternals.live_tail_read = true' \
                "$keeper_output_file" > "${keeper_output_file}.tmp"
            mv -f "${keeper_output_file}.tmp" "$keeper_output_file"
            echo "Keeper ${keeper_index} live_tail_read: true"
        fi
    done

    echo "Generating visor configuration file ..."
    local visor_output_file="${conf_dir}/chrono-visor-conf.json"
    visor_monitoring_file_name=$(jq -r '.chrono_visor.Monitoring.monitor.file | split("/") | last' "$default_conf")
    jq --arg monitor_dir "$monitor_dir" \
        --arg visor_monitoring_file_name "$visor_monitoring_file_name" \
       '.chrono_visor.Monitoring.monitor.file = ($monitor_dir + "/" + $visor_monitoring_file_name)' "$default_conf" > "$visor_output_file"
    if [[ -n "${catalog_db_path}" ]]; then
        jq --arg catalog_db_path "$catalog_db_path" \
            '.chrono_visor.catalog_db_path = $catalog_db_path' "$visor_output_file" > "${visor_output_file}.tmp" &&
            mv "${visor_output_file}.tmp" "$visor_output_file"
    fi
    echo "Generated $visor_output_file"

    echo "Generating client configuration file ..."
    local client_output_file="${conf_dir}/chrono-client-conf.json"
    client_monitoring_file_name=$(jq -r '.chrono_client.Monitoring.monitor.file | split("/") | last' "$client_conf_file")
    jq --arg monitor_dir "$monitor_dir" \
        --arg client_monitoring_file_name "$client_monitoring_file_name" \
       '.chrono_client.Monitoring.monitor.file = ($monitor_dir + "/" + $client_monitoring_file_name)' "$client_conf_file" > "$client_output_file"
    echo "Generated $client_output_file"

    echo "Generate configuration files for all recording groups done"
}

check_dependencies() {
    local dependencies=("jq" "ldd" "python3" "readlink" "realpath" "chrpath")
    echo -e "${DEBUG}Checking required dependencies...${NC}"
    for dep in "${dependencies[@]}"; do
        if ! command -v "$dep" &> /dev/null; then
            echo -e "${ERR}Dependency $dep is not installed. Please install it and try again.${NC}"
            exit 1
        fi
    done
    echo -e "${DEBUG}All required dependencies are installed.${NC}"
}

check_directories() {
    echo -e "${DEBUG}Checking required directories...${NC}"
    local directories=("${WORK_DIR}" "${LIB_DIR}" "${CONF_DIR}" "${BIN_DIR}")

    for dir in "${directories[@]}"; do
        if [[ ! -d ${dir} ]]; then
            echo -e "${ERR}Directory ${dir} does not exist. Please create it and try again.${NC}"
            exit 1
        fi
    done
    echo -e "${DEBUG}All required directories are in place.${NC}"
}

check_files() {
    echo -e "${DEBUG}Checking required files...${NC}"
    [[ ! -f ${VISOR_BIN} ]] && echo -e "${ERR}Visor binary file does not exist, exiting ...${NC}" && exit 1
    [[ ! -f ${KEEPER_BIN} ]] && echo -e "${ERR}Keeper binary file does not exist, exiting ...${NC}" && exit 1
    [[ ! -f ${GRAPHER_BIN} ]] && echo -e "${ERR}Grapher binary file does not exist, exiting ...${NC}" && exit 1
    [[ ! -f ${PLAYER_BIN} ]] && echo -e "${ERR}Player binary file does not exist, exiting ...${NC}" && exit 1
    [[ ! -f ${CONF_FILE} ]] && echo -e "${ERR}Configuration file does not exist, exiting ...${NC}" && exit 1
    [[ ! -f ${CLIENT_CONF_FILE} ]] && echo -e "${ERR}Client configuration file does not exist, exiting ...${NC}" && exit 1
    echo -e "${DEBUG}All required files are in place.${NC}"
}

check_installation() {
    check_dependencies
    check_directories
    check_files
}

refresh_paths_for_work_dir() {
    LIB_DIR="${WORK_DIR}/lib"
    BIN_DIR="${WORK_DIR}/bin"
    # Preserve user-set --output-dir / --monitor-dir; only re-derive from WORK_DIR
    # when the user didn't override them explicitly.
    if [[ "${MONITOR_DIR_USER_SET}" == "false" ]]; then
        MONITOR_DIR="${WORK_DIR}/monitor"
    fi
    if [[ "${OUTPUT_DIR_USER_SET}" == "false" ]]; then
        OUTPUT_DIR="${WORK_DIR}/output"
    fi
    # Likewise keep a binary given with -v/-g/-p/-a.
    [[ "${VISOR_BIN_USER_SET}" == "false" ]] && VISOR_BIN="${BIN_DIR}/chrono-visor"
    [[ "${KEEPER_BIN_USER_SET}" == "false" ]] && KEEPER_BIN="${BIN_DIR}/chrono-keeper"
    [[ "${GRAPHER_BIN_USER_SET}" == "false" ]] && GRAPHER_BIN="${BIN_DIR}/chrono-grapher"
    [[ "${PLAYER_BIN_USER_SET}" == "false" ]] && PLAYER_BIN="${BIN_DIR}/chrono-player"
    # Keep a conf given with -f/-n too. The generated confs go next to the -f
    # one, where stop, restart and clean look for them.
    if [[ "${CONF_FILE_USER_SET}" == "false" ]]; then
        CONF_DIR="${WORK_DIR}/conf"
        CONF_FILE="${CONF_DIR}/default-chrono-conf.json"
    fi
    if [[ "${CLIENT_CONF_FILE_USER_SET}" == "false" ]]; then
        CLIENT_CONF_FILE="${WORK_DIR}/conf/default-chrono-client-conf.json"
    fi
}

# Refuse a work dir that realpath cannot resolve, or whose given or resolved
# path holds a newline. Start and clean both call this before the fence.
require_resolved_work_dir() {
    local resolved
    resolved=$(realpath -m -- "${WORK_DIR}" && printf x) || {
        echo -e "${ERR}Work dir $(printf '%q' "${WORK_DIR}") cannot be resolved.${NC}" >&2
        exit 1
    }
    resolved=${resolved%$'\nx'}
    if [[ -z "${resolved}" ]]; then
        echo -e "${ERR}Work dir $(printf '%q' "${WORK_DIR}") cannot be resolved.${NC}" >&2
        exit 1
    fi
    # A newline would not survive the command substitutions that resolve
    # paths under the work dir: the deployment id and the WAL could be looked
    # for in another directory than the one cleaned. A symlink can resolve
    # to a path with a newline even when the argument has none.
    if [[ "${WORK_DIR}" == *$'\n'* || "${resolved}" == *$'\n'* ]]; then
        echo -e "${ERR}Work dir $(printf '%q' "${WORK_DIR}") contains a newline; use a path without one.${NC}" >&2
        exit 1
    fi
}

check_work_dir() {
    # Only attempt auto-detection if the user did not set --work-dir
    if [[ -z "${WORK_DIR}" ]]; then
        WORK_DIR="${DEFAULT_WORK_DIR}"
    fi

    require_resolved_work_dir

    # If the default work dir looks empty (no bin), try the typical install location
    if [[ "${WORK_DIR_USER_SET}" == "false" && ! -d "${WORK_DIR}/bin" ]]; then
        if [[ -d "${DEFAULT_INSTALL_WORK_DIR}/bin" ]]; then
            echo -e "${DEBUG}Default work dir missing binaries; using installed tree at ${DEFAULT_INSTALL_WORK_DIR}${NC}"
            WORK_DIR="${DEFAULT_INSTALL_WORK_DIR}"
            require_resolved_work_dir
        fi
    fi

    refresh_paths_for_work_dir

    if [[ ! -d "${WORK_DIR}/bin" ]]; then
        echo -e "${ERR}Work dir '${WORK_DIR}' does not look like an installed ChronoLog tree (missing bin/). Use --work-dir to point to your installation or run install.sh.${NC}"
        exit 1
    fi
}

# Prints "<pending_events> <pending_bytes>" from the exit-summary the keeper
# writes in its WAL directory at exit. Returns 1 when the file is missing or
# does not hold both counts: the keeper did not exit cleanly.
read_exit_summary() {
    local summary_file="$1/exit-summary"
    [[ -f "${summary_file}" ]] || return 1
    local line events bytes
    line=$(head -n 1 "${summary_file}")
    events=$(sed -n 's/.*pending_events=\([0-9][0-9]*\).*/\1/p' <<< "${line}")
    bytes=$(sed -n 's/.*pending_bytes=\([0-9][0-9]*\).*/\1/p' <<< "${line}")
    [[ -n "${events}" && -n "${bytes}" ]] || return 1
    echo "${events} ${bytes}"
}

# Prints a table of the exit-summary of every keeper whose generated conf in
# $1 has the WAL on. Returns 1 when any summary is missing (the keeper crashed
# or was killed) or shows events the grapher has not confirmed.
report_wal_exit_summaries() {
    local conf_dir="$1"
    local status=0 printed_header=false
    local conf wal_dir keeper counts events bytes state
    for conf in "${conf_dir}"/chrono-keeper-conf-*.json; do
        [[ -f "${conf}" ]] || continue
        [[ "$(jq -r '.chrono_keeper.WAL.enabled // false' "${conf}")" == "true" ]] || continue
        wal_dir=$(jq -r '.chrono_keeper.WAL.dir' "${conf}")
        keeper=$(basename "${conf}" .json)
        keeper="keeper-${keeper##*-}"
        if [[ "${printed_header}" == "false" ]]; then
            printf '%-12s %-14s %-14s %-8s %s\n' "KEEPER" "PENDING_EVENTS" "PENDING_BYTES" "STATE" "WAL_DIR"
            printed_header=true
        fi
        if counts=$(read_exit_summary "${wal_dir}"); then
            read -r events bytes <<< "${counts}"
            state=clean
            # Compare as strings: bash arithmetic wraps a count of 2^63 or more.
            if [[ ! "${events}" =~ ^0+$ ]]; then
                state=pending
                status=1
            fi
        else
            events=- bytes=- state=missing
            status=1
        fi
        printf '%-12s %-14s %-14s %-8s %s\n' "${keeper}" "${events}" "${bytes}" "${state}" "${wal_dir}"
    done
    return ${status}
}

# Checks the keeper WAL directories under $1 before they are removed, and
# removes nothing. Refuses when any of them has no exit-summary or one with
# pending events, unless $2 is true: those events are durable but the grapher
# has not confirmed them, and only that keeper's next start replays them. An
# empty directory holds nothing to lose.
check_wal_dirs() {
    local wal_root="$1"
    local force="$2"
    [[ -d "${wal_root}" ]] || return 0
    local refused=() dir counts events
    for dir in "${wal_root}"/keeper-*; do
        [[ -d "${dir}" ]] || continue
        [[ -n "$(ls -A "${dir}")" ]] || continue
        if counts=$(read_exit_summary "${dir}"); then
            events=${counts%% *}
            [[ "${events}" =~ ^0+$ ]] && continue
            refused+=("${dir} (${events} pending events)")
        else
            refused+=("${dir} (no exit-summary)")
        fi
    done
    if (( ${#refused[@]} > 0 )); then
        if [[ "${force}" != "true" ]]; then
            echo -e "${ERR}Refusing to remove keeper WAL directories with unconfirmed events:${NC}" >&2
            printf '  %s\n' "${refused[@]}" >&2
            echo -e "${ERR}Start the keepers again to replay them, or pass --force to discard them.${NC}" >&2
            return 1
        fi
        echo -e "${DEBUG}--force: discarding unconfirmed events in:${NC}"
        printf '  %s\n' "${refused[@]}"
    fi
}

# Removes the keeper WAL directories under $1, and $1 once it is empty.
# check_wal_dirs decides whether they may go.
remove_wal_dirs() {
    local wal_root="$1" dir
    [[ -d "${wal_root}" ]] || return 0
    echo -e "${DEBUG}Removing keeper WAL directories under ${wal_root}${NC}"
    rm -rf -- "${wal_root}"/keeper-* || return 1
    for dir in "${wal_root}"/keeper-*; do
        if [[ -e "${dir}" || -L "${dir}" ]]; then
            echo -e "${ERR}Keeper WAL directory ${dir} was not removed${NC}" >&2
            return 1
        fi
    done
    rmdir -- "${wal_root}" 2>/dev/null || true
}

# Checks, then removes, the keeper WAL directories under $1; see
# check_wal_dirs.
clean_wal_dirs() {
    check_wal_dirs "$1" "$2" && remove_wal_dirs "$1"
}

# Relaunches keeper $1 of the running deployment with the conf start generated
# for it, so it reuses the same ports and WAL directory. Regenerates nothing.
restart_keeper() {
    local n="$1"
    local conf="${CONF_DIR}/chrono-keeper-conf-${n}.json"
    if [[ ! -f "${conf}" ]]; then
        echo -e "${ERR}No generated configuration ${conf}; start the deployment first.${NC}" >&2
        return 1
    fi
    echo -e "${DEBUG}Relaunching ${KEEPER_BIN} --config ${conf} ...${NC}"
    # The lifecycle refuses while the recorded keeper still runs, and replaces
    # its record only once that process is gone. It appends to the launch log,
    # so the log of the run that died is kept.
    lifecycle restart-keeper --executable "${KEEPER_BIN}" --config "${conf}" \
        --output "${MONITOR_DIR}/chrono-keeper-${n}.launch.log"
}

# Kills the visor of the running deployment (SIGTERM, then SIGKILL after a short
# grace) and relaunches it with the conf start generated for it. The other
# daemons keep running. The visor's managed stop waits for every daemon to
# unregister, so a stop of the visor alone cannot do this. lifecycle exports
# FI_TCP_IFACE through select_tcp_iface, as for every other call.
restart_visor() {
    local conf="${CONF_DIR}/chrono-visor-conf.json"
    if [[ ! -f "${conf}" ]]; then
        echo -e "${ERR}No generated configuration ${conf}; start the deployment first.${NC}" >&2
        return 1
    fi
    echo -e "${DEBUG}Relaunching ${VISOR_BIN} --config ${conf} ...${NC}"
    lifecycle restart-visor --executable "${VISOR_BIN}" --config "${conf}" \
        --output "${MONITOR_DIR}/chrono-visor.launch.log"
}

# Main functions ------------------------------------------------------------------------------------
start() {
    echo -e "${INFO}Preparing to start ChronoLog...${NC}"
    check_work_dir
    fence_mutation start
    mkdir -p "${MONITOR_DIR}" "${OUTPUT_DIR}"
    check_installation
    ensure_deployment_id || {
        echo -e "${ERR}Could not write the deployment id in ${WORK_DIR}/visor${NC}" >&2
        exit 1
    }
    local wal_root=""
    if wal_enabled; then
        wal_root=$(realpath -m "${WORK_DIR}/wal")
    fi
    local live_tail=""
    if live_tail_enabled; then
        live_tail=1
    fi
    generate_config_files "${NUM_KEEPERS}" "${CONF_FILE}" "${CONF_DIR}" "${OUTPUT_DIR}" "${NUM_RECORDING_GROUPS}" "${MONITOR_DIR}" "${CLIENT_CONF_FILE}" "${wal_root}" "$(visor_catalog_path)" "${live_tail}"
    echo -e "${INFO}Starting ChronoLog...${NC}"
    start_service "${VISOR_BIN}" "${CONF_DIR}/chrono-visor-conf.json" visor "chrono-visor.launch.log"
    for (( i=1; i<=NUM_RECORDING_GROUPS; i++ )); do
        start_service "${GRAPHER_BIN}" "${CONF_DIR}/chrono-grapher-conf-$i.json" grapher "chrono-grapher-$i.launch.log"
    done
    for (( i=1; i<=NUM_RECORDING_GROUPS; i++ )); do
        start_service "${PLAYER_BIN}" "${CONF_DIR}/chrono-player-conf-$i.json" player "chrono-player-$i.launch.log"
    done
    for (( i=1; i<=NUM_KEEPERS; i++ )); do
        start_service "${KEEPER_BIN}" "${CONF_DIR}/chrono-keeper-conf-$i.json" keeper "chrono-keeper-$i.launch.log"
    done
    echo -e "${INFO}ChronoLog Started.${NC}"
}

stop() {
    echo -e "${INFO}Stopping ChronoLog...${NC}"
    check_work_dir
    # A keeper waits up to shutdown_confirm_timeout_secs for the grapher to
    # confirm its last chunks before it exits, so the one stop budget covers
    # that wait plus 90 s for the keepers' other work and 90 s for the player,
    # grapher and visor, as v3.4.0's separate waits did (240 s per keeper with
    # the default 150 s, 30 s for each other service).
    local confirm_secs
    confirm_secs=$(jq -r '.chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs // 150' \
        "${CONF_FILE}" 2> /dev/null || true)
    case "${confirm_secs}" in '' | *[!0-9]*) confirm_secs=150 ;; esac
    # An incomplete stop (-27) leaves every service and record in place, so
    # there is no table to read yet.
    lifecycle --budget-ms $(((confirm_secs + 180) * 1000)) stop || exit $?
    echo -e "${INFO}All recorded ChronoLog processes stopped.${NC}"
    # Each keeper with the WAL on writes exit-summary as it exits.
    if ! report_wal_exit_summaries "${CONF_DIR}"; then
        echo -e "${ERR}A keeper WAL has no exit-summary (the keeper crashed or was killed) or holds unconfirmed events; see the table above.${NC}"
        exit 1
    fi
}

restart() {
    check_work_dir
    if ${RESTART_VISOR}; then
        echo -e "${INFO}Restarting the visor...${NC}"
        # 3: the visor exited during startup; any other failure leaves the
        # outcome unknown.
        local visor_status=0
        restart_visor || visor_status=$?
        if [[ ${visor_status} -eq 3 ]]; then
            echo -e "${ERR}The visor exited during startup; see its launch log.${NC}" >&2
            exit 3
        fi
        [[ ${visor_status} -eq 0 ]] || exit 1
        echo -e "${INFO}Visor relaunched.${NC}"
        return 0
    fi
    echo -e "${INFO}Restarting keeper ${RESTART_KEEPER_INDEX}...${NC}"
    # 3: the keeper exited during startup (a WAL it cannot recover, for one);
    # any other failure leaves the outcome unknown.
    local status=0
    restart_keeper "${RESTART_KEEPER_INDEX}" || status=$?
    if [[ ${status} -eq 3 ]]; then
        echo -e "${ERR}Keeper ${RESTART_KEEPER_INDEX} exited during startup; see its launch log.${NC}" >&2
        exit 3
    fi
    [[ ${status} -eq 0 ]] || exit 1
    echo -e "${INFO}Keeper ${RESTART_KEEPER_INDEX} relaunched.${NC}"
}

# The visor's catalog file, in the work directory's visor directory.
visor_catalog_path() {
    realpath -m "${WORK_DIR}/visor/catalog.sqlite"
}

# The deployment's id file, <work>/visor/deployment-id: the path chronolog-mcp
# reads, always, wherever the catalog file links. chronolog-mcp keys its
# recovery state by it, so a saved outcome is never reused on another
# deployment. The file name itself is not resolved: a symlink there is
# replaced or removed, never followed. Fails, printing nothing, when realpath
# cannot resolve the work directory or its resolved path holds a newline: a
# command substitution would cut a trailing one and name another directory.
deployment_id_path() {
    local work
    work=$(realpath -m -- "${WORK_DIR}" && printf x) || return 1
    work=${work%$'\nx'}
    [[ -n "${work}" && "${work}" != *$'\n'* ]] || return 1
    printf '%s/visor/deployment-id\n' "${work}"
}

# Writes a random id (32 hex digits and a newline, mode 0600) to the
# deployment id file unless it is a plain file that holds one, as
# chronolog-mcp reads it: exactly 32 lowercase hex digits and an optional
# newline. A restart keeps it; --clean removes it, so the next start makes a
# new one. Written to a temp file and renamed, so a reader never sees a
# partial id, and a symlink at the path is replaced without touching its
# target.
ensure_deployment_id() {
    local path dir id tmp size
    path=$(deployment_id_path) || return 1
    if [[ ! -L "${path}" && -f "${path}" ]]; then
        size=$(wc -c < "${path}" 2> /dev/null) || size=
        if [[ "${size}" =~ ^3[23]$ && "$(head -c 32 -- "${path}" 2> /dev/null)" =~ ^[0-9a-f]{32}$ ]] \
            && { [[ ${size} -eq 32 ]] || [[ "$(tail -c 1 -- "${path}" | od -An -tx1 | tr -d ' \n')" == 0a ]]; }; then
            return 0
        fi
    fi
    dir=$(dirname "${path}")
    mkdir -p -- "${dir}" || return 1
    id=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n') || return 1
    [[ "${id}" =~ ^[0-9a-f]{32}$ ]] || return 1
    tmp=$(mktemp "${dir}/.deployment-id.XXXXXX") || return 1
    if ! { chmod 600 -- "${tmp}" && printf '%s\n' "${id}" > "${tmp}" && mv -fT -- "${tmp}" "${path}"; }; then
        rm -f -- "${tmp}"
        return 1
    fi
}

# Removes the deployment id file at the path chronolog-mcp reads (a symlink
# there is removed, not its target). --clean runs it before the catalog goes,
# so neither a catalog file that links elsewhere nor a clean interrupted after
# this step leaves the old id in place.
clean_deployment_id() {
    local path existed=0
    path=$(deployment_id_path) || return 1
    # -e and -L are false when visor/ cannot be traversed, so attempt the
    # removal directly. rm -f fails on EACCES; a missing file stays success.
    if [[ -e "${path}" || -L "${path}" ]]; then
        existed=1
    fi
    rm -f -- "${path}" || return 1
    if [[ -e "${path}" || -L "${path}" ]]; then
        echo -e "${ERR}Deployment id file ${path} was not removed${NC}" >&2
        return 1
    fi
    if [[ ${existed} -eq 1 ]]; then
        echo -e "${DEBUG}Removed deployment id file ${path}${NC}"
    fi
}

# Removes the catalog file and its -wal and -shm siblings, so a cleaned
# deployment starts with no chronicles or stories that name deleted archive
# files. Takes the catalog path; only those three names are touched.
clean_visor_catalog() {
    local catalog=$1
    [[ -n "${catalog}" ]] || return 0
    local file
    for file in "${catalog}" "${catalog}-wal" "${catalog}-shm"; do
        if [[ -e "${file}" || -L "${file}" ]]; then
            rm -f -- "${file}" || return 1
            if [[ -e "${file}" || -L "${file}" ]]; then
                echo -e "${ERR}Visor catalog file ${file} was not removed${NC}" >&2
                return 1
            fi
            echo -e "${DEBUG}Removed visor catalog file ${file}${NC}"
        fi
    done
    rmdir -- "$(dirname "${catalog}")" 2> /dev/null || true
}

clean() {
    echo -e "${INFO}Cleaning ChronoLog...${NC}"
    check_work_dir
    fence_mutation clean
    # First, and removing nothing, so a refusal leaves the generated confs a
    # restart needs, the deployment id, the catalog and the archive.
    check_wal_dirs "${WORK_DIR}/wal" "${force}" || exit 1

    # The deployment id goes next, before anything is deleted: once it is
    # gone, chronolog-mcp treats the deployment as new even if the rest of the
    # clean does not finish, so no saved receipt outlives the WAL or the
    # archive that held its event.
    echo -e "${DEBUG}Removing deployment id${NC}"
    clean_deployment_id || {
        echo -e "${ERR}Deployment id not removed; the WAL, the catalog and the archive in ${OUTPUT_DIR} are kept. Run --clean again${NC}" >&2
        exit 1
    }

    remove_wal_dirs "${WORK_DIR}/wal" || {
        echo -e "${ERR}Keeper WAL not removed; the catalog and the archive in ${OUTPUT_DIR} are kept. Run --clean again${NC}" >&2
        exit 1
    }

    # Before the confs, the logs and the archive: a catalog that cannot be
    # removed keeps all three, and a catalog without its archive would name
    # files that are gone.

    echo -e "${DEBUG}Removing visor catalog${NC}"
    clean_visor_catalog "$(visor_catalog_path)" || {
        echo -e "${ERR}Visor catalog not removed; the archive in ${OUTPUT_DIR} is kept. Run --clean again${NC}" >&2
        exit 1
    }

    echo -e "${DEBUG}Removing config files${NC}"
    rm -f "${CONF_DIR}/chrono-grapher-conf"*.json
    rm -f "${CONF_DIR}/chrono-player-conf"*.json
    rm -f "${CONF_DIR}/chrono-keeper-conf"*.json
    rm -f "${CONF_DIR}/chrono-visor-conf.json"
    rm -f "${CONF_DIR}/chrono-client-conf.json"

    echo -e "${DEBUG}Removing log files${NC}"
    rm -f "${MONITOR_DIR}"/*.log

    echo -e "${DEBUG}Removing output files${NC}"
    clean_output_dir "${OUTPUT_DIR}"

    echo -e "${INFO}ChronoLog cleaning done.${NC}"
}

# Removes the archive the deployment wrote into the output directory, and
# nothing else; see archive_cleanup.sh.
clean_output_dir() {
    bash "${SCRIPT_DIR}/archive_cleanup.sh" "$1"
}

wal_enabled() {
    [[ "${WAL_ENABLED}" == "1" || "${WAL_ENABLED}" == "true" ]]
}

live_tail_enabled() {
    [[ "${LIVE_TAIL}" == "1" || "${LIVE_TAIL}" == "true" ]]
}

usage() {
    echo "Usage: $0 [options]"
    echo ""
    echo "Execution Modes (Select only ONE):"
    echo "  -d|--start          Start ChronoLog Deployment"
    echo "  -s|--stop           Stop ChronoLog Deployment"
    echo "  -c|--clean          Clean ChronoLog logging artifacts"
    echo "  --restart-keeper <n>  Relaunch keeper n with its generated configuration"
    echo "  --restart-visor     Kill the visor (SIGTERM, then SIGKILL after 3 s) and relaunch it with its generated"
    echo "                      configuration; the other daemons keep running and register with it again"
    echo ""
    echo "Deployment Options:"
    echo "  -k|--keepers <number>            Total number of keeper processes (default: 1)"
    echo "  -r|--record-groups <number>      Number of recording groups/graphers (default: 1)"
    echo "  --wal                            Turn the keeper WAL on, in work_dir/wal/keeper-<n> (also WAL_ENABLED=1)"
    echo "  --live-tail                      Turn live_tail_read on in each generated keeper config (also LIVE_TAIL=1)"
    echo "  --force                          With --clean, remove keeper WAL directories that hold unconfirmed events"
    echo ""
    echo "Directory Settings:"
    echo "  -w|--work-dir <path>             Working directory (default: script_dir/..)"
    echo "  -m|--monitor-dir <path>          Monitor directory (default: work_dir/monitor)"
    echo "  -u|--output-dir <path>           Output directory (default: work_dir/output)"
    echo ""
    echo "Binary Paths:"
    echo "  -v|--visor-bin <path>            Path to ChronoVisor binary (default: work_dir/bin/chrono-visor)"
    echo "  -g|--grapher-bin <path>          Path to ChronoGrapher binary (default: work_dir/bin/chrono-grapher)"
    echo "  -p|--keeper-bin <path>           Path to ChronoKeeper binary (default: work_dir/bin/chrono-keeper)"
    echo "  -a|--player-bin <path>           Path to ChronoPlayer binary (default: work_dir/bin/chrono-player)"
    echo ""
    echo "Configuration Settings:"
    echo "  -f|--conf-file <path>            Path to configuration file (default: work_dir/conf/default-chrono-conf.json);"
    echo "                                   the generated confs go in its directory. Give stop, restart and clean the same -f"
    echo "  -n|--client-conf-file <path>     Path to client configuration file (default: work_dir/conf/default-chrono-client-conf.json)"
    echo ""
    echo "Examples:"
    echo "  Start with defaults from install tree:"
    echo "    $0 --start"
    echo ""
    echo "  Start with 5 keepers and 2 recording groups:"
    echo "    $0 --start --keepers 5 --record-groups 2"
    echo ""
    exit 1
}

parse_args() {
    while [[ "$#" -gt 0 ]]; do
        case "$1" in
            -h|--help)
                usage;
                shift ;;
            -d|--start)
                start=true
                ((++EXEC_MODE_COUNT))
                shift ;;
            -s|--stop)
                stop=true
                ((++EXEC_MODE_COUNT))
                shift ;;
            -c|--clean)
                clean=true
                ((++EXEC_MODE_COUNT))
                shift ;;
            --restart-keeper)
                if [[ ! "${2:-}" =~ ^[1-9][0-9]*$ ]]; then
                    echo -e "${ERR}--restart-keeper needs a keeper number starting at 1, got '${2:-}'${NC}"
                    usage
                fi
                restart=true
                RESTART_KEEPER_INDEX="$2"
                ((++EXEC_MODE_COUNT))
                shift 2 ;;
            --restart-visor)
                restart=true
                RESTART_VISOR=true
                ((++EXEC_MODE_COUNT))
                shift ;;
            --wal)
                WAL_ENABLED=1
                shift ;;
            --live-tail)
                LIVE_TAIL=1
                shift ;;
            --force)
                force=true
                shift ;;
            -k|--keepers)
                NUM_KEEPERS="$2"
                shift 2 ;;
            -r|--record-groups)
                NUM_RECORDING_GROUPS="$2"
                shift 2 ;;
            -w|--work-dir)
                WORK_DIR="${2%/}"
                WORK_DIR_USER_SET=true
                # Path derivation happens in refresh_paths_for_work_dir() after
                # arg parsing completes, so --output-dir / --monitor-dir are
                # honored regardless of argv order.
                shift 2 ;;
            -u|--output-dir)
                OUTPUT_DIR=$(realpath -m "$2")
                OUTPUT_DIR_USER_SET=true
                shift 2 ;;
            -m|--monitor-dir)
                MONITOR_DIR=$(realpath -m "$2")
                MONITOR_DIR_USER_SET=true
                shift 2 ;;
            -v|--visor-bin)
                VISOR_BIN=$(realpath -m "$2")
                VISOR_BIN_USER_SET=true
                shift 2 ;;
            -g|--grapher-bin)
                GRAPHER_BIN=$(realpath -m "$2")
                GRAPHER_BIN_USER_SET=true
                shift 2 ;;
            -p|--keeper-bin)
                KEEPER_BIN=$(realpath -m "$2")
                KEEPER_BIN_USER_SET=true
                shift 2 ;;
            -a|--player-bin)
                PLAYER_BIN=$(realpath -m "$2")
                PLAYER_BIN_USER_SET=true
                shift 2 ;;
            -f|--conf-file)
                CONF_FILE=$(realpath -m "$2")
                CONF_DIR=$(dirname "${CONF_FILE}")
                CONF_FILE_USER_SET=true
                shift 2 ;;
            -n|--client-conf-file)
                CLIENT_CONF_FILE=$(realpath -m "$2")
                CLIENT_CONF_FILE_USER_SET=true
                shift 2 ;;
            *)
                echo -e "${ERR}Unknown option: $1${NC}"
                usage ;;
        esac
    done

    if [[ $EXEC_MODE_COUNT -gt 1 ]]; then
        echo -e "${ERR}Error: Only one execution mode can be selected at a time.${NC}"
        usage
    elif [[ $EXEC_MODE_COUNT -eq 0 ]]; then
        echo -e "${ERR}Error: Please specify an execution mode (start, stop, clean, restart-keeper or restart-visor).${NC}"
        usage
    fi
}

# Entry ---------------------------------------------------------------------------------------------
parse_args "$@"

if ${start}; then
    start
elif ${stop}; then
    stop
elif ${clean}; then
    clean
elif ${restart}; then
    restart
else
    echo -e "${ERR}Please select start, stop or clean mode${NC}"
    usage
fi
