#!/bin/bash
# Deployment helper that runs directly from an installed ChronoLog tree.
# Supports starting, stopping, and cleaning a cluster/Slurm single-user deployment
# without requiring the source repository.

set -e
ORIGINAL_ARGUMENTS=("$@")

# Define some colors
ERR='\033[7;37m\033[41m'
INFO='\033[7;49m\033[92m'
DEBUG='\033[0;33m'
WARN='\033[1;33m'
NC='\033[0m' # No Color

# Basics
USER=$(whoami)

# Default values
BUILD_TYPE="Release"
NUM_RECORDING_GROUP=1

# Directories (with defaults based on script location)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK_DIR="$(realpath -m "${SCRIPT_DIR}/..")"
LIB_DIR="${WORK_DIR}/lib"
CONF_DIR="${WORK_DIR}/conf"
BIN_DIR="${WORK_DIR}/bin"
MONITOR_DIR="${WORK_DIR}/monitor"
OUTPUT_DIR="${WORK_DIR}/output"

# Binary names
VISOR_BIN_FILE_NAME="chrono-visor"
GRAPHER_BIN_FILE_NAME="chrono-grapher"
KEEPER_BIN_FILE_NAME="chrono-keeper"
PLAYER_BIN_FILE_NAME="chrono-player"

# Binary paths (with defaults)
VISOR_BIN="${BIN_DIR}/${VISOR_BIN_FILE_NAME}"
GRAPHER_BIN="${BIN_DIR}/${GRAPHER_BIN_FILE_NAME}"
KEEPER_BIN="${BIN_DIR}/${KEEPER_BIN_FILE_NAME}"
PLAYER_BIN="${BIN_DIR}/${PLAYER_BIN_FILE_NAME}"
VISOR_BIN_DIR="${BIN_DIR}"
GRAPHER_BIN_DIR="${BIN_DIR}"
KEEPER_BIN_DIR="${BIN_DIR}"
PLAYER_BIN_DIR="${BIN_DIR}"

# Configuration file and component-specific conf arguments (with defaults)
CONF_FILE="${WORK_DIR}/conf/default-chrono-conf.json"
CLIENT_CONF_FILE="${WORK_DIR}/conf/default-chrono-client-conf.json"
VISOR_ARGS="--config ${CONF_FILE}"
GRAPHER_ARGS="--config ${CONF_FILE}"
KEEPER_ARGS="--config ${CONF_FILE}"
PLAYER_ARGS="--config ${CONF_FILE}"

# Hosts files (with defaults)
VISOR_HOSTS="${WORK_DIR}/conf/hosts_visor"
GRAPHER_HOSTS="${WORK_DIR}/conf/hosts_grapher"
KEEPER_HOSTS="${WORK_DIR}/conf/hosts_keeper"
PLAYER_HOSTS="${WORK_DIR}/conf/hosts_player"

# Cluster specific settings
HOSTNAME_HS_NET_SUFFIX=""
JOB_ID=""

# Operation flags
start=false
stop=false
clean=false
restart=false
force=false
RESTART_KEEPER_HOST=""
RESTART_VISOR=false

# The keeper WAL is on with --wal, --wal-dir or WAL_ENABLED=1 in the environment.
# WAL_DIR_LIST, from --wal-dir, replaces the discovery in wal_dir_probe.sh.
WAL_ENABLED="${WAL_ENABLED:-0}"
WAL_DIR_LIST=""

# The directory for the visor's catalog file, from --catalog-dir; empty keeps a
# catalog_db_path the conf already names, or ${WORK_DIR}/visor.
CATALOG_DIR=""

# Verbose flag
verbose=false

usage() {
  echo "Usage: $0 [options]"
  echo ""
  echo "Execution Modes (Select only ONE):"
  echo "  -d|--start          Start ChronoLog deployment"
  echo "  -s|--stop           Stop ChronoLog deployment"
  echo "  -c|--clean          Clean ChronoLog logging artifacts and generated files"
  echo "  --restart-keeper <host>  Relaunch the keeper on <host> with the configuration start generated for it;"
  echo "                           it relaunches every keeper conf for <host>, so it cannot restart one of two"
  echo "                           keepers on one host (two cannot run there today: every conf has the same ports)."
  echo "                           Like --stop and --clean, it needs the options start was given (--keeper-bin,"
  echo "                           --work-dir, --conf-file, ...): it finds a running keeper by its binary and conf"
  echo "  --restart-visor          Kill the visor on the first host of the visor hosts file (SIGTERM, then SIGKILL after"
  echo "                           3 s) and relaunch it with the configuration start generated for it; the other"
  echo "                           daemons keep running and register with it again. Needs the same options as --restart-keeper"
  echo ""
  echo "Deployment Options:"
  echo "  -r|--record-groups <number>      Number of RecordingGroups/ChronoGraphers"
  echo "  -j|--job-id <number>             Slurm job ID to derive hosts (optional)"
  echo "  -q|--visor-hosts <path>          Hosts file for ChronoVisor (default: work_dir/conf/hosts_visor)"
  echo "  -k|--grapher-hosts <path>        Hosts file for ChronoGrapher (default: work_dir/conf/hosts_grapher)"
  echo "  -o|--keeper-hosts <path>         Hosts file for ChronoKeeper (default: work_dir/conf/hosts_keeper)"
  echo ""
  echo "Directory Settings:"
  echo "  -w|--work-dir <path>             Working directory (default: script_dir/..)"
  echo "  -m|--monitor-dir <path>          Monitoring directory (default: work_dir/monitor)"
  echo "  -u|--output-dir <path>           Output directory (default: work_dir/output)"
  echo ""
  echo "Binary Paths:"
  echo "  -v|--visor-bin <path>            ChronoVisor binary (default: work_dir/bin/chrono-visor)"
  echo "  -g|--grapher-bin <path>          ChronoGrapher binary (default: work_dir/bin/chrono-grapher)"
  echo "  -p|--keeper-bin <path>           ChronoKeeper binary (default: work_dir/bin/chrono-keeper)"
  echo "  -a|--player-bin <path>           ChronoPlayer binary (default: work_dir/bin/chrono-player)"
  echo ""
  echo "Configuration Settings:"
  echo "  -f|--conf-file <path>            Main configuration file (default: work_dir/conf/default-chrono-conf.json)"
  echo "  -n|--client-conf-file <path>     Client configuration file (default: work_dir/conf/default-chrono-client-conf.json)"
  echo ""
  echo "Visor Catalog Settings:"
  echo "  --catalog-dir <absolute-path>             Directory of the visor's catalog.sqlite, on the visor host (default: an absolute"
  echo "                                   chrono_visor.catalog_db_path in the conf file, else work_dir/visor). It should be on"
  echo "                                   local storage: a warning is printed when that file system is NFS. --clean removes the"
  echo "                                   catalog files the conf names, on the visor host."
  echo "                                   start writes this path into the conf file; later starts and --clean use it without the"
  echo "                                   option. --clean needs the same -f conf file that start used. A reinstall resets the"
  echo "                                   conf: give --catalog-dir to --clean again after one; it overrides the conf"
  echo ""
  echo "Keeper WAL Settings:"
  echo "  --wal                            Turn the keeper WAL on (also WAL_ENABLED=1); each keeper host gets a directory"
  echo "                                   on a local non-OS drive with an existing <mount>/\$USER, chosen by wal_dir_probe.sh"
  echo "  --wal-dir <A[:B:...]>            Turn the keeper WAL on and try these bases in order instead; the deploy fails"
  echo "                                   when no entry is usable on a keeper host. A single path is used as given."
  echo "                                   <hash of work_dir>/<recording group> is appended to the base"
  echo "  --force                          With --clean, remove keeper WAL directories whose exit-summary is missing or"
  echo "                                   shows events the grapher has not confirmed"
  echo ""
  echo "Miscellaneous Options:"
  echo "  -e|--verbose                     Enable verbose output"
  echo ""
  echo "Examples:"
  echo "  Start using defaults from the installed tree:"
  echo "    $0 --start"
  echo ""
  echo "  Start using hosts from a Slurm job with two recording groups:"
  echo "    $0 --start --job-id <job_id> --record-groups 2"
  echo ""
  echo "  Stop deployment using defaults:"
  echo "    $0 --stop"
  echo ""
  echo "  Relaunch the keeper on one host after it crashed, so it replays its WAL:"
  echo "    $0 --restart-keeper <host>"
  echo ""
  echo "  Kill and relaunch the visor, as a visor crash and restart would:"
  echo "    $0 --restart-visor"
  echo ""
  exit 1
}

check_dependencies() {
  local dependencies=("jq" "parallel-ssh" "ssh" "ldd" "python3" "readlink" "realpath" "chrpath" "sha256sum")

  echo -e "${DEBUG}Checking required dependencies...${NC}"
  for dep in "${dependencies[@]}"; do
    if ! command -v "$dep" &>/dev/null; then
      echo -e "${ERR}Dependency $dep is not installed. Please install it and try again.${NC}"
      exit 1
    fi
  done
  echo -e "${DEBUG}All required dependencies are installed.${NC}"
}

check_file_existence() {
  local file=$1
  if [[ ! -f ${file} ]]; then
    echo -e "${ERR}${file} does not exist, exiting ...${NC}" >&2
    exit 1
  fi
}

check_hosts_files() {
  echo -e "${INFO}Checking hosts files...${NC}"
  check_file_existence "${VISOR_HOSTS}"
  check_file_existence "${GRAPHER_HOSTS}"
  check_file_existence "${KEEPER_HOSTS}"
  check_file_existence "${PLAYER_HOSTS}"

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check hosts files done${NC}" || true
}

check_bin_files() {
  echo -e "${INFO}Checking binary files...${NC}"
  check_file_existence "${VISOR_BIN}"
  check_file_existence "${GRAPHER_BIN}"
  check_file_existence "${KEEPER_BIN}"
  check_file_existence "${PLAYER_BIN}"

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check binary files done${NC}" || true
}

check_rpc_comm_conf() {
  echo -e "${INFO}Checking if rpc conf matches on both communication ends ...${NC}"
  check_file_existence "${CONF_FILE}"
  check_file_existence "${CLIENT_CONF_FILE}"

  # for VisorClientPortalService, Client->Visor
  visor_client_portal_rpc_in_visor=$(jq '.chrono_visor.VisorClientPortalService.rpc' "${CONF_FILE}")
  visor_client_portal_rpc_in_client=$(jq '.chrono_client.VisorClientPortalService.rpc' "${CLIENT_CONF_FILE}")
  [[ "${visor_client_portal_rpc_in_visor}" != "${visor_client_portal_rpc_in_client}" ]] && echo -e "${ERR}mismatched VisorClientPortalService conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  # for VisorKeeperRegistryService, Keeper->Visor
  visor_keeper_registry_rpc_in_visor=$(jq '.chrono_visor.VisorKeeperRegistryService.rpc' "${CONF_FILE}")
  visor_keeper_registry_rpc_in_keeper=$(jq '.chrono_keeper.VisorKeeperRegistryService.rpc' "${CONF_FILE}")
  [[ "${visor_keeper_registry_rpc_in_visor}" != "${visor_keeper_registry_rpc_in_keeper}" ]] && echo -e "${ERR}mismatched VisorKeeperRegistryService conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  # for VisorGrapherRegistryService, Grapher->Visor
  visor_grapher_registry_rpc_in_grapher=$(jq '.chrono_grapher.VisorRegistryService.rpc' "${CONF_FILE}")
  [[ "${visor_keeper_registry_rpc_in_visor}" != "${visor_grapher_registry_rpc_in_grapher}" ]] && echo -e "${ERR}mismatched VisorGrapherRegistryService conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  # for VisorPlayerRegistryService, Player->Visor
  visor_player_registry_rpc_in_player=$(jq '.chrono_player.VisorRegistryService.rpc' "${CONF_FILE}")
  [[ "${visor_keeper_registry_rpc_in_visor}" != "${visor_player_registry_rpc_in_player}" ]] && echo -e "${ERR}mismatched VisorPlayerRegistryService conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  # for KeeperGrapherDrainService, Keeper->Grapher
  keeper_grapher_drain_rpc_in_keeper=$(jq '.chrono_keeper.KeeperGrapherDrainService.rpc' "${CONF_FILE}")
  keeper_grapher_drain_rpc_in_grapher=$(jq '.chrono_grapher.KeeperGrapherDrainService.rpc' "${CONF_FILE}")
  [[ "${keeper_grapher_drain_rpc_in_keeper}" != "${keeper_grapher_drain_rpc_in_grapher}" ]] && echo -e "${ERR}mismatched KeeperGrapherDrainService conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  # dataStoreAdminService protocol consistency
  keeper_data_store_admin_protocol=$(jq '.chrono_keeper.KeeperDataStoreAdminService.rpc.protocol_conf' "${CONF_FILE}")
  grapher_data_store_admin_protocol=$(jq '.chrono_grapher.DataStoreAdminService.rpc.protocol_conf' "${CONF_FILE}")
  player_data_store_admin_protocol=$(jq '.chrono_player.PlayerStoreAdminService.rpc.protocol_conf' "${CONF_FILE}")
  [[ "${keeper_data_store_admin_protocol}" != "${grapher_data_store_admin_protocol}" ]] && echo -e "${ERR}mismatched protocol for DataStoreAdminService in Keeper and Grapher conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1
  [[ "${keeper_data_store_admin_protocol}" != "${player_data_store_admin_protocol}" ]] && echo -e "${ERR}mismatched protocol for DataStoreAdminService in Keeper and Player conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1
  [[ "${grapher_data_store_admin_protocol}" != "${player_data_store_admin_protocol}" ]] && echo -e "${ERR}mismatched protocol for DataStoreAdminService in Grapher and Player conf in ${CONF_FILE}, exiting ...${NC}" >&2 && exit 1

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check rpc conf done${NC}" || true
}

# A player finds archive files through the manifest logs the graphers append to in the
# archive directory, and finds the logs by listing <archive>/%manifest/. Two NFS client
# caches can hide a written chunk's events from a replay that still reports success:
#  - nocto: NFS shows a player what a grapher appended once the player opens the log
#    again (close-to-open consistency); with nocto the player can go on reading a log as
#    it was for up to acregmax, while a keeper frees a written chunk
#    archive_visibility_delay_secs after the grapher confirms it.
#  - acdirmax: the listing of %manifest/ can be up to acdirmax old, so a log a grapher
#    creates while players run can go unseen that long. Windows are aligned to chunk
#    boundaries, so a grapher can write its first window one acceptance_window_secs
#    after it starts, and keepers free its chunks archive_visibility_delay_secs later.
# Cached failed lookups (lookupcache) do not matter: no archive path is ever removed and
# created again (see ArchiveLayout.h). Prints one line per problem for one player host's
# `findmnt -n -o FSTYPE,OPTIONS` output, or nothing when the mount is safe (see "Archive
# on a Shared File System" in the multi-node deployment docs).
archive_mount_warning() {
  local host=$1 mount_info=$2 first_free=$3
  local fstype=${mount_info%% *}
  local options=",${mount_info#* },"
  [[ "${fstype}" == nfs* ]] || return 0
  if [[ "${options}" == *",nocto,"* ]]; then
    echo "${host} mounts ${OUTPUT_DIR} over NFS with nocto: a player can keep reading an old copy of the" \
      "archive manifest, so a replay can miss events and still report success. Remove nocto from the" \
      "archive mount."
  fi
  [[ "${options}" == *",noac,"* ]] && return 0
  local acdirmax=60
  [[ "${options}" =~ ,actimeo=([0-9]+), ]] && acdirmax=${BASH_REMATCH[1]}
  [[ "${options}" =~ ,acdirmax=([0-9]+), ]] && acdirmax=${BASH_REMATCH[1]}
  if [[ ${acdirmax} -ge ${first_free} ]]; then
    echo "${host} mounts ${OUTPUT_DIR} over NFS with acdirmax=${acdirmax}: a player's listing of the" \
      "archive manifest can miss a grapher's new log for that long, while keepers can free the chunks" \
      "of its first window ${first_free} s after it starts, so a replay can miss events and still" \
      "report success. Mount the archive with acdirmax below ${first_free}."
  fi
}

check_archive_mount() {
  echo -e "${INFO}Checking the archive mount on ChronoPlayer hosts ...${NC}"
  # the earliest keepers free a chunk a grapher wrote after it started
  local first_free
  first_free=$(jq -r '(.chrono_grapher.DataStoreInternals.acceptance_window_secs // 60)
    + (.chrono_keeper.DataStoreInternals.archive_visibility_delay_secs // 10)' "${CONF_FILE}")
  local host mount_info warning line
  for host in $(sort -u "${PLAYER_HOSTS}"); do
    mount_info=$(ssh -n "${host}" "findmnt -n -o FSTYPE,OPTIONS --target '${OUTPUT_DIR}'" 2>/dev/null || true)
    if [[ -z "${mount_info}" ]]; then
      [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Could not read the mount of ${OUTPUT_DIR} on ${host}; not checked${NC}" || true
      continue
    fi
    warning=$(archive_mount_warning "${host}" "${mount_info}" "${first_free}")
    while IFS= read -r line; do
      [[ -n "${line}" ]] && echo -e "${WARN}WARNING: ${line}${NC}" >&2 || true
    done <<<"${warning}"
  done
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check archive mount done${NC}" || true
}

# Prints one "WARNING: ..." line when timedatectl does not report
# NTPSynchronized=yes, one when `chronyc tracking` reports a Leap status other
# than Normal, and one when it reports a System time offset, slow or fast,
# above half of the late bound in seconds. Both directions count: a keeper
# whose clock is ahead of a client refuses that client's events as late, and
# two hosts off by half the bound in opposite directions disagree by the whole
# bound. A timedatectl that is installed but exits nonzero, or prints nothing
# (it could not reach D-Bus), warns that synchronization could not be
# confirmed. Stdout of yes is trusted only together with exit status 0.
# Synchronization is confirmed by timedatectl reporting yes or by chronyc
# reporting Leap status Normal. When neither confirms it and neither has
# warned, for example both tools are missing or chronyc alone cannot reach its
# daemon, one warning says it could not be confirmed.
# Exits 0. check_host_clocks runs this once on each deployment host.
# deploy_local.sh does not.
host_clock_warnings() {
  local late=$1
  local sync offset_line offset direction ntp_status tracking leap
  local confirmed=false warned=false
  if command -v timedatectl >/dev/null 2>&1; then
    ntp_status=0
    sync=$(timedatectl show -p NTPSynchronized --value 2>/dev/null) || ntp_status=$?
    sync=${sync//$'\r'/}
    sync=${sync#"${sync%%[![:space:]]*}"}
    sync=${sync%"${sync##*[![:space:]]}"}
    if [[ "${ntp_status}" -ne 0 || -z "${sync}" ]]; then
      echo "WARNING: timedatectl did not report NTPSynchronized=yes; clock synchronization could not be confirmed."
      warned=true
    elif [[ "${sync}" != yes ]]; then
      echo "WARNING: timedatectl reports NTPSynchronized=${sync}. A keeper refuses an event stamped more than ingest_late_bound_secs behind its clock."
      warned=true
    else
      confirmed=true
    fi
  fi
  if command -v chronyc >/dev/null 2>&1; then
    tracking=$(chronyc tracking 2>/dev/null || true)
    leap=$(printf '%s\n' "${tracking}" | sed -n 's/^Leap status[[:space:]]*:[[:space:]]*//p' | head -n 1)
    leap=${leap%"${leap##*[![:space:]]}"}
    if [[ "${leap}" == Normal ]]; then
      confirmed=true
    elif [[ -n "${leap}" ]]; then
      echo "WARNING: chronyc tracking reports Leap status: ${leap}. A keeper refuses an event stamped more than ingest_late_bound_secs behind its clock."
      warned=true
    fi
    offset_line=$(printf '%s\n' "${tracking}" | sed -n 's/^System time[[:space:]]*:[[:space:]]*//p' | head -n 1)
    if [[ "${offset_line}" =~ ^([0-9]+([.][0-9]+)?)[[:space:]]+seconds[[:space:]]+(slow|fast)[[:space:]] ]]; then
      offset=${BASH_REMATCH[1]}
      direction=${BASH_REMATCH[3]}
      if awk -v off="${offset}" -v late="${late}" 'BEGIN { exit !(off > late / 2) }'; then
        echo "WARNING: chronyc tracking reports the system clock ${offset} seconds ${direction} of NTP time, above half of ingest_late_bound_secs (${late})."
      fi
    fi
  fi
  if [[ "${confirmed}" == false && "${warned}" == false ]]; then
    echo "WARNING: neither timedatectl nor chronyc confirmed that the clock is synchronized; clock synchronization could not be confirmed."
  fi
  return 0
}

# Warns, and never fails the deploy, when a host's clock is not synchronized or
# is offset from NTP by more than half of ingest_late_bound_secs. The bound is
# read from the keeper section of CONF_FILE and is 5 when the key is absent or
# not a positive integer. Each host in the visor, grapher, keeper and player
# hosts files is checked once, over ssh, the way the archive mount is checked.
# The check script is one base64 argument of the remote command. ssh -n does
# not forward stdin, so an ssh config with StdinNull, or any client that
# drops stdin, cannot discard the script. The remote command is POSIX:
# printf the base64, decode it, and run it with bash. -o StdinNull=no is not
# set. OpenSSH before 8.7 rejects an unknown option, and RHEL 8 ships 8.0,
# so a refused option would skip the host with no warning. ConnectTimeout
# covers the connection only: timeout bounds the whole probe, so a
# timedatectl that has connected and is waiting on D-Bus cannot hold up
# start. A probe that does not finish warns, and the next host is checked.
# A probe that ssh cannot run, such as an unreachable host, warns too.
check_host_clocks() {
  local late host remote_body remote_b64 reply line probe_status
  late=$(jq -r '.chrono_keeper.DataStoreInternals.ingest_late_bound_secs // 5' "${CONF_FILE}" 2>/dev/null || true)
  if [[ ! "${late}" =~ ^[1-9][0-9]*$ ]]; then
    late=5
  fi
  echo -e "${INFO}Checking clocks on deployment hosts ...${NC}"
  # $1 is for the remote bash -s, not this shell. base64 -w 0 keeps the
  # argument to [A-Za-z0-9+/=], which single quotes can carry.
  remote_body=$(declare -f host_clock_warnings)$'\n''host_clock_warnings "$1"'
  remote_b64=$(printf '%s\n' "${remote_body}" | base64 -w 0) || remote_b64=
  if [[ ! "${remote_b64}" =~ ^[A-Za-z0-9+/=]+$ ]]; then
    echo -e "${WARN}WARNING: the clock check could not be sent; deployment hosts were not checked.${NC}" >&2
    return 0
  fi
  while IFS= read -r host; do
    [[ -z "${host}" || "${host}" == \#* ]] && continue
    probe_status=0
    reply=$(timeout 20s ssh -n -o BatchMode=yes -o ConnectTimeout=10 "${host}" \
      "printf '%s' '${remote_b64}' | base64 -d | bash -s -- '${late}'" 2>/dev/null) || probe_status=$?
    if ((probe_status == 124)); then
      echo -e "${WARN}WARNING: ${host}: the clock could not be checked; the probe did not finish within 20 s.${NC}" >&2
    elif ((probe_status != 0)); then
      echo -e "${WARN}WARNING: ${host}: the clock could not be checked; the probe exited with status ${probe_status}.${NC}" >&2
    fi
    while IFS= read -r line; do
      [[ "${line}" == WARNING:* ]] && echo -e "${WARN}WARNING: ${host}: ${line#WARNING: }${NC}" >&2 || true
    done <<<"${reply}"
  done < <(sort -u "${VISOR_HOSTS}" "${GRAPHER_HOSTS}" "${KEEPER_HOSTS}" "${PLAYER_HOSTS}")
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check host clocks done${NC}" || true
  return 0
}

check_op_validity() {
  count=0
  [[ $start == true ]] && count=$((count + 1))
  [[ $stop == true ]] && count=$((count + 1))
  [[ $clean == true ]] && count=$((count + 1))
  [[ $restart == true ]] && count=$((count + 1))

  if [[ -n "${RESTART_KEEPER_HOST}" && "${RESTART_VISOR}" == true ]]; then
    echo -e "${ERR}Error: --restart-keeper and --restart-visor cannot be used together.${NC}" >&2
    usage
  fi

  if [[ $count -ne 1 ]]; then
    echo -e "${ERR}Error: Please select exactly one operation in start (-d), stop (-s), clean (-c), restart-keeper and restart-visor.${NC}" >&2
    usage
  fi
}

check_recording_group_mapping() {
  echo -e "${INFO}Checking recording group mapping ...${NC}"
  local num_keepers
  local num_recording_group

  touch "${KEEPER_HOSTS}"
  num_keepers=$(wc -l <"${KEEPER_HOSTS}")
  num_recording_group=${NUM_RECORDING_GROUP}
  if [[ "${num_recording_group}" -lt 1 ]] || [[ "${num_recording_group}" -gt "${num_keepers}" ]]; then
    echo -e "${ERR}NUM_RECORDING_GROUP must be greater than 0, less than or equal to the number of keepers (${num_keepers}), exiting ...${NC}" >&2
    exit 1
  fi

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Check recording group mapping done${NC}" || true
}

extract_shared_libraries() {
  local executable="$1"
  ldd_output=$(ldd ${executable} 2>/dev/null | grep '=>' | awk '{print $3}' | grep -v 'not' | grep -v '^/lib')
  echo "${ldd_output}"
}

copy_shared_libs_recursive() {
  local lib_path="$1"
  local dest_path="$2"
  local linked_to_lib_path

  linked_to_lib_path="$(readlink -f ${lib_path})"
  final_dest_lib_copies=false
  echo -e "${DEBUG}Copying ${lib_path} recursively ...${NC}"
  while [ "$final_dest_lib_copies" != true ]; do
    cp -P "$lib_path" "$dest_path/"
    if [ "$lib_path" == "$linked_to_lib_path" ]; then
      final_dest_lib_copies=true
    fi
    lib_path="$linked_to_lib_path"
    linked_to_lib_path="$(readlink -f ${lib_path})"
  done
}

copy_shared_libs() {
  echo -e "${DEBUG}Copying shared libraries ...${NC}"
  mkdir -p ${LIB_DIR}

  all_shared_libs=""
  for bin_file in "${WORK_DIR}"/bin/*; do
    if ${verbose}; then echo -e "${DEBUG}Extracting shared libraries from ${bin_file} ...${NC}"; fi
    all_shared_libs=$(echo -e "${all_shared_libs}\n$(extract_shared_libraries ${bin_file})" | sort | uniq)
  done

  for lib in ${all_shared_libs}; do
    if [[ -n ${lib} ]]; then
      copy_shared_libs_recursive ${lib} ${LIB_DIR}
    fi
  done

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Copy shared libraries done${NC}" || true
}

detect_hs_net_suffix() {
  if [[ $(hostname) == *ares* ]]; then
    HOSTNAME_HS_NET_SUFFIX="-40g"
  fi
}

get_host_ip() {
  local hostname=$1
  local host_ip=""
  if [[ ${hostname} == *${HOSTNAME_HS_NET_SUFFIX} ]]; then
    host_ip=$(dig -4 ${hostname} | grep "^${hostname}" | awk '{print $5}')
  else
    host_ip=$(dig -4 ${hostname}${HOSTNAME_HS_NET_SUFFIX} | grep "^${hostname}${HOSTNAME_HS_NET_SUFFIX}" | awk '{print $5}')
  fi
  echo "${host_ip}"
}

get_remote_hostname() {
  local hostname=$1
  local remote_hostname=""
  remote_hostname=$(ssh -n ${hostname} hostname)
  echo "${remote_hostname}"
}

first_visor_host() {
  local host
  while IFS= read -r host || [[ -n "${host}" ]]; do
    [[ -z "${host}" || "${host}" == \#* ]] && continue
    printf '%s\n' "${host}"
    return 0
  done <"${VISOR_HOSTS}"
}

update_visor_ip() {
  visor_host=$(first_visor_host)
  visor_ip=$(get_host_ip "${visor_host}")
  if [[ -z "${visor_ip}" ]]; then
    echo -e "${ERR}Cannot get ChronoVisor IP from hostname ${visor_host}, exiting ...${NC}" >&2
    exit 1
  fi

  echo -e "${INFO}Replacing ChronoVisor IP with ${visor_ip} ...${NC}"
  # Config File
  jq ".chrono_visor.VisorClientPortalService.rpc.service_ip = \"${visor_ip}\"" ${CONF_FILE} >tmp.json && mv tmp.json ${CONF_FILE}
  jq ".chrono_visor.VisorKeeperRegistryService.rpc.service_ip = \"${visor_ip}\"" ${CONF_FILE} >tmp.json && mv tmp.json ${CONF_FILE}
  jq ".chrono_keeper.VisorKeeperRegistryService.rpc.service_ip = \"${visor_ip}\"" ${CONF_FILE} >tmp.json && mv tmp.json ${CONF_FILE}
  jq ".chrono_grapher.VisorRegistryService.rpc.service_ip = \"${visor_ip}\"" ${CONF_FILE} >tmp.json && mv tmp.json ${CONF_FILE}
  jq ".chrono_player.VisorRegistryService.rpc.service_ip = \"${visor_ip}\"" ${CONF_FILE} >tmp.json && mv tmp.json ${CONF_FILE}

  # Client Config File
  jq ".chrono_client.VisorClientPortalService.rpc.service_ip = \"${visor_ip}\"" "${CLIENT_CONF_FILE}" >tmp.json && mv tmp.json "${CLIENT_CONF_FILE}"

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Update ChronoVisor IP done${NC}" || true
}

update_visor_monitor_file_path() {
  visor_host=$(first_visor_host)
  jq ".chrono_visor.Monitoring.monitor.file = \"${MONITOR_DIR}/chrono-visor-${visor_host}.log\"" "${CONF_FILE}" >tmp.json && mv tmp.json "${CONF_FILE}"
}

# The path the visor's catalog_db_path is set to, always absolute: under
# --catalog-dir when given, else the conf's own value when absolute, else the
# conf's relative value (the template's visor/catalog.sqlite) under WORK_DIR.
visor_catalog_path() {
  local configured
  if [[ -n "${CATALOG_DIR}" ]]; then
    realpath -ms "${CATALOG_DIR}/catalog.sqlite"
    return
  fi
  configured=$(jq -r '.chrono_visor.catalog_db_path // ""' "${CONF_FILE}" 2>/dev/null || true)
  [[ -n "${configured}" ]] || configured="visor/catalog.sqlite"
  if [[ "${configured}" == /* ]]; then
    realpath -ms "${configured}"
  else
    realpath -ms "${WORK_DIR}/${configured}"
  fi
}

update_visor_catalog_path() {
  jq --arg catalog_db_path "$(visor_catalog_path)" '.chrono_visor.catalog_db_path = $catalog_db_path' "${CONF_FILE}" >tmp.json && mv tmp.json "${CONF_FILE}"
}

# Prints a warning when the catalog's directory is on NFS on the visor host: the
# catalog is SQLite in WAL mode, which needs local file locking and shared memory.
# A host that does not answer, or has neither findmnt nor stat, gets no warning.
warn_catalog_on_nfs() {
  local visor_host catalog dir probe_cmd fstype reply
  visor_host=$(first_visor_host)
  catalog=$(jq -r '.chrono_visor.catalog_db_path // ""' "${CONF_FILE}")
  [[ "${catalog}" == /* && -n "${visor_host}" ]] || return 0
  dir=$(dirname "${catalog}")
  # The directory may not exist yet: ask about its nearest existing parent.
  printf -v probe_cmd 'command -v findmnt >/dev/null 2>&1 || command -v stat >/dev/null 2>&1 || echo CATALOG_NOTOOL; d=%q; while [ ! -e "$d" ] && [ "$d" != / ]; do d=$(dirname "$d"); done; t=$(findmnt -rn -o FSTYPE --target "$d" 2>/dev/null | head -n 1); [ -n "$t" ] || t=$(stat -f -c %%T "$d" 2>/dev/null); echo "CATALOG_FSTYPE=$t"' "${dir}"
  reply=$(ssh -n -o BatchMode=yes -o ConnectTimeout=10 "${visor_host}" "bash -c $(printf '%q' "${probe_cmd}")" 2>/dev/null) || true
  if grep -q '^CATALOG_NOTOOL' <<<"${reply}" && [[ "${verbose}" == "true" ]]; then
    echo -e "${DEBUG}${visor_host}: neither findmnt nor stat is available; the file system of ${dir} is not checked${NC}"
  fi
  fstype=$(sed -n 's/^CATALOG_FSTYPE=//p' <<<"${reply}" | head -n 1)
  if [[ "${fstype}" == nfs* ]]; then
    echo -e "${WARN}WARNING: ${visor_host}: the visor catalog ${catalog} is on ${fstype}. SQLite needs local file locking and shared memory; pass --catalog-dir with a directory on local storage of ${visor_host}.${NC}" >&2
  fi
}

update_client_monitor_file_path() {
  jq ".chrono_client.Monitoring.monitor.file = \"${MONITOR_DIR}/chrono-client.log\"" "${CLIENT_CONF_FILE}" >tmp.json && mv tmp.json "${CLIENT_CONF_FILE}"
}

wal_enabled() {
  [[ "${WAL_ENABLED}" == "1" || "${WAL_ENABLED}" == "true" ]]
}

# Prints the first 12 hex digits of the sha256 of the absolute work dir. Every
# deploy from this work dir appends it to the WAL base, so a restart or a later job
# finds the same directory and another install never does.
work_dir_hash() {
  printf '%s' "${WORK_DIR}" | sha256sum | cut -c1-12
}

# Runs wal_dir_probe.sh on keeper_host over ssh, prints the directory it chose and
# its warnings, and writes the directory into the keeper's conf. Exits when the
# probe fails or prints no directory.
assign_keeper_wal_dir() {
  local keeper_host=$1
  local group=$2
  local keeper_conf=$3
  local max_bytes reserve_min reserve_percent probe_cmd probe_output probe_status line wal_dir=""

  max_bytes=$(jq -r '.chrono_keeper.WAL.max_bytes // 1073741824' "${keeper_conf}")
  reserve_min=$(jq -r '.chrono_keeper.WAL.reserve_min_bytes // 268435456' "${keeper_conf}")
  reserve_percent=$(jq -r '.chrono_keeper.WAL.reserve_percent // 10' "${keeper_conf}")
  printf -v probe_cmd 'bash %q --work-dir-hash %q --group %q --max-bytes %q --reserve-min %q --reserve-percent %q' \
    "${SCRIPT_DIR}/wal_dir_probe.sh" "$(work_dir_hash)" "${group}" "${max_bytes}" "${reserve_min}" "${reserve_percent}"
  [[ -n "${WAL_DIR_LIST}" ]] && printf -v probe_cmd '%s --wal-dir %q' "${probe_cmd}" "${WAL_DIR_LIST}"
  probe_status=0
  probe_output=$(ssh -n "${keeper_host}" "${probe_cmd}") || probe_status=$?
  while IFS= read -r line; do
    case "${line}" in
    WAL_DIR=*) wal_dir=${line#WAL_DIR=} ;;
    WARNING:*) echo -e "${WARN}WARNING: ${keeper_host}: ${line#WARNING: }${NC}" >&2 ;;
    ERROR:*) echo -e "${ERR}${keeper_host}: ${line}${NC}" >&2 ;;
    esac
  done <<<"${probe_output}"
  if ((probe_status != 0)); then
    echo -e "${ERR}Cannot choose a WAL directory on ${keeper_host}, exiting before any keeper is launched ...${NC}" >&2
    exit 1
  fi
  if [[ "${wal_dir}" != /* ]]; then
    echo -e "${ERR}wal_dir_probe.sh on ${keeper_host} chose no WAL directory, exiting ...${NC}" >&2
    exit 1
  fi
  echo -e "${INFO}ChronoKeeper ${keeper_host} WAL directory: ${wal_dir}${NC}"
  jq --arg wal_dir "${wal_dir}" '.chrono_keeper.WAL.enabled = true | .chrono_keeper.WAL.dir = $wal_dir' \
    "${keeper_conf}" >"${CONF_DIR}/temp.json" && mv "${CONF_DIR}/temp.json" "${keeper_conf}"
}

generate_conf_for_each_keeper() {
  local base_conf_file=$1
  local keeper_hosts_file=$2
  local group=$3
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf files for all ChronoKeepers in ${keeper_hosts_file} based on conf file ${base_conf_file} ...${NC}" || true
  while IFS= read -r keeper_host; do
    remote_keeper_hostname=$(get_remote_hostname ${keeper_host})
    [[ -z "${remote_keeper_hostname}" ]] && echo -e "${ERR}Cannot get hostname from ${keeper_host}, exiting ...${NC}" >&2 && exit 1
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf file ${base_conf_file}.keeper.${remote_keeper_hostname} for ChronoKeeper ${remote_keeper_hostname} ...${NC}" || true
    jq ".chrono_keeper.Monitoring.monitor.file = \"${MONITOR_DIR}/chrono-keeper-${remote_keeper_hostname}.log\"" "${base_conf_file}" >"${base_conf_file}.keeper.${remote_keeper_hostname}"
    keeper_ip=$(get_host_ip ${keeper_host})
    jq ".chrono_keeper.KeeperRecordingService.rpc.service_ip = \"${keeper_ip}\"" "${base_conf_file}.keeper.${remote_keeper_hostname}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${base_conf_file}.keeper.${remote_keeper_hostname}"
    jq ".chrono_keeper.KeeperDataStoreAdminService.rpc.service_ip = \"${keeper_ip}\"" "${base_conf_file}.keeper.${remote_keeper_hostname}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${base_conf_file}.keeper.${remote_keeper_hostname}"
    if wal_enabled; then
      assign_keeper_wal_dir "${keeper_host}" "${group}" "${base_conf_file}.keeper.${remote_keeper_hostname}"
    fi
  done <${keeper_hosts_file}

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generate conf file for ChronoKeepers in ${keeper_hosts_file} done${NC}" || true
}

generate_conf_for_each_grapher() {
  local base_conf_file=$1
  local grapher_hosts_file=$2
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf files for all ChronoGraphers in ${grapher_hosts_file} based on conf file ${base_conf_file} ...${NC}" || true
  while IFS= read -r grapher_host; do
    remote_grapher_hostname=$(get_remote_hostname ${grapher_host})
    [[ -z "${remote_grapher_hostname}" ]] && echo -e "${ERR}Cannot get hostname from ${grapher_host}, exiting ...${NC}" >&2 && exit 1
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf file ${base_conf_file}.grapher.${remote_grapher_hostname} for ChronoGrapher ${remote_grapher_hostname} ...${NC}" || true
    jq ".chrono_grapher.Monitoring.monitor.file = \"${MONITOR_DIR}/chrono-grapher-${remote_grapher_hostname}.log\"" "${base_conf_file}" >"${base_conf_file}.grapher.${remote_grapher_hostname}"
  done <${grapher_hosts_file}

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generate conf file for ChronoGraphers in ${grapher_hosts_file} done${NC}" || true
}

generate_conf_for_each_player() {
  local base_conf_file=$1
  local player_hosts_file=$2
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf files for all ChronoPlayers in ${player_hosts_file} based on conf file ${base_conf_file} ...${NC}" || true
  while IFS= read -r player_host; do
    remote_player_hostname=$(get_remote_hostname ${player_host})
    [[ -z "${remote_player_hostname}" ]] && echo -e "${ERR}Cannot get hostname from ${player_host}, exiting ...${NC}" >&2 && exit 1
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generating conf file ${base_conf_file}.player.${remote_player_hostname} for ChronoPlayer ${remote_player_hostname} ...${NC}" || true
    jq ".chrono_player.Monitoring.monitor.file = \"${MONITOR_DIR}/chrono-player-${remote_player_hostname}.log\"" "${base_conf_file}" >"${base_conf_file}.player.${remote_player_hostname}"
  done <${player_hosts_file}

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generate conf file for ChronoPlayers in ${player_hosts_file} done${NC}" || true
}

generate_conf_for_each_recording_group() {
  echo -e "${INFO}Generating conf files for all RecordingGroups ...${NC}"
  mkdir -p ${OUTPUT_DIR}
  for i in $(seq 1 ${NUM_RECORDING_GROUP}); do
    grapher_hosts_file="${GRAPHER_HOSTS}.${i}"
    keeper_hosts_file="${KEEPER_HOSTS}.${i}"
    player_hosts_file="${PLAYER_HOSTS}.${i}"
    num_graphers_in_hosts_file=$(wc -l <${grapher_hosts_file})
    [[ ${num_graphers_in_hosts_file} -ne 1 ]] && echo -e "${ERR}Exactly one node in ${grapher_hosts_file} is expected, exiting ...${NC}" >&2 && exit 1
    num_players_in_hosts_file=$(wc -l <${player_hosts_file})
    [[ ${num_players_in_hosts_file} -ne 1 ]] && echo -e "${ERR}Exactly one node in ${player_hosts_file} is expected, exiting ...${NC}" >&2 && exit 1

    grapher_hostname=$(head -1 ${grapher_hosts_file})
    grapher_ip=$(get_host_ip ${grapher_hostname})
    player_hostname=$(head -1 ${player_hosts_file})
    player_ip=$(get_host_ip ${player_hostname})

    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Updating conf file for RecordingGroup ${i} ...${NC}" || true
    jq ".chrono_grapher.DataStoreAdminService.rpc.service_ip = \"${grapher_ip}\"" "${CONF_FILE}" >"${CONF_FILE}.${i}"
    jq ".chrono_keeper.RecordingGroup = ${i}" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_grapher.RecordingGroup = ${i}" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_player.RecordingGroup = ${i}" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    # Selected by extractor TYPE, not by the template's extractor name, and
    # covering both RDMA types: a conf that asks for dual_endpoint_rdma_extractor
    # would otherwise keep the template's 127.0.0.1 endpoints and every keeper
    # would drain into its own node.
    jq "((.chrono_keeper.ExtractionModule.extractors[] | select(.type == \"single_endpoint_rdma_extractor\") | .receiving_endpoint.service_ip) |= \"${grapher_ip}\") |
        ((.chrono_keeper.ExtractionModule.extractors[] | select(.type == \"dual_endpoint_rdma_extractor\") | .grapher_receiving_endpoint.service_ip) |= \"${grapher_ip}\") |
        ((.chrono_keeper.ExtractionModule.extractors[] | select(.type == \"dual_endpoint_rdma_extractor\") | .player_receiving_endpoint.service_ip) |= \"${player_ip}\")" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_grapher.KeeperGrapherDrainService.rpc.service_ip = \"${grapher_ip}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_grapher.ExtractionModule.extractors.hdf5_archive_extractor.hdf5_archive_dir = \"${OUTPUT_DIR}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_player.PlayerStoreAdminService.rpc.service_ip = \"${player_ip}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_player.PlaybackQueryService.rpc.service_ip = \"${player_ip}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_player.PlayerRecordingService.rpc.service_ip = \"${player_ip}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"
    jq ".chrono_player.ArchiveReaders.story_files_dir = \"${OUTPUT_DIR}\"" "${CONF_FILE}.${i}" >${CONF_DIR}/temp.json && mv ${CONF_DIR}/temp.json "${CONF_FILE}.${i}"

    generate_conf_for_each_keeper "${CONF_FILE}.${i}" "${keeper_hosts_file}" "${i}"
    generate_conf_for_each_grapher "${CONF_FILE}.${i}" "${grapher_hosts_file}"
    generate_conf_for_each_player "${CONF_FILE}.${i}" "${player_hosts_file}"
  done
  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Generate conf files for all RecordingGroups done${NC}" || true
}

prepare_hosts_for_recording_groups() {
  num_keepers_processed=0
  total_num_keepers=$(wc -l <${KEEPER_HOSTS})
  min_num_keepers_in_group=$((total_num_keepers / NUM_RECORDING_GROUP))
  missing_num_keepers_for_equal_group_size=$((NUM_RECORDING_GROUP - total_num_keepers + min_num_keepers_in_group * NUM_RECORDING_GROUP))
  if [[ $missing_num_keepers_for_equal_group_size -eq 0 ]]; then
    num_groups_with_extra_keeper=0
  else
    num_groups_with_extra_keeper=$((NUM_RECORDING_GROUP - missing_num_keepers_for_equal_group_size))
  fi
  for i in $(seq 1 ${NUM_RECORDING_GROUP}); do
    echo -e "${DEBUG}Generating hosts file for RecordingGroup ${i}...${NC}"
    num_keepers_in_this_group=0
    if [[ ${i} -le ${num_groups_with_extra_keeper} ]]; then
      num_keepers_in_this_group=$((min_num_keepers_in_group + 1))
    else
      num_keepers_in_this_group=${min_num_keepers_in_group}
    fi
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Number of ChronoKeepers in RecordingGroup ${i}: ${num_keepers_in_this_group}${NC}" || true
    start_line_num_in_keeper_hosts=$((num_keepers_processed + 1))
    end_line_num_in_keeper_hosts=$((start_line_num_in_keeper_hosts + num_keepers_in_this_group - 1))
    sed -n "${start_line_num_in_keeper_hosts},${end_line_num_in_keeper_hosts}p" <${KEEPER_HOSTS} >${KEEPER_HOSTS}.${i}
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}ChronoKeeper hosts in RecordingGroup ${i}: ${NC}" && cat ${KEEPER_HOSTS}.${i} || true
    sed -n "${i}p" <${GRAPHER_HOSTS} >${GRAPHER_HOSTS}.${i}
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}ChronoGrapher host in RecordingGroup ${i}: ${NC}" && cat ${GRAPHER_HOSTS}.${i} || true
    sed -n "${i}p" <${PLAYER_HOSTS} >${PLAYER_HOSTS}.${i}
    [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}ChronoPlayer host in RecordingGroup ${i}: ${NC}" && cat ${PLAYER_HOSTS}.${i} || true
    num_keepers_processed=$((end_line_num_in_keeper_hosts))
  done
}

prepare_hosts() {
  echo -e "${INFO}Preparing hosts files ...${NC}"

  hosts=""
  if [ -n "$SLURM_STEP_ID" ]; then
    echo -e "${ERR}ChronoLog does not support being launched using sbatch/srun, please create an interactive job and launch from a shell${NC}" >&2
    exit 1
  else
    echo -e "${DEBUG}Launched from a shell, getting hosts from command line or presets ...${NC}"
    if [ -n "${JOB_ID}" ]; then
      echo -e "${INFO}JOB_ID is set to be ${JOB_ID} via command line, use it${NC}"
      echo -e "${DEBUG}Node list from job ${JOB_ID} will overwrite what's provided in all hosts files${NC}"
      hosts_regex="$(squeue | grep ${JOB_ID} | awk '{print $NF}')"
      if [[ -z ${hosts_regex} ]]; then
        echo -e "${ERR}Cannot find job ${JOB_ID}, exiting ...${NC}" >&2
        exit 1
      fi
      hosts="$(scontrol show hostnames ${hosts_regex})"
    else
      echo -e "${DEBUG}JOB_ID is not set, use what are already in hosts files from ${CONF_DIR}${NC}"
      check_file_existence ${VISOR_HOSTS}
      check_file_existence ${GRAPHER_HOSTS}
      check_file_existence ${KEEPER_HOSTS}
      check_file_existence ${PLAYER_HOSTS}
    fi
  fi

  if [[ -n "${hosts}" ]]; then
    num_hosts=$(echo "${hosts}" | wc -l)
    if [[ ${NUM_RECORDING_GROUP} -gt "${num_hosts}" ]]; then
      echo -e "${ERR}There is no enough hosts for ${NUM_RECORDING_GROUP} RecordingGroups, only ${num_hosts} nodes are allocated, exiting ..${NC}"
      exit 1
    fi
    echo "${hosts}" | head -1 >${VISOR_HOSTS}
    echo "${hosts}" | tail -${NUM_RECORDING_GROUP} >${GRAPHER_HOSTS}
    echo "${hosts}" >${KEEPER_HOSTS}
    echo "${hosts}" | tail -${NUM_RECORDING_GROUP} >${PLAYER_HOSTS}
  fi

  check_recording_group_mapping
  prepare_hosts_for_recording_groups

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Prepare hosts file done${NC}" || true
}

check_work_dir() {
  if [[ -z "${WORK_DIR}" ]]; then
    WORK_DIR="$(realpath -m "${SCRIPT_DIR}/..")"
    echo -e "${DEBUG}Using default work directory: ${WORK_DIR}${NC}"
  fi
}

lifecycle_hosts() {
  LIFECYCLE_HOST_ARGS=()
  local host file
  for file in "${VISOR_HOSTS}" "${GRAPHER_HOSTS}" "${KEEPER_HOSTS}" "${PLAYER_HOSTS}"; do
    check_file_existence "$file"
  done
  while IFS= read -r host; do
    [[ -z "$host" || "$host" == \#* ]] && continue
    LIFECYCLE_HOST_ARGS+=(--host "$host")
  done < <(cat "${VISOR_HOSTS}" "${GRAPHER_HOSTS}" "${KEEPER_HOSTS}" "${PLAYER_HOSTS}" | sort -u)
}

lifecycle() {
  python3 "${SCRIPT_DIR}/deployment_lifecycle.py" --work-dir "${WORK_DIR}" \
    "${LIFECYCLE_HOST_ARGS[@]}" "$@"
}

fence_mutation() {
  local operation="$1"
  if [[ -z "${CHRONOLOG_DEPLOYMENT_GUARD:-}" ]]; then
    exec python3 "${SCRIPT_DIR}/deployment_lifecycle.py" --work-dir "${WORK_DIR}" \
      "${LIFECYCLE_HOST_ARGS[@]}" --occupied-executable "${VISOR_BIN}" \
      --occupied-executable "${GRAPHER_BIN}" --occupied-executable "${PLAYER_BIN}" \
      --occupied-executable "${KEEPER_BIN}" "run-${operation}" -- bash "${BASH_SOURCE[0]}" "${ORIGINAL_ARGUMENTS[@]}"
  fi
  lifecycle guard
}

launch_hosts() {
  local hosts_file="$1" executable="$2" config="$3" component="$4" host
  while IFS= read -r host; do
    [[ -z "$host" || "$host" == \#* ]] && continue
    python3 "${SCRIPT_DIR}/deployment_lifecycle.py" --work-dir "${WORK_DIR}" --host "$host" \
      launch --executable "$executable" --config "$config" --component "$component" \
      --output "${MONITOR_DIR}/chrono-${component}-{hostname}.launch.log"
  done < "$hosts_file"
}

# Prints "<host> <group> <WAL dir>" for each keeper conf start generated with the
# WAL on. <host> is the name the keeper host's `hostname` printed.
list_keeper_wal_dirs() {
  local conf host group
  for conf in "${CONF_FILE}".*.keeper.*; do
    [[ -f "${conf}" ]] || continue
    [[ "$(jq -r '.chrono_keeper.WAL.enabled // false' "${conf}")" == "true" ]] || continue
    host=${conf##*.keeper.}
    group=${conf#"${CONF_FILE}".}
    group=${group%%.keeper.*}
    echo "${host} ${group} $(jq -r '.chrono_keeper.WAL.dir' "${conf}")"
  done
}

# Prints a command for every keeper host to run. It runs $1, with g set to the
# recording group and d to the WAL directory, for each line of $2 (as printed by
# list_keeper_wal_dirs) that names the host it runs on.
keeper_wal_remote_cmd() {
  local body=$1 entries=$2 cmd="" host group dir
  while read -r host group dir; do
    [[ -n "${host}" ]] || continue
    printf -v cmd '%sif [ "$(hostname)" = %q ]; then g=%q; d=%q; %s; fi; ' "${cmd}" "${host}" "${group}" "${dir}" "${body}"
  done <<<"${entries}"
  printf 'bash -c %q' "${cmd}"
}

# Reads, over parallel-ssh, the exit-summary each keeper with the WAL on writes in
# its WAL directory as it exits, and prints "<host> <group> <state> <pending events>
# <pending bytes> <WAL dir>" per keeper. The state is clean, pending (events the
# grapher has not confirmed), missing (a WAL directory with files but no readable
# exit-summary: the keeper crashed or was killed), empty (no WAL directory, or an
# empty one) or unreachable (no answer from the host).
collect_keeper_wal_states() {
  local entries replies body host group dir tag rhost rgroup rstate rest state events bytes
  entries=$(list_keeper_wal_dirs)
  [[ -n "${entries}" ]] || return 0
  body='if [ -f "$d/exit-summary" ]; then echo "EXIT_SUMMARY $(hostname) $g summary $(head -n 1 "$d/exit-summary")"; '
  body+='elif [ -n "$(ls -A "$d" 2>/dev/null)" ]; then echo "EXIT_SUMMARY $(hostname) $g missing"; '
  body+='else echo "EXIT_SUMMARY $(hostname) $g empty"; fi'
  replies=$(parallel-ssh -h "${KEEPER_HOSTS}" -i "$(keeper_wal_remote_cmd "${body}" "${entries}")" 2>/dev/null |
    grep '^EXIT_SUMMARY ' || true)
  while read -r host group dir; do
    state=unreachable events=- bytes=-
    while read -r tag rhost rgroup rstate rest; do
      [[ "${tag}" == "EXIT_SUMMARY" && "${rhost}" == "${host}" && "${rgroup}" == "${group}" ]] || continue
      state=${rstate}
      if [[ "${rstate}" == "summary" ]]; then
        events=$(sed -n 's/.*pending_events=\([0-9][0-9]*\).*/\1/p' <<<"${rest}")
        bytes=$(sed -n 's/.*pending_bytes=\([0-9][0-9]*\).*/\1/p' <<<"${rest}")
        # Compare as strings: bash arithmetic wraps a count of 2^63 or more.
        if [[ -z "${events}" || -z "${bytes}" ]]; then
          state=missing events=- bytes=-
        elif [[ "${events}" =~ ^0+$ ]]; then
          state=clean
        else
          state=pending
        fi
      fi
      break
    done <<<"${replies}"
    echo "${host} ${group} ${state} ${events} ${bytes} ${dir}"
  done <<<"${entries}"
}

# Prints a table of every keeper WAL's exit-summary. Returns 1 when any keeper's
# is not clean: missing, unreachable, empty (no WAL directory or an empty one, so
# no summary was written), or showing events the grapher has not confirmed, which
# only that keeper's next start replays.
report_keeper_wal_exit_summaries() {
  local states status=0 host group state events bytes dir
  states=$(collect_keeper_wal_states)
  [[ -n "${states}" ]] || return 0
  printf '%-24s %-6s %-14s %-14s %-11s %s\n' "HOST" "GROUP" "PENDING_EVENTS" "PENDING_BYTES" "STATE" "WAL_DIR"
  while read -r host group state events bytes dir; do
    printf '%-24s %-6s %-14s %-14s %-11s %s\n' "${host}" "${group}" "${events}" "${bytes}" "${state}" "${dir}"
    [[ "${state}" == "clean" ]] || status=1
  done <<<"${states}"
  return ${status}
}

# Removes the keeper WAL directories on their hosts. Refuses, removing nothing,
# when a keeper's exit-summary is missing or shows pending events, or its host does
# not answer, unless $1 is true: those events are durable but the grapher has not
# confirmed them, and only that keeper's next start replays them. A directory whose
# name does not end in <hash of work_dir>/<group> is not one this script chose and
# is left alone.
clean_keeper_wal_dirs() {
  local force=$1
  local states refused=() remove="" host group state events bytes dir
  states=$(collect_keeper_wal_states)
  [[ -n "${states}" ]] || return 0
  while read -r host group state events bytes dir; do
    case "${state}" in
    pending) refused+=("${host}: ${dir} (${events} pending events)") ;;
    missing) refused+=("${host}: ${dir} (no exit-summary)") ;;
    unreachable) refused+=("${host}: ${dir} (host did not answer)") ;;
    esac
  done <<<"${states}"
  if ((${#refused[@]} > 0)); then
    if [[ "${force}" != "true" ]]; then
      echo -e "${ERR}Refusing to remove keeper WAL directories with unconfirmed events:${NC}" >&2
      printf '  %s\n' "${refused[@]}" >&2
      # A keeper finds its WAL directory again only with the same WAL options
      # and the same host order, which gives it the same recording group.
      echo -e "${ERR}Start the deployment again with the same options, including --wal or --wal-dir, and the same host order, so the keepers replay their WAL, then stop it again. --restart-keeper <host> is only for a deployment whose visor and graphers still run. Or pass --force to discard them.${NC}" >&2
      return 1
    fi
    echo -e "${DEBUG}--force: discarding unconfirmed events in:${NC}"
    printf '  %s\n' "${refused[@]}"
  fi
  while read -r host group state events bytes dir; do
    if [[ "${state}" == "unreachable" ]]; then
      echo -e "${WARN}WARNING: ${host} did not answer; ${dir} is not removed${NC}" >&2
    elif [[ "${dir}" != /*/"$(work_dir_hash)/${group}" ]]; then
      echo -e "${WARN}WARNING: ${host}: ${dir} does not end in $(work_dir_hash)/${group}; not removed${NC}" >&2
    else
      remove+="${host} ${group} ${dir}"$'\n'
    fi
  done <<<"${states}"
  [[ -n "${remove}" ]] || return 0
  echo -e "${DEBUG}Removing keeper WAL directories ...${NC}"
  # The <hash> directory above each goes too once it is empty.
  parallel-ssh -h "${KEEPER_HOSTS}" -i "$(keeper_wal_remote_cmd 'rm -rf -- "$d"; rmdir -- "${d%/*}" 2>/dev/null; true' "${remove}")" >/dev/null 2>&1 || true
}

# Relaunches the keeper on host $1 with the conf start generated for it, so it
# reuses its ports and its WAL directory and replays what that holds. Regenerates
# nothing.
restart_keeper() {
  local host=$1
  local remote_hostname conf confs=()
  remote_hostname=$(get_remote_hostname "${host}" || true)
  if [[ -z "${remote_hostname}" ]]; then
    echo -e "${ERR}Cannot get hostname from ${host}, exiting ...${NC}" >&2
    return 1
  fi
  for conf in "${CONF_FILE}".*.keeper."${remote_hostname}"; do
    [[ -f "${conf}" ]] && confs+=("${conf}")
  done
  if ((${#confs[@]} == 0)); then
    echo -e "${ERR}No generated keeper configuration for ${host} (${CONF_FILE}.<group>.keeper.${remote_hostname}); start the deployment first.${NC}" >&2
    return 1
  fi
  LIFECYCLE_HOST_ARGS=(--host "${host}")
  for conf in "${confs[@]}"; do
    echo -e "${DEBUG}Relaunching ${KEEPER_BIN} --config ${conf} on ${host} ...${NC}"
    # The lifecycle refuses while the recorded keeper still runs, and replaces
    # its record only once that process is gone. It appends to the launch log,
    # so the log of the run that died is kept.
    local status=0
    lifecycle restart-keeper --executable "${KEEPER_BIN}" --config "${conf}" \
      --output "${MONITOR_DIR}/chrono-keeper-${remote_hostname}.launch.log" || status=$?
    if ((status == 3)); then
      # The keeper exited during startup (a WAL it cannot recover, for one).
      echo -e "${ERR}The keeper on ${host} exited during startup; see its launch log.${NC}" >&2
      return 3
    elif ((status != 0)); then
      echo -e "${ERR}Cannot relaunch the keeper on ${host}, exiting ...${NC}" >&2
      return 1
    fi
  done
}

start() {
  check_work_dir

  echo -e "${INFO}Starting ...${NC}"
  mkdir -p "${MONITOR_DIR}" "${OUTPUT_DIR}"

  if [[ -n "${JOB_ID}" ]]; then
    mapfile -t START_HOSTS < <(scontrol show hostnames "$(squeue -h -j "${JOB_ID}" -o '%N')")
    [[ ${#START_HOSTS[@]} -gt 0 ]] || { echo "Cannot resolve job hosts" >&2; return 27; }
    LIFECYCLE_HOST_ARGS=()
    for host in "${START_HOSTS[@]}"; do LIFECYCLE_HOST_ARGS+=(--host "$host"); done
  else
    lifecycle_hosts
  fi
  fence_mutation start
  prepare_hosts
  check_bin_files

  update_visor_ip
  update_visor_monitor_file_path
  update_visor_catalog_path
  warn_catalog_on_nfs
  update_client_monitor_file_path
  generate_conf_for_each_recording_group
  check_rpc_comm_conf
  check_archive_mount
  check_host_clocks

  launch_hosts "${VISOR_HOSTS}" "${VISOR_BIN}" "${CONF_FILE}" visor
  for i in $(seq 1 "${NUM_RECORDING_GROUP}"); do
    launch_hosts "${GRAPHER_HOSTS}.${i}" "${GRAPHER_BIN}" "${CONF_FILE}.${i}.grapher.{hostname}" grapher
    launch_hosts "${PLAYER_HOSTS}.${i}" "${PLAYER_BIN}" "${CONF_FILE}.${i}.player.{hostname}" player
    launch_hosts "${KEEPER_HOSTS}.${i}" "${KEEPER_BIN}" "${CONF_FILE}.${i}.keeper.{hostname}" keeper
  done
}

stop() {
  check_work_dir
  lifecycle_hosts
  # A keeper waits up to shutdown_confirm_timeout_secs for the grapher to
  # confirm its last chunks before it exits, so the one stop budget covers
  # that wait plus 90 s for the keepers' other work and 90 s for the players,
  # graphers and visor.
  local confirm_secs
  confirm_secs=$(jq -r '.chrono_keeper.DataStoreInternals.shutdown_confirm_timeout_secs // 150' "${CONF_FILE}" 2> /dev/null || true)
  case "${confirm_secs}" in '' | *[!0-9]*) confirm_secs=150 ;; esac
  # An incomplete stop (-27) leaves every service and record in place, so
  # there is no table to read yet.
  lifecycle --budget-ms $(((confirm_secs + 180) * 1000)) stop || exit $?
  # Each keeper with the WAL on writes exit-summary in its WAL directory as it
  # exits.
  if ! report_keeper_wal_exit_summaries; then
    echo -e "${ERR}A keeper WAL has no exit-summary (the keeper crashed or was killed, its host did not answer, or its WAL directory is absent or empty) or holds unconfirmed events; see the table above. Start the deployment again with the same options, including --wal or --wal-dir, and the same host order, so the keepers replay their WAL, then stop it again. --restart-keeper <host> is only for a deployment whose visor and graphers still run.${NC}" >&2
    exit 1
  fi
}

# Kills the visor on the first host of the visor hosts file and relaunches it
# with the conf start generated for it (CONF_FILE itself, as start launches it).
restart_visor() {
  local host remote_hostname status=0
  local line
  host=""
  while IFS= read -r line; do
    [[ -z "${line}" || "${line}" == \#* ]] && continue
    host="${line}"
    break
  done < "${VISOR_HOSTS}"
  if [[ -z "${host}" ]]; then
    echo -e "${ERR}No visor host in ${VISOR_HOSTS}; start the deployment first.${NC}" >&2
    return 1
  fi
  remote_hostname=$(get_remote_hostname "${host}" || true)
  if [[ -z "${remote_hostname}" ]]; then
    echo -e "${ERR}Cannot get hostname from ${host}, exiting ...${NC}" >&2
    return 1
  fi
  LIFECYCLE_HOST_ARGS=(--host "${host}")
  echo -e "${DEBUG}Relaunching ${VISOR_BIN} --config ${CONF_FILE} on ${host} ...${NC}"
  lifecycle restart-visor --executable "${VISOR_BIN}" --config "${CONF_FILE}" \
    --output "${MONITOR_DIR}/chrono-visor-${remote_hostname}.launch.log" || status=$?
  if ((status == 3)); then
    echo -e "${ERR}The visor on ${host} exited during startup; see its launch log.${NC}" >&2
    return 3
  elif ((status != 0)); then
    echo -e "${ERR}Cannot relaunch the visor on ${host}, exiting ...${NC}" >&2
    return 1
  fi
}

restart() {
  check_work_dir

  if ${RESTART_VISOR}; then
    echo -e "${INFO}Restarting the visor ...${NC}"
    local visor_status=0
    restart_visor || visor_status=$?
    ((visor_status == 0)) || exit $((visor_status == 3 ? 3 : 1))
    echo -e "${INFO}Visor relaunched; its launch log is in ${MONITOR_DIR}${NC}"
    return 0
  fi

  echo -e "${INFO}Restarting the keeper on ${RESTART_KEEPER_HOST} ...${NC}"
  local status=0
  restart_keeper "${RESTART_KEEPER_HOST}" || status=$?
  ((status == 0)) || exit $((status == 3 ? 3 : 1))
  echo -e "${INFO}Keeper on ${RESTART_KEEPER_HOST} relaunched; its launch log is in ${MONITOR_DIR}${NC}"
}

clean() {
  echo -e "${INFO}Cleaning ...${NC}"

  lifecycle_hosts
  fence_mutation clean

  # First, so a refusal leaves the generated confs and hosts files a restart needs.
  clean_keeper_wal_dirs "${force}" || exit 1

  # Before anything else is removed, and before the archive: a catalog without its
  # archive names files that are gone, the reverse only leaves archive files
  # nothing names. When the catalog stays, so do the archive, the confs and the
  # hosts files, and a second --clean finds the same catalog path.
  clean_visor_catalog || {
    echo -e "${ERR}Visor catalog not removed; the archive in ${OUTPUT_DIR} is kept. Run --clean again${NC}" >&2
    exit 1
  }

  echo -e "${DEBUG}Removing conf and hosts files ...${NC}"
  rm -f ${KEEPER_HOSTS}*.*
  rm -f ${GRAPHER_HOSTS}*.*
  rm -f ${PLAYER_HOSTS}*.*
  rm -f ${KEEPER_BIN}.*
  rm -f ${GRAPHER_BIN}.*
  rm -f ${PLAYER_BIN}.*
  rm -f ${MONITOR_DIR}/*.log

  echo -e "${DEBUG}Removing generated conf and output files ...${NC}"
  rm -f ${CONF_FILE}.*
  rm -f ${CLIENT_CONF_FILE}.*
  clean_output_dir "${OUTPUT_DIR}"

  [[ "${verbose}" == "true" ]] && echo -e "${DEBUG}Clean done${NC}" || true
}

# Removes the catalog file visor_catalog_path names (the same path start wrote into
# the conf), and its -wal and -shm siblings, on the visor's host. The catalog's
# directory is removed when that leaves it empty and it is work_dir/visor, the one
# this script creates; a directory the user chose with --catalog-dir is kept. A
# cleaned deployment then starts with no chronicles or stories that name deleted
# archive files. Prints each file removed. Returns 1 when a visor host did not
# answer or a file is still there afterwards: the catalog is then still in place.
clean_visor_catalog() {
  local catalog cmd reply host removed_file left rmdir_dir status=0 any_removed=false
  catalog=$(visor_catalog_path)
  rmdir_dir=""
  [[ "$(dirname "${catalog}")" == "$(realpath -ms "${WORK_DIR}/visor")" ]] && rmdir_dir=$(dirname "${catalog}")
  echo -e "${DEBUG}Removing visor catalog ${catalog} ...${NC}"
  printf -v cmd 'c=%q; d=%q; left=; for f in "$c" "$c-wal" "$c-shm"; do if [ -e "$f" ] || [ -L "$f" ]; then rm -f -- "$f" && echo "CATALOG_REMOVED $f"; fi; if [ -e "$f" ] || [ -L "$f" ]; then [ -n "$left" ] || left=$f; fi; done; if [ -n "$left" ]; then echo "CATALOG_LEFT $left"; exit 1; fi; if [ -n "$d" ]; then rmdir -- "$d" 2>/dev/null; fi; echo CATALOG_OK' \
    "${catalog}" "${rmdir_dir}"
  # One ssh per hosts_visor entry, as launch_hosts starts a visor on each: the
  # reply is attributed to the entry it was asked of, whatever `hostname`
  # prints there.
  while IFS= read -r host; do
    [[ -z "${host}" || "${host}" == \#* ]] && continue
    reply=$(ssh -n -o BatchMode=yes -o ConnectTimeout=10 "${host}" "bash -c $(printf '%q' "${cmd}")" 2>/dev/null || true)
    while read -r removed_file; do
      [[ -n "${removed_file}" ]] || continue
      echo -e "${DEBUG}Removed visor catalog file ${removed_file} on ${host}${NC}"
      any_removed=true
    done < <(sed -n 's/^CATALOG_REMOVED //p' <<<"${reply}")
    if grep -qx 'CATALOG_OK' <<<"${reply}"; then
      continue
    fi
    left=$(sed -n 's/^CATALOG_LEFT //p' <<<"${reply}" | head -n 1)
    if [[ -n "${left}" ]]; then
      echo -e "${WARN}WARNING: ${left} is not removed on ${host}${NC}" >&2
    else
      echo -e "${WARN}WARNING: ${host} did not answer; ${catalog} is not removed${NC}" >&2
    fi
    status=1
  done <"${VISOR_HOSTS}"
  if [[ "${any_removed}" == "false" ]] && ((status == 0)); then
    echo -e "${DEBUG}No visor catalog files at ${catalog}${NC}"
  fi
  return "${status}"
}

# Removes the archive the deployment wrote into the output directory, and
# nothing else; see archive_cleanup.sh.
clean_output_dir() {
  bash "${SCRIPT_DIR}/archive_cleanup.sh" "$1"
}

parse_args() {
  TEMP=$(getopt -o w:m:u:v:g:p:a:q:k:o:f:n:j:r:hdsce --long work-dir:,monitor-dir:,output-dir:,visor-bin:,grapher-bin:,keeper-bin:,player-bin:,visor-hosts:,grapher-hosts:,keeper-hosts:,conf-file:,client-conf-file:,job-id:,record-groups:,wal,wal-dir:,catalog-dir:,restart-keeper:,restart-visor,force,help,start,stop,clean,verbose -- "$@")
  if [ $? != 0 ]; then
    echo -e "${ERR}Terminating ...${NC}" >&2
    exit 1
  fi

  eval set -- "$TEMP"
  while [[ $# -gt 0 ]]; do
    case "$1" in
    -w | --work-dir)
      WORK_DIR=$(realpath -m "${2%/}")
      LIB_DIR="${WORK_DIR}/lib"
      CONF_DIR="${WORK_DIR}/conf"
      BIN_DIR="${WORK_DIR}/bin"
      MONITOR_DIR="${WORK_DIR}/monitor"
      OUTPUT_DIR="${WORK_DIR}/output"
      VISOR_BIN_FILE_NAME="chrono-visor"
      KEEPER_BIN_FILE_NAME="chrono-keeper"
      GRAPHER_BIN_FILE_NAME="chrono-grapher"
      VISOR_BIN="${WORK_DIR}/bin/${VISOR_BIN_FILE_NAME}"
      GRAPHER_BIN="${WORK_DIR}/bin/${GRAPHER_BIN_FILE_NAME}"
      KEEPER_BIN="${WORK_DIR}/bin/${KEEPER_BIN_FILE_NAME}"
      PLAYER_BIN="${WORK_DIR}/bin/${PLAYER_BIN_FILE_NAME}"
      VISOR_BIN_DIR=$(dirname ${VISOR_BIN})
      GRAPHER_BIN_DIR=$(dirname ${GRAPHER_BIN})
      KEEPER_BIN_DIR=$(dirname ${KEEPER_BIN})
      PLAYER_BIN_DIR=$(dirname ${PLAYER_BIN})
      CONF_FILE="${CONF_DIR}/default-chrono-conf.json"
      CLIENT_CONF_FILE="${CONF_DIR}/default-chrono-client-conf.json"
      VISOR_ARGS="--config ${CONF_FILE}"
      GRAPHER_ARGS="--config ${CONF_FILE}"
      KEEPER_ARGS="--config ${CONF_FILE}"
      PLAYER_ARGS="--config ${CONF_FILE}"
      VISOR_HOSTS="${CONF_DIR}/hosts_visor"
      GRAPHER_HOSTS="${CONF_DIR}/hosts_grapher"
      KEEPER_HOSTS="${CONF_DIR}/hosts_keeper"
      PLAYER_HOSTS="${CONF_DIR}/hosts_player"
      [ -s "${GRAPHER_HOSTS}" ] && NUM_RECORDING_GROUP=$(wc -l <"${GRAPHER_HOSTS}")
      shift 2
      ;;
    -m | --monitor-dir)
      MONITOR_DIR=$(realpath -m "$2")
      shift 2
      ;;
    -u | --output-dir)
      OUTPUT_DIR=$(realpath -m "$2")
      shift 2
      ;;
    -v | --visor-bin)
      VISOR_BIN=$(realpath -m "$2")
      VISOR_BIN_FILE_NAME=$(basename ${VISOR_BIN})
      VISOR_BIN_DIR=$(dirname ${VISOR_BIN})
      shift 2
      ;;
    -g | --grapher-bin)
      GRAPHER_BIN=$(realpath -m "$2")
      GRAPHER_BIN_FILE_NAME=$(basename ${GRAPHER_BIN})
      GRAPHER_BIN_DIR=$(dirname ${GRAPHER_BIN})
      shift 2
      ;;
    -p | --keeper-bin)
      KEEPER_BIN=$(realpath -m "$2")
      KEEPER_BIN_FILE_NAME=$(basename ${KEEPER_BIN})
      KEEPER_BIN_DIR=$(dirname ${KEEPER_BIN})
      shift 2
      ;;
    -a | --player-bin)
      PLAYER_BIN=$(realpath -m "$2")
      PLAYER_BIN_FILE_NAME=$(basename ${PLAYER_BIN})
      PLAYER_BIN_DIR=$(dirname ${PLAYER_BIN})
      shift 2
      ;;
    -q | --visor-hosts)
      VISOR_HOSTS=$(realpath -m "$2")
      shift 2
      ;;
    -k | --grapher-hosts)
      GRAPHER_HOSTS=$(realpath -m "$2")
      shift 2
      ;;
    -o | --keeper-hosts)
      KEEPER_HOSTS=$(realpath -m "$2")
      shift 2
      ;;
    -f | --conf-file)
      CONF_FILE=$(realpath -m "$2")
      CONF_DIR=$(dirname ${CONF_FILE})
      shift 2
      ;;
    -n | --client-conf-file)
      CLIENT_CONF_FILE=$(realpath -m "$2")
      shift 2
      ;;
    -j | --job-id)
      JOB_ID="$2"
      shift 2
      ;;
    -r | --record-groups)
      NUM_RECORDING_GROUP="$2"
      shift 2
      ;;
    --wal)
      WAL_ENABLED=1
      shift
      ;;
    --wal-dir)
      if [[ -z "$2" || "$2" == :* || "$2" == *: || "$2" == *::* ]]; then
        echo -e "${ERR}--wal-dir '$2' has an empty entry${NC}" >&2
        exit 1
      fi
      WAL_ENABLED=1
      WAL_DIR_LIST="$2"
      shift 2
      ;;
    --catalog-dir)
      if [[ "$2" != /* ]]; then
        echo -e "${ERR}--catalog-dir needs an absolute directory path${NC}" >&2
        exit 1
      fi
      CATALOG_DIR="$2"
      shift 2
      ;;
    --restart-keeper)
      restart=true
      RESTART_KEEPER_HOST="$2"
      shift 2
      ;;
    --restart-visor)
      restart=true
      RESTART_VISOR=true
      shift
      ;;
    --force)
      force=true
      shift
      ;;
    -h | --help)
      usage
      shift 2
      ;;
    -d | --start)
      start=true
      shift
      ;;
    -s | --stop)
      stop=true
      shift
      ;;
    -c | --clean)
      clean=true
      shift
      ;;
    -e | --verbose)
      verbose=true
      shift
      ;;
    --)
      shift
      break
      ;;
    *)
      echo -e "${ERR}Unknown option: $1${NC}"
      exit 1
      ;;
    esac
  done

  shift $((OPTIND - 1))
}

# Parse arguments
parse_args "$@"

# Check dependencies
check_dependencies

# Ares-specific settings
detect_hs_net_suffix

# Check requested operation
check_op_validity

if ${start}; then
  start
elif ${stop}; then
  stop
elif ${clean}; then
  clean
elif ${restart}; then
  restart
fi

echo -e "${INFO}Done${NC}"
