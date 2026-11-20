#!/bin/bash
# Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
#
# This software (KWDB) is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

function log() {
    echo "[tsbs] $*" >&2
}

function die() {
    echo "[tsbs] ERROR: $*" >&2
    exit 1
}

# Defaults only; callers may override via env (e.g. host_ip=127.0.0.1
# listenport=36257 for port-conflict troubleshooting).
export host_ip="${host_ip:-127.0.102.145}"
export listenport="${listenport:-26257}"
export GOPATH
GOPATH=$(go env GOPATH)

export PROJ_BASE_DIR
PROJ_BASE_DIR=$(git rev-parse --show-toplevel)

export QA_DIR
QA_DIR=$PROJ_BASE_DIR/qa

# Remember whether the caller explicitly provided WAL before tsbs_env.sh
# applies its default; the pipeline job default is WAL=2 (perf_pipeline env.sh).
_WAL_EXPLICIT=false
[ -n "${WAL+x}" ] && _WAL_EXPLICIT=true
[ -n "${wal+x}" ] && _WAL_EXPLICIT=true
# Same for the query parallel degree: the QA-owned tsbs_env.sh defaults
# parallel_degree to 8, while the skill runs single-degree queries by default.
# An explicit PARALLEL_DEGREE / parallel_degree always wins.
_PARALLEL_DEGREE_EXPLICIT=false
[ -n "${PARALLEL_DEGREE+x}" ] && _PARALLEL_DEGREE_EXPLICIT=true
[ -n "${parallel_degree+x}" ] && _PARALLEL_DEGREE_EXPLICIT=true
# Pattern 3 (A/B comparison) snapshots the Entry B scripts into a session
# harness so every checked-out commit runs identical semantics. When
# TSBS_HARNESS_DIR points at that snapshot, source tsbs_env.sh from the harness
# instead of the checked-out commit's qa tree.
TSBS_HARNESS_DIR="${TSBS_HARNESS_DIR:-}"
if [[ -n "${TSBS_HARNESS_DIR}" ]]; then
    [[ -f "${TSBS_HARNESS_DIR}/tsbs_env.sh" ]] || \
        die "TSBS_HARNESS_DIR=${TSBS_HARNESS_DIR} does not contain tsbs_env.sh"
    source "${TSBS_HARNESS_DIR}/tsbs_env.sh"
else
    source "${QA_DIR}/tsbs_test/tsbs_env.sh"
fi
TSBS_PATH="${QA_DIR}/tsbs_test/bin"


# TSBS workload parameters. Variables mirror the perf pipeline's execution env
# (TSBS_FORMAT / TSBS_CASE / QUERY_TIMES / ...); lowercase fallbacks come from
# tsbs_env.sh. This keeps per-scenario runs aligned with pipeline defaults
# unless overridden.
QUERY_TIMES="${QUERY_TIMES:-${query_times:-30}}"
FORMAT="${FORMAT:-${TSBS_FORMAT:-${format:-kwdb}}}"
TSBS_CASE="${TSBS_CASE:-${tsbs_case:-cpu-only}}"
LOAD_TS_START="${LOAD_TS_START:-${load_ts_start:-2020-01-01T00:00:00Z}}"
LOAD_WORKERS="${LOAD_WORKERS:-${load_workers:-12}}"
LOAD_INTERVAL="${LOAD_INTERVAL:-${load_interval:-10s}}"
LOAD_BATCHSIZES="${LOAD_BATCHSIZES:-${load_batchsizes:-1000}}"
INSERT_TYPE="${INSERT_TYPE:-${insert_type:-prepare}}"

# Startup env aligned with the perf pipeline single-node run
# (qa/tsbs_test/pipeline/start_in_container.sh).
ENABLE_BUFFER_POOL="${ENABLE_BUFFER_POOL:-true}"
BUFFER_POOL_SIZE="${BUFFER_POOL_SIZE:-65314}"
LOG_FILE_VERBOSITY="${LOG_FILE_VERBOSITY:-ERROR}"

# Remaining pipeline-parity env: WAL level and engine version MUST be exported
# before kwbase starts; parallel degree and insert-direct are re-applied as
# runtime cluster settings after general.sql (mirror execute_tsbs_test.sh).
if [ "$_WAL_EXPLICIT" = "true" ]; then
    WAL="${WAL:-${wal:-3}}"
else
    WAL=2
fi
unset _WAL_EXPLICIT
KW_ENGINE_VERSION="${KW_ENGINE_VERSION:-2}"
if [ "$_PARALLEL_DEGREE_EXPLICIT" = "true" ]; then
    PARALLEL_DEGREE="${PARALLEL_DEGREE:-${parallel_degree:-1}}"
else
    PARALLEL_DEGREE=1
fi
unset _PARALLEL_DEGREE_EXPLICIT
INSERT_DIRECT="${INSERT_DIRECT:-${insert_direct:-1}}"
case "${INSERT_DIRECT}" in
    0|1) ;;
    *) die "INSERT_DIRECT must be 0 or 1, current: ${INSERT_DIRECT}" ;;
esac
case "${PARALLEL_DEGREE}" in
    ''|*[!0-9]*) die "PARALLEL_DEGREE must be a non-negative integer, current: ${PARALLEL_DEGREE}" ;;
esac
# ts.force_sync_file.enabled is already defaulted to false by the QA
# general.sql; this env keeps the skill-side switch explicit and overridable
# (true/false) without touching the QA-owned SQL file.
TS_FORCE_SYNC_FILE="${TS_FORCE_SYNC_FILE:-false}"
case "${TS_FORCE_SYNC_FILE}" in
    true|false) ;;
    *) die "TS_FORCE_SYNC_FILE must be true or false, current: ${TS_FORCE_SYNC_FILE}" ;;
esac

# Fixed-window query data switch. When true, generated full-range queries are
# aligned via tsbs_fix_query_window to QUERY_FIXED_WINDOW_START (duration
# preserved), making output reproducible; end-only and predicate-less queries
# are left unchanged.
QUERY_FIXED_TIME_RANGE="${QUERY_FIXED_TIME_RANGE:-true}"
case "${QUERY_FIXED_TIME_RANGE}" in
    true|false) ;;
    *) die "QUERY_FIXED_TIME_RANGE must be true or false, current: ${QUERY_FIXED_TIME_RANGE}" ;;
esac
# Window start used with QUERY_FIXED_TIME_RANGE=true. Every full-range query
# keeps its original duration but starts at this instant (same as the load and
# query timestamp-start), so the window is guaranteed to begin at the data
# start and results are reproducible across runs.
QUERY_FIXED_WINDOW_START="${QUERY_FIXED_WINDOW_START:-2020-01-01T00:00:00Z}"

DEPLOY_ROOT=${PROJ_BASE_DIR}/tsbs-benchmark-data
mkdir -p $DEPLOY_ROOT

KWBIN="${PROJ_BASE_DIR}/install/bin/kwbase"
if [[ ! -x ${KWBIN} ]]; then
    die "${KWBIN} does not exist or is not executable"
fi

# Verify it's a Release build
if ! go version -m "${KWBIN}" 2>/dev/null | grep -q 'build.typ=Release'; then
    die "${KWBIN} is not a Release build. Please build a release version (make release)."
fi

function set_defaults() {
    ME_HOST_IP="${host_ip:-127.0.102.145}"
    ME_HOST_PORT="${listenport:-26257}"
    DATA_DIR="${PROJ_BASE_DIR}/tsbs-benchmark-data"
    ARCH="$(uname -m)"
    # Load data cache is shared with Entry A (qa/tsbs_test/execute_tsbs_test.sh)
    # so both entry points always load byte-identical files. Query data stays
    # under tsbs-benchmark-data because the fixed-window rewrite is Entry B only.
    LOAD_DATA_DIR="${QA_DIR}/tsbs_test/data/load_data"
    QUERY_DATA_DIR="${DATA_DIR}/query_data"
    export KW_IO_MODE=1
}

function check_kwbase_available() {
  local store=${1}
  if [ ! -d "${DEPLOY_ROOT}/${store}" ];then
    log "${DEPLOY_ROOT}/${store} not found"
    echo 0 && return 1
  fi
  listenaddr=$host_ip:$listenport
  "${KWBIN}" node status --insecure --format csv --host=${listenaddr} | grep "${listenaddr}" | tail -n1 | grep -cP ",true,true$"
}

# Build tsbs_fix_query_window from the vendored source on demand. Normal mode
# writes qa/tsbs_test/bin/tsbs_fix_query_window_${ARCH} (arch-suffixed like the
# perf pipeline; the built binary is untracked). Harness mode (Pattern 3, when
# TSBS_HARNESS_DIR is set) builds into the harness snapshot instead, so both
# sides of an A/B comparison use the exact same tool semantics even if the
# checked-out commit has no qa copy or an older .agents copy. The tool only
# uses the Go standard library, so it builds offline with GO111MODULE=on
# GOPROXY=off.
function ensure_fix_query_window_binary() {
  local arch="${ARCH:-$(uname -m)}"
  local fix_bin
  local src_dir
  if [[ -n "${TSBS_HARNESS_DIR}" ]]; then
    fix_bin="${TSBS_HARNESS_DIR}/bin/tsbs_fix_query_window_${arch}"
    src_dir="${TSBS_HARNESS_DIR}/tsbs-tools/fix_query_window"
  else
    fix_bin="${QA_DIR}/tsbs_test/bin/tsbs_fix_query_window_${arch}"
    src_dir="${QA_DIR}/tsbs_test/tsbs-tools/fix_query_window"
  fi
  if [[ -x "${fix_bin}" ]]; then
    echo "${fix_bin}"
    return 0
  fi
  if [[ ! -f "${src_dir}/main.go" ]]; then
    die "fix_query_window source missing at ${src_dir}"
  fi
  mkdir -p "$(dirname "${fix_bin}")"
  log "building tsbs_fix_query_window_${arch} from ${src_dir}"
  (cd "${src_dir}" && GO111MODULE=on GOPROXY=off go build -o "${fix_bin}" .) || \
      die "failed to build tsbs_fix_query_window, check the Go toolchain"
  echo "${fix_bin}"
}

# Remove the derived fixed-window data directory when the switch is off, so a
# later QUERY_FIXED_TIME_RANGE=false run never reuses fixed-window files. This
# is a regenerable derived cache (safe to delete); the regular ${QUERY_DATA_DIR}
# cache is never touched.
function cleanup_fixed_window_data() {
  local fixed_root="${DATA_DIR}/fixed_window"
  if [[ -e "${fixed_root}" ]]; then
    log "removing fixed-window query data: ${fixed_root}"
    rm -rf "${fixed_root}"
  fi
}

function start_single_node() {
  local store=${1}
  local brpc_port=28257

  # Check if kwbase is already running on the target port
  if lsof -i:${listenport} >/dev/null 2>&1; then
    die "port ${listenport} is already in use. Stop the existing kwbase instance first."
  fi

  rm -fr "${DEPLOY_ROOT:?}/${store}"
  export GOTRACEBACK=crash
  export KW_WAL_LEVEL="${WAL}"
  export KW_ENGINE_VERSION="${KW_ENGINE_VERSION}"
  local log_file_verbosity="${LOG_FILE_VERBOSITY:-ERROR}"
  local buffer_pool_arg=()
  if [ "${ENABLE_BUFFER_POOL:-true}" = "true" ]; then
      buffer_pool_arg=(--buffer-pool-size="${BUFFER_POOL_SIZE:-65314}")
  fi
  # Run kwbase in its own session with stdio redirected to a file. Otherwise a
  # caller piping the script's output can hang forever (the daemon keeps the
  # pipe open), and Ctrl-C on the caller's process group can take the DB down.
  local console_log="${DEPLOY_ROOT}/kwbase-${store}-console.log"
  if ! setsid ${KWBIN} start-single-node --insecure --listen-addr=${host_ip}:${listenport} \
    --brpc-addr=${host_ip}:${brpc_port} \
    --store=${DEPLOY_ROOT}/${store} \
    --pid-file=${DEPLOY_ROOT}/${store}/kwbase.pid \
    --log-file-verbosity="${log_file_verbosity}" \
    "${buffer_pool_arg[@]}" \
    --background </dev/null >>"${console_log}" 2>&1; then
    die "failed to start kwbase, check lesten addr ${host_ip}:${listenport}"
  fi

  for c in {1..30};do
    if [ "1" = "$(check_kwbase_available $store)" ];then
      break
    fi
    sleep 1
  done
  ${KWBIN} sql --insecure --host=${host_ip}:${listenport} -e \
  "ALTER RANGE default CONFIGURE ZONE USING gc.ttlseconds = 60;
   ALTER RANGE ts CONFIGURE ZONE USING gc.ttlseconds = 60;"
}

function resolve_query_ts_end() {
    local scale="$1"
    case "$scale" in
        100000)
            echo "2020-01-01T15:00:01Z"
            ;;
        1000000|10000000)
            echo "2020-01-01T12:04:01Z"
            ;;
        *)
            echo "2020-01-05T00:00:01Z"
            ;;
    esac
}

function resolve_load_ts_end() {
    local scale="$1"
    case "$scale" in
        100)
            echo "2020-02-01T00:00:00Z"
            ;;
        4000)
            echo "2020-01-05T00:00:00Z"
            ;;
        100000)
            echo "2020-01-01T03:00:00Z"
            ;;
        1000000)
            echo "2020-01-01T00:03:00Z"
            ;;
        *)
            die "unsupported scale for load window: ${scale}"
            ;;
    esac
}

# Mirror execute_tsbs_test.sh: missing file = no-op; optional=true tolerates
# "unknown cluster setting" so branch-specific scale files never block runs.
function apply_cluster_settings_file() {
    local sql_file="${1:?}"
    local optional="${2:-false}"
    local output=""
    if [[ ! -f "${sql_file}" ]]; then
        return 0
    fi
    log "applying cluster settings: ${sql_file}"
    if output="$("${KWBIN}" sql --insecure --host="${host_ip}:${listenport}" < "${sql_file}" 2>&1)"; then
        return 0
    fi
    if [[ "${optional}" == "true" && "${output}" == *"unknown cluster setting"* ]]; then
        log "skipping unsupported cluster setting in ${sql_file}"
        return 0
    fi
    echo "${output}" >&2
    die "failed to execute sql file: ${sql_file}"
}

# Scale-specific settings (e.g. scale1000000.sql changes storage layout) must be
# applied BEFORE loading data, like execute_tsbs_test.sh does per scale.
function apply_scale_cluster_settings() {
    local scale="${1:?}"
    apply_cluster_settings_file "${QA_DIR}/tsbs_test/cluster_settings/scale${scale}.sql" true
}

# Warm-up queries run after load (after_load_scale*.sql). Call before profiling
# queries so buffer/cache state matches the pipeline's WARMUP_BEFORE_RUN_QUERY.
function apply_after_load_warmup() {
    local scale="${1:?}"
    apply_cluster_settings_file "${QA_DIR}/tsbs_test/cluster_settings/after_load_scale${scale}.sql" false
}

function generate_load_data() {
    local scale="$1"
    local load_ts_end;
    load_ts_end="$(resolve_load_ts_end "${scale}")"
    local load_data="${LOAD_DATA_DIR}/${FORMAT}/${TSBS_CASE}_${FORMAT}_scale_${scale}_${LOAD_WORKERS}order.dat"

    mkdir -p "${LOAD_DATA_DIR}/${FORMAT}"
    if [[ -f "${load_data}" ]]; then
        log "load data already exists: ${load_data}"
        echo "${load_data}"
        return
    fi

    log "generating load data for scale ${scale}"
    LD_LIBRARY_PATH="${TSBS_PATH}/lib" "${TSBS_PATH}/tsbs_generate_data_${ARCH}" \
        --format="${FORMAT}" \
        --use-case="${TSBS_CASE}" \
        --seed=123 \
        --scale="${scale}" \
        --log-interval="${LOAD_INTERVAL}" \
        --timestamp-start="${LOAD_TS_START}" \
        --timestamp-end="${load_ts_end}" \
        --orderquantity="${LOAD_WORKERS}" > "${load_data}"

    echo "${load_data}"
}

function generate_query_data() {
    local scale="$1"
    local query_type="$2"
    local query_ts_end
    query_ts_end="$(resolve_query_ts_end "${scale}")"
    local query_dir="${QUERY_DATA_DIR}"
    if [ "${QUERY_FIXED_TIME_RANGE:-true}" = "true" ]; then
        query_dir="${DATA_DIR}/fixed_window/query_data"
    fi
    mkdir -p "${query_dir}"
    local query_data="${query_dir}/${FORMAT}_scale${scale}_${TSBS_CASE}_${query_type}_query_times${QUERY_TIMES}.dat"

    if [[ -f "${query_data}" ]]; then
        log "${query_type} query data already exists"
        echo "${query_data}"
        return
    fi

    if [ "${QUERY_FIXED_TIME_RANGE:-true}" = "true" ]; then
        # Fixed-window mode: generate a full source (30 queries when
        # QUERY_TIMES < 30, otherwise QUERY_TIMES), then align every
        # full-range query to QUERY_FIXED_WINDOW_START while preserving each
        # query's original duration. Output is reproducible and always starts
        # at the data start; end-only/no-predicate queries stay untouched.
        local source_times="${QUERY_TIMES}"
        if [ "${QUERY_TIMES}" -lt 30 ]; then
            source_times=30
        fi
        local gen_tmp="${query_data}.gen"
        local source_file="${QUERY_DATA_DIR}/${FORMAT}_scale${scale}_${TSBS_CASE}_${query_type}_query_times${source_times}.dat"
        if [[ -f "${source_file}" ]]; then
            log "copying existing query data for fixed window: ${source_file}"
            cp -f "${source_file}" "${gen_tmp}"
        else
            log "generating query data for scale ${scale}, query ${query_type}"
            LD_LIBRARY_PATH="${TSBS_PATH}/lib" "${TSBS_PATH}/tsbs_generate_queries_${ARCH}" \
                --format="${FORMAT}" \
                --use-case="${TSBS_CASE}" \
                --seed=123 \
                --scale="${scale}" \
                --query-type="${query_type}" \
                --queries="${source_times}" \
                --timestamp-start="2020-01-01T00:00:00Z" \
                --timestamp-end="${query_ts_end}" \
                --db-name=benchmark > "${gen_tmp}"
        fi
        local fix_bin
        fix_bin="$(ensure_fix_query_window_binary)"
        local fix_args=(-file "${gen_tmp}" -start "${QUERY_FIXED_WINDOW_START}")
        if [ "${QUERY_TIMES}" -lt 30 ]; then
            fix_args+=(-limit "${QUERY_TIMES}")
        fi
        "${fix_bin}" "${fix_args[@]}" || die "tsbs_fix_query_window failed for ${gen_tmp}"
        mv -f "${gen_tmp}" "${query_data}"
        echo "${query_data}"
        return
    fi

    log "generating query data for scale ${scale}, query ${query_type}"
    LD_LIBRARY_PATH="${TSBS_PATH}/lib" "${TSBS_PATH}/tsbs_generate_queries_${ARCH}" \
        --format="${FORMAT}" \
        --use-case="${TSBS_CASE}" \
        --seed=123 \
        --scale="${scale}" \
        --query-type="${query_type}" \
        --queries="${QUERY_TIMES}" \
        --timestamp-start="2020-01-01T00:00:00Z" \
        --timestamp-end="${query_ts_end}" \
        --db-name=benchmark | gzip > "${query_data}.gz"
    gunzip "${query_data}.gz"
    echo "${query_data}"
}

function load_data_for_scale() {
    local scale="${1:?}"
    local load_data="${2:?}"

    LD_LIBRARY_PATH="${TSBS_PATH}/lib" "${TSBS_PATH}/tsbs_load_kwdb_${ARCH}" \
        --file="${load_data}" \
        --user=root \
        --pass=1234 \
        --host="${ME_HOST_IP}" \
        --port="${ME_HOST_PORT}" \
        --insert-type="${INSERT_TYPE}" \
        --db-name=benchmark \
        --partition=false \
        --batch-size="${LOAD_BATCHSIZES}" \
        --case="${TSBS_CASE}" \
        --workers="${LOAD_WORKERS}"
}

function resolve_query_compress() {
    local scale="$1"
    case "$scale" in
        1000000)
            echo "snappy_compress"
            ;;
        *)
            echo "off"
            ;;
    esac
}

function run_query() {
    local scale="$1"
    local query_type="$2"
    local query_data="$3"
    local query_worker="$4"
    local query_compress
    query_compress="$(resolve_query_compress "${scale}")"

    log "running query ${query_type} for scale ${scale} with worker ${query_worker}, compress=${query_compress}"
    LD_LIBRARY_PATH="${TSBS_PATH}/lib" "${TSBS_PATH}/tsbs_run_queries_kwdb_${ARCH}" \
        --file="${query_data}" \
        --user=root \
        --pass=1234 \
        --host="${ME_HOST_IP}" \
        --port="${ME_HOST_PORT}" \
        --query-type="${query_type}" \
        --prepare=false \
        --compress="${query_compress}" \
        --workers="${query_worker}"
}

set_defaults
