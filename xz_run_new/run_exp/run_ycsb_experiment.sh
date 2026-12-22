#!/usr/bin/bash

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

usage() {
    cat <<'EOF'
usage: run_ycsb_experiment.sh

Initializes the cluster with init_on_node0.sh, then runs YCSB from the main
node. The default standard recipe is workloadc, 5M load plus 5M operations
per round, 2 rounds; it validates the result, then archives, stops, and
cleans up the cluster.

  YCSB_EXPERIMENT_LABEL       result archive label (default ycsb_c)
  YCSB_RUN_ROUNDS             run rounds (default 2)
  YCSB_EXPERIMENT_TIMEOUT_SEC YCSB wall-clock limit in seconds
                              (default 3600, 0 disables)

Set ELSMTREE_ALLOW_CUSTOM_YCSB=1 to keep caller-provided YCSB options and
leave run.txt plus cluster services for the caller to process and stop.
EOF
}
if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    usage
    exit 0
fi
if [ "$#" -ne 0 ]; then
    usage >&2
    exit 2
fi

custom_ycsb=0
if [ "${ELSMTREE_ALLOW_CUSTOM_YCSB:-}" = "1" ]; then
    custom_ycsb=1
fi
ycsb_archive_label="${YCSB_EXPERIMENT_LABEL:-ycsb_c}"
ycsb_rounds="${YCSB_RUN_ROUNDS:-2}"
ycsb_timeout_sec="${YCSB_EXPERIMENT_TIMEOUT_SEC:-3600}"
if [ "$custom_ycsb" -eq 0 ]; then
    if ! [[ "$ycsb_archive_label" =~ ^[A-Za-z0-9._-]+$ ]]; then
        echo "error: YCSB_EXPERIMENT_LABEL must contain only letters, digits, dot, underscore, or dash" >&2
        exit 2
    fi
    if ! [[ "$ycsb_rounds" =~ ^[1-9][0-9]*$ ]]; then
        echo "error: YCSB_RUN_ROUNDS must be a positive integer" >&2
        exit 2
    fi
    if ! [[ "$ycsb_timeout_sec" =~ ^[0-9]+$ ]]; then
        echo "error: YCSB_EXPERIMENT_TIMEOUT_SEC must be a non-negative integer" >&2
        exit 2
    fi
fi
ycsb_record_count=${YCSB_RECORD_COUNT:-5000000}
ycsb_operation_count=${YCSB_OPERATION_COUNT:-5000000}
if ! [[ "$ycsb_record_count" =~ ^[1-9][0-9]*$ ]] ||
   ! [[ "$ycsb_operation_count" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: YCSB_RECORD_COUNT and YCSB_OPERATION_COUNT must be positive integers" >&2
    exit 2
fi

cd "$repo_root" || exit 1

if [ "$custom_ycsb" -eq 0 ]; then
    export YCSB_TRACE=off
    unset YCSB_TRACE_FILES
    unset YCSB_SKIP_LOAD
    unset YCSB_SKIP_RUN
    unset YCSB_WORKLOAD_FILE
    unset ELSMTREE_KEYSPACE_EXAMPLE_FILE
    unset YCSB_READPROPORTION YCSB_UPDATEPROPORTION YCSB_INSERTPROPORTION \
        YCSB_SCANPROPORTION YCSB_DELETEPROPORTION YCSB_FIELDCOUNT YCSB_FIELDLENGTH
    unset YCSB_LOAD_THREADS YCSB_RUN_THREADS YCSB_REQUEST_DISTRIBUTION YCSB_INSERT_START \
        YCSB_SKIP_INIT YCSB_APPEND_RUN_LOG YCSB_RUN_STOP_FILE \
        YCSB_BINARY_PATH YCSB_CLIENT_HOST YCSB_MAX_INFLIGHT_WRITES_PER_NODE \
        YCSB_GRPC_POLL_STRATEGY YCSB_SKIP_SLEEP_AFTER_LOAD
    export YCSB_RUN_ROUNDS="$ycsb_rounds"
    export YCSB_WAIT_COMPACTION_AFTER_LOAD=true
fi
source "${script_dir}/../tools/load_config.sh"

if ! [[ "$db_log_path" =~ ^/tmp/[A-Za-z0-9._-]+$ ]] ||
   [ "$db_log_path" = "/tmp/." ] || [ "$db_log_path" = "/tmp/.." ]; then
    echo "error: db_log_path must be one normalized direct child of /tmp" >&2
    exit 1
fi

export -n XZ_EXPERIMENT_CONFIG_LOADED XZ_SSH_WRAPPER_LOADED 2>/dev/null || true
printf -v q_repo '%q' "$SPDK_X_DIR"

init_pid=""
init_rc=""
ycsb_pipeline_pid=""
ycsb_group_pid=""
ycsb_launching=0
ycsb_launch_pid_file=""
init_completed=0
stop_handled=0
external_stop=0

runner_cancel_pipeline() {
    local pid=$ycsb_group_pid attempt
    if [ -z "$pid" ] && { [ "$ycsb_launching" -eq 1 ] || [ -n "$ycsb_pipeline_pid" ]; }; then
        for ((attempt = 0; attempt < 200; ++attempt)); do
            if [ -n "$ycsb_launch_pid_file" ] && [ -s "$ycsb_launch_pid_file" ]; then
                pid=$(<"$ycsb_launch_pid_file")
                break
            fi
            sleep 0.01
        done
    fi
    if [ -n "$pid" ]; then
        # timeout puts its own child in a new process group, so signal the
        # whole setsid session by SID instead of only the session leader.
        pkill -TERM -s "$pid" 2>/dev/null || \
            kill -TERM -- "-$pid" 2>/dev/null || \
            kill -TERM "$pid" 2>/dev/null || true
    elif [ -n "$ycsb_pipeline_pid" ]; then
        kill -TERM "$ycsb_pipeline_pid" 2>/dev/null || true
    fi
    if [ -n "$ycsb_pipeline_pid" ]; then
        wait "$ycsb_pipeline_pid" 2>/dev/null || true
    fi
    ycsb_pipeline_pid=""
    ycsb_group_pid=""
    ycsb_launching=0
    if [ -n "$ycsb_launch_pid_file" ]; then
        rm -f -- "$ycsb_launch_pid_file"
        ycsb_launch_pid_file=""
    fi
}

runner_exit_cleanup() {
    local rc=$?
    trap - EXIT INT TERM USR1
    runner_cancel_pipeline
    if [ "$custom_ycsb" -eq 0 ] && [ "$init_completed" -eq 1 ] &&
       [ "$stop_handled" -eq 0 ] && [ "$external_stop" -eq 0 ]; then
        echo "warning: runner exited before final stop; stopping cluster once; evidence remains in ${SPDK_X_DIR}/xz_run_new/tmp" >&2
        if ! "${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all; then
            echo "error: stop after premature exit failed; resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
            rc=1
        fi
    fi
    exit "$rc"
}
trap runner_exit_cleanup EXIT

runner_init_signal() {
    local exit_code=$1
    local child_rc
    trap - INT TERM
    if [ -n "$init_pid" ]; then
        if kill -0 "$init_pid" 2>/dev/null; then
            kill -TERM "$init_pid" 2>/dev/null || true
        fi
        wait "$init_pid" 2>/dev/null
        child_rc=$?
        if [ "$child_rc" -ne 127 ]; then
            init_rc=$child_rc
        fi
        init_pid=""
    fi
    if [ -z "$init_rc" ]; then
        init_rc=1
    fi
    if [ "$custom_ycsb" -eq 0 ] && [ "$init_rc" -eq 0 ] &&
       [ "$stop_handled" -eq 0 ]; then
        stop_handled=1
        if ! "${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all; then
            echo "error: stop after interrupted initialization failed; resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
            exit 1
        fi
    fi
    exit "$exit_code"
}
runner_external_stop() {
    external_stop=1
    trap - INT TERM USR1
    if [ -n "$init_pid" ] && kill -0 "$init_pid" 2>/dev/null; then
        kill -USR1 "$init_pid" 2>/dev/null || true
    fi
    runner_cancel_pipeline
    exit 143
}
trap 'runner_init_signal 130' INT
trap 'runner_init_signal 143' TERM
trap runner_external_stop USR1

if [[ ${YCSB_SKIP_INIT:-0} != 1 ]]; then
    "${repo_root}/xz_run_new/init_on_node0.sh" &
    init_pid=$!
    wait "$init_pid"
    init_rc=$?
    init_pid=""
    if [ "$init_rc" -ne 0 ]; then
        echo "error: cluster initialization failed (rc=${init_rc}); not launching YCSB; init owns failed startup rollback" >&2
        exit "$init_rc"
    fi
fi
init_completed=1

runner_workload_signal() {
    local exit_code=$1
    trap - INT TERM
    runner_cancel_pipeline
    if [ "$custom_ycsb" -eq 0 ] && [ "$stop_handled" -eq 0 ]; then
        stop_handled=1
        if ! "${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all; then
            echo "error: stop after interrupted YCSB failed; resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
            exit 1
        fi
    fi
    exit "$exit_code"
}
trap 'runner_workload_signal 130' INT
trap 'runner_workload_signal 143' TERM

ycsb_phases=(-load)
if [ "${YCSB_SKIP_LOAD:-}" = "1" ]; then
    ycsb_phases=(-run)
elif [ "${YCSB_SKIP_RUN:-}" != "1" ]; then
    ycsb_phases+=(-run)
fi
ycsb_workload="${YCSB_WORKLOAD_FILE:-${SPDK_X_DIR}/YCSB-cpp/workloads/workloadc}"
if [[ "$ycsb_workload" != /* ]]; then
    ycsb_workload="${SPDK_X_DIR}/YCSB-cpp/workloads/${ycsb_workload}"
fi
ycsb_trace="${YCSB_TRACE:-off}"
ycsb_trace_files="${YCSB_TRACE_FILES:-}"
ycsb_is_standalone_client=0
if [ "$custom_ycsb" -eq 1 ] && [ -n "${YCSB_CLIENT_HOST:-}" ] &&
   [ "$YCSB_CLIENT_HOST" != "$main_node_host" ]; then
    ycsb_is_standalone_client=1
fi
if [ "$ycsb_is_standalone_client" -eq 1 ]; then
    effective_ycsb_numactl_args=("${STANDALONE_YCSB_NUMACTL_ARGS[@]}")
    effective_ycsb_cpu_cores="${ELSMTREE_YCSB_CPU_CORES-$standalone_client_ycsb_core_list}"
else
    effective_ycsb_numactl_args=("${MAIN_YCSB_NUMACTL_ARGS[@]}")
    effective_ycsb_cpu_cores="${ELSMTREE_YCSB_CPU_CORES-$primary_compute_node_ycsb_core_list}"
fi
echo "ycsb kv: fieldcount=${ycsb_fieldcount} fieldlength=${ycsb_fieldlength}"
echo "ycsb numactl: numactl ${effective_ycsb_numactl_args[*]}"
main_ycsb_env=()
if [ "${ELSMTREE_COMPACTION_TRACE:-}" = "1" ]; then
    main_ycsb_env+=(ELSMTREE_COMPACTION_TRACE=1)
fi
if [ "${ELSMTREE_COMPACTION_IDLE_SAMPLE:-}" = "1" ]; then
    main_ycsb_env+=(ELSMTREE_COMPACTION_IDLE_SAMPLE=1)
fi
if [ "$custom_ycsb" -eq 1 ] && [ -n "${YCSB_GRPC_POLL_STRATEGY:-}" ]; then
    main_ycsb_env+=("GRPC_POLL_STRATEGY=${YCSB_GRPC_POLL_STRATEGY}")
fi
ycsb_binary="${SPDK_X_DIR}/YCSB-cpp/build/ycsb"
if [ "$custom_ycsb" -eq 1 ] && [ -n "${YCSB_BINARY_PATH:-}" ]; then
    ycsb_binary="$YCSB_BINARY_PATH"
fi
main_ycsb_command=(
    env "${main_ycsb_env[@]}" numactl "${effective_ycsb_numactl_args[@]}"
    "$ycsb_binary"
    "${ycsb_phases[@]}" -s -db leveldb \
    -P "$ycsb_workload" \
    -p "recordcount=$ycsb_record_count" \
    -p "operationcount=$ycsb_operation_count" \
    -p "trace=$ycsb_trace" \
    -p "trace_files=$ycsb_trace_files" \
    -p "fieldcount=$ycsb_fieldcount" \
    -p "fieldlength=$ycsb_fieldlength" \
    -p field_len_dist="constant" \
    -P "${SPDK_X_DIR}/YCSB-cpp/leveldb/leveldb.properties" \
    -p "threadcount=$client_thread_cnt" \
    -p "elsm.main_addr=${main_node_ip}:1912" \
    -p "kYcsbCpuCores=${effective_ycsb_cpu_cores}" \
    -p status.interval=1 \
    -p runrounds="${ycsb_rounds}" \
    -p wait_compaction_after_load="${YCSB_WAIT_COMPACTION_AFTER_LOAD:-true}"
)
if [ -n "${YCSB_READPROPORTION:-}" ]; then
    main_ycsb_command+=(-p "readproportion=${YCSB_READPROPORTION}")
fi
if [ -n "${YCSB_UPDATEPROPORTION:-}" ]; then
    main_ycsb_command+=(-p "updateproportion=${YCSB_UPDATEPROPORTION}")
fi
if [ -n "${YCSB_SCANPROPORTION:-}" ]; then
    main_ycsb_command+=(-p "scanproportion=${YCSB_SCANPROPORTION}")
fi
if [ -n "${YCSB_DELETEPROPORTION:-}" ]; then
    main_ycsb_command+=(-p "deleteproportion=${YCSB_DELETEPROPORTION}")
fi
if [ -n "${YCSB_INSERTPROPORTION:-}" ]; then
    main_ycsb_command+=(-p "insertproportion=${YCSB_INSERTPROPORTION}")
fi
if [ "${YCSB_DATAINTEGRITY:-}" = "1" ]; then
    main_ycsb_command+=(-p dataintegrity=true)
fi
if [ "$custom_ycsb" -eq 1 ]; then
    for override in \
        YCSB_LOAD_THREADS:load_threadcount YCSB_RUN_THREADS:run_threadcount \
        YCSB_REQUEST_DISTRIBUTION:requestdistribution YCSB_INSERT_START:insertstart \
        YCSB_RUN_STOP_FILE:run_stop_file \
        YCSB_MAX_INFLIGHT_WRITES_PER_NODE:elsm.max_inflight_writes_per_node \
        YCSB_SKIP_SLEEP_AFTER_LOAD:skip_sleep_after_load; do
        env_name=${override%%:*}
        if [ -n "${!env_name:-}" ]; then
            main_ycsb_command+=(-p "${override#*:}=${!env_name}")
        fi
    done
fi
ycsb_wait="${YCSB_WAIT_COMPACTION_AFTER_LOAD:-true}"
echo "YCSB workflow: profile=${cluster_profile} workload=${ycsb_workload} recordcount=${ycsb_record_count} operationcount=${ycsb_operation_count} phases=${ycsb_phases[*]} runrounds=${ycsb_rounds} wait_compaction=${ycsb_wait} trace=${ycsb_trace}"
if [ "$ycsb_trace" != "off" ] || [[ "$ycsb_workload" != *workloadc ]] || \
   [ "${YCSB_SKIP_LOAD:-}" = "1" ] || [ "${YCSB_SKIP_RUN:-}" = "1" ] || \
   [ "$ycsb_record_count" != "5000000" ]; then
    echo "warning: this process is not the default 3c3s 5M YCSB-C recipe (trace=${ycsb_trace} workload=${ycsb_workload} SKIP_LOAD=${YCSB_SKIP_LOAD:-} SKIP_RUN=${YCSB_SKIP_RUN:-} recordcount=${ycsb_record_count})" >&2
fi
printf -v main_ycsb_command_q '%q ' "${main_ycsb_command[@]}"
main_prelude="set -euo pipefail; cd ${q_repo}; exec ${main_ycsb_command_q}"
xz_run_ycsb_pipeline() {
    local timeout_sec=$1
    local remote_host=$2
    local prelude=$3
    local log=$4
    local launch=() tee_args=()
    if [[ ${YCSB_APPEND_RUN_LOG:-0} == 1 ]]; then tee_args=(-a); fi
    if [ "$timeout_sec" -ne 0 ]; then
        launch=(timeout --signal=TERM --kill-after=30s "${timeout_sec}s")
    fi
    set -o pipefail
    if [ -n "$remote_host" ]; then
        "${launch[@]}" bash -c 'ssh "$@"' xz-main-ssh \
            "$remote_host" "$prelude" 2>&1 | tee "${tee_args[@]}" "$log"
    else
        "${launch[@]}" bash -c "$prelude" 2>&1 | tee "${tee_args[@]}" "$log"
    fi
}
export -f xz_run_ycsb_pipeline

ycsb_timeout_arg=0
if [ "$custom_ycsb" -eq 0 ]; then
    ycsb_timeout_arg=$ycsb_timeout_sec
fi
remote_host=""
if [ "$custom_ycsb" -eq 1 ] && [ -n "${YCSB_CLIENT_HOST:-}" ]; then
    if ! [[ "$YCSB_CLIENT_HOST" =~ ^node[0-9]+$ ]]; then
        echo "error: YCSB_CLIENT_HOST must be a private-net nodeN hostname (got ${YCSB_CLIENT_HOST})" >&2
        exit 2
    fi
    if [ "$YCSB_CLIENT_HOST" != "node${controller_node_id}" ]; then
        remote_host=$YCSB_CLIENT_HOST
        export XZ_SSH_CONTROL_DIR
        export -f ssh
    fi
elif [ "$main_node_id" -ne "$controller_node_id" ]; then
    remote_host=$main_node_host
    export XZ_SSH_CONTROL_DIR
    export -f ssh
fi
if [ -n "$remote_host" ]; then
    main_prelude="set -euo pipefail; mkdir -p ${q_repo}/xz_run_new/tmp; cd ${q_repo}; exec ${main_ycsb_command_q}"
fi
run_log="${SPDK_X_DIR}/xz_run_new/tmp/run.txt"
ycsb_launch_pid_file="${SPDK_X_DIR}/xz_run_new/tmp/ycsb_launch_pid.$$"
rm -f -- "$ycsb_launch_pid_file"
export YCSB_LAUNCH_PID_FILE="$ycsb_launch_pid_file"
ycsb_launching=1
setsid --wait bash -c '
    printf "%s\n" "$$" >"$YCSB_LAUNCH_PID_FILE"
    xz_run_ycsb_pipeline "$@"
' xz-ycsb-launch "$ycsb_timeout_arg" "$remote_host" "$main_prelude" "$run_log" &
ycsb_pipeline_pid=$!
for ((attempt = 0; attempt < 200; ++attempt)); do
    if [ -s "$ycsb_launch_pid_file" ]; then
        ycsb_group_pid=$(<"$ycsb_launch_pid_file")
        break
    fi
    sleep 0.01
done
wait "$ycsb_pipeline_pid"
ycsb_rc=$?
ycsb_pipeline_pid=""
ycsb_group_pid=""
ycsb_launching=0
rm -f -- "$ycsb_launch_pid_file"
ycsb_launch_pid_file=""
trap - INT TERM
if [ -n "$remote_host" ]; then
    export -nf ssh
    export -n XZ_SSH_CONTROL_DIR
fi
if [ "$ycsb_rc" -ne 0 ]; then
    echo "error: main YCSB pipeline failed (rc=${ycsb_rc})" >&2
fi
if [ "$custom_ycsb" -eq 1 ]; then
    exit "$ycsb_rc"
fi

run_rc=$ycsb_rc
stop_handled=1
stop_rc=0
"${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all || stop_rc=$?
trap - EXIT

validation_rc=0
if [ "$run_rc" -ne 0 ] || [ ! -f "$run_log" ]; then
    validation_rc=1
else
    load_count=$(grep -c "^Load operations(ops): ${ycsb_record_count}\$" "$run_log" || true)
    run_count=$(grep -c "^Run operations(ops): ${ycsb_operation_count}\$" "$run_log" || true)
    round_count=$(grep -c '^Run round [0-9][0-9]* of [0-9][0-9]*$' "$run_log" || true)
    latency_count=$(grep -c '^Run latency: ' "$run_log" || true)
    idle_count=$(grep -c '^compaction idle stable after ' "$run_log" || true)
    failed_operation_count=$(
        grep -Ec '\[(INSERT|READ|UPDATE|SCAN|READMODIFYWRITE|DELETE)-FAILED: Count=[1-9][0-9]*' \
            "$run_log" || true
    )
    if [ "$load_count" -ne 1 ] || [ "$run_count" -ne "$ycsb_rounds" ] || \
       [ "$round_count" -ne "$ycsb_rounds" ] || \
       [ "$latency_count" -ne "$ycsb_rounds" ] || \
       [ "$failed_operation_count" -ne 0 ] || [ "$idle_count" -ne 1 ]; then
        validation_rc=1
    fi
    if [ "${YCSB_DATAINTEGRITY:-}" = "1" ]; then
        integrity_ok_lines=$(grep -c '^DATAINTEGRITY mismatch=0 ' "$run_log" || true)
        integrity_bad_lines=$(grep -c '^DATAINTEGRITY mismatch=[1-9]' "$run_log" || true)
        if [ "$integrity_ok_lines" -ne "$ycsb_rounds" ] || \
           [ "$integrity_bad_lines" -ne 0 ]; then
            validation_rc=1
        fi
    fi
fi

status=pass
if [ "$validation_rc" -ne 0 ] || [ "$stop_rc" -ne 0 ]; then
    status=failed
fi
archive_output=$("${repo_root}/xz_run_new/tools/archive_experiment.sh" "${ycsb_archive_label}_${status}")
archive_rc=$?
[ -z "$archive_output" ] || printf '%s\n' "$archive_output"


if [ "$stop_rc" -ne 0 ]; then
    echo "error: final stop_experiment_cluster.sh all failed; not retrying. Resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
fi
tmp_cleanup_rc=0
if [ "$archive_rc" -eq 0 ] && [ "$stop_rc" -eq 0 ]; then
    "${repo_root}/xz_run_new/tools/cleanup_experiment_tmp.sh" --apply || tmp_cleanup_rc=$?
fi

if [ "$validation_rc" -ne 0 ] || [ "$archive_rc" -ne 0 ] || \
   [ "$stop_rc" -ne 0 ] || [ "$tmp_cleanup_rc" -ne 0 ]; then
    echo "error: YCSB-C failed: init_rc=${run_rc} validation_rc=${validation_rc} archive_rc=${archive_rc} stop_rc=${stop_rc} tmp_cleanup_rc=${tmp_cleanup_rc}" >&2
    [ -f "$run_log" ] && tail -120 "$run_log" >&2
    exit 1
fi
exit 0
