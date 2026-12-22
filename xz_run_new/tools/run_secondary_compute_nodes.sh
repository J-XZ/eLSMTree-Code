#!/usr/bin/bash

_xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
source "${_xz_script_dir}/load_config.sh"

select_compute_main() {
    local target=$1 i
    [[ $target == "$main_node_id" ]] && return 0
    xz_id_in_list "$target" "${standby_compute_node_list[@]}" || xz_die "not a standby compute node: $target"
    for i in "${!replica_executor_node_list[@]}"; do
        if [[ ${replica_executor_node_list[i]} == "$main_node_id" ]]; then replica_executor_node_list[i]=$target; fi
    done
    for i in "${!replica_slot_owner_list[@]}"; do
        if [[ ${replica_slot_owner_list[i]} == "$main_node_id" ]]; then replica_slot_owner_list[i]=$target; fi
    done
    main_node_id=$target
    main_node_ip="${base_ip}$((target + 1))"
    compute_node_list=("$target" "${secondary_compute_node_list[@]}")
    local IFS=,
    CLUSTER_RUNTIME_P_ARR+=(-p "kMainNodeIp=$main_node_ip"
        -p "kReplicaExecutorNodeIds=${replica_executor_node_list[*]}"
        -p "kReplicaSlotOwnerNodeIds=${replica_slot_owner_list[*]}")
}

launch_compute_node() {
    local index=$1 mode=$2 node kind port ip cores reactor bg dispatch write_reply subcompaction slots foreground replica log
    local name command setup="" args_q repo_q tmp_q log_q
    local tmp="$SPDK_X_DIR/xz_run_new/tmp"
    local -a env_args=() args=() numa_args=()
    if (( index < 0 )); then
        node=$main_node_id kind=main ip=$main_node_ip port=1912
        cores=$primary_compute_node_core_list reactor=$primary_compute_node_reactor_core_list
        numa_args=("${MAIN_COMPUTE_NUMACTL_ARGS[@]}")
        bg=$primary_compute_node_agent_leveldb_bg
        dispatch=$primary_compute_node_dispatch_apply_core
        write_reply=$primary_compute_node_write_reply_core_list
        subcompaction=$primary_compute_node_sub_compaction_worker_core_list
        slots=$MAIN_OWNED_REPLICA_SLOTS
        foreground=$primary_foreground_spdk_io_cores replica=$primary_replica_spdk_io_cores
        log=eLSM_daemon_main.txt
    else
        node=${secondary_compute_node_list[index]} kind=client
        ip=${client_rpc_ips[index]} port=${client_rpc_ports[index]}
        cores=$secondary_compute_node_core_list reactor=$secondary_compute_node_reactor_core_list
        numa_args=(--physcpubind="$secondary_compute_node_app_core_list" --membind="$numa_node")
        bg=$secondary_compute_node_agent_leveldb_bg
        dispatch=$secondary_compute_node_dispatch_apply_core
        write_reply=$secondary_compute_node_write_reply_core_list
        subcompaction=$secondary_compute_node_sub_compaction_worker_core_list
        slots=${SECONDARY_OWNED_REPLICA_SLOTS[index]}
        foreground=$secondary_foreground_spdk_io_cores replica=$secondary_replica_spdk_io_cores
        log=secondary_compute_node.txt
    fi
    for name in ELSMTREE_COMPACTION_TRACE ELSMTREE_SHADOW_PLANNER ELSMTREE_COMPACTION_IDLE_SAMPLE; do
        if [[ ${!name:-} == 1 ]]; then env_args+=("$name=1"); fi
    done
    local compute_bin="$SPDK_X_DIR/build/leveldb_new/build/eLSM_daemon"
    if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then
        compute_bin="$SPDK_X_DIR/build/leveldb_new/build_fault/eLSM_daemon"
    fi
    args=(sudo "${env_args[@]}" numactl "${numa_args[@]}"
          "$compute_bin"
          -P "$SPDK_X_DIR/YCSB-cpp/leveldb/leveldb.properties"
          -p "kind=$kind" -p "elsm.ready_file=$tmp/eLSM_daemon.ready"
          -p "kConfigJsonPath=$all_node_config_file" -p "kNvmfHostCpuCores=$cores"
          -p "kXzDKReactorCores=$reactor"
          -p kDbRpcServerCpuCores=-1 -p kDbRpcClientCpuCores=-1
          -p "kSubCompactionWorkerCpuCores=$subcompaction"
          -p "kLeveldbBgWorkCore=$bg" -p "kDispatchApplyCore=$dispatch" -p "kClientCnt=$client_cnt" -p "kWhichClient=$index"
          -p "kCopyCnt=$copy_cnt" -p "kOwnedReplicaSlots=$slots" "${CLUSTER_RUNTIME_P_ARR[@]}")
    if [[ $kind == main && -n ${primary_compute_node_main_edit_apply_core:-} ]]; then
        args+=(-p "kMainEditApplyCore=$primary_compute_node_main_edit_apply_core")
    fi
    [[ -z $write_reply ]] || args+=(-p "kWriteReplyCores=$write_reply")
    [[ -z $foreground ]] || args+=(-p "kForegroundSpdkIoCores=$foreground")
    [[ -z $replica ]] || args+=(-p "kReplicaSpdkIoCores=$replica")
    [[ -z ${RESHARD_WINDOW_NODE_CNT:-} ]] || args+=(-p "kReshardWindowNodeCnt=$RESHARD_WINDOW_NODE_CNT")
    [[ -z ${RESHARD_IMBALANCE_RATIO:-} ]] || args+=(-p "kReshardImbalanceRatio=$RESHARD_IMBALANCE_RATIO")
    if [[ $mode == takeover ]]; then
        args+=(--takeover)
        log=eLSM_daemon_takeover.txt
    elif [[ $mode == reopen ]]; then
        args+=(-p elsm.reopen=1)
    else
        setup='sudo ./xz_run_new/tools/clear_page_cache.sh'
    fi
    printf -v args_q '%q ' "${args[@]}"
    printf -v repo_q '%q' "$SPDK_X_DIR"
    printf -v tmp_q '%q' "$tmp"
    printf -v log_q '%q' "$tmp/$log"
    command=$(cat <<EOF
set -eu
cd $repo_q
mkdir -p $tmp_q
$setup
test -z "\$(ss -H -ltn 'sport = :$port')"
rm -f -- $tmp_q/eLSM_daemon.ready
nohup $args_q </dev/null >$log_q 2>&1 &
pid=\$!
deadline=\$((SECONDS + 180))
while kill -0 "\$pid" 2>/dev/null && (( SECONDS < deadline )); do
    if ss -H -ltn 'sport = :$port' | grep -Fq -e '$ip:$port' -e '$ip]:$port'; then
        if [[ $kind == client ]]; then
            grep -Fq 'trying to connect to $main_node_ip' $log_q && exit 0
        elif grep -Fxq ready $tmp_q/eLSM_daemon.ready 2>/dev/null; then
            exit 0
        fi
    fi
    sleep 0.2
done
tail -n 40 $log_q >&2
exit 1
EOF
)
    echo "Starting eLSM_daemon $kind on node$node ($ip:$port)"
    ssh "node$node" "$command"
}

run_compute_nodes() {
    local mode=${1:-init} i node tmp_q
    local -a client_rpc_ips client_rpc_ports pids=()
    IFS=, read -ra client_rpc_ips <<<"$CLIENT_NODE_RPC_IP_LIST"
    IFS=, read -ra client_rpc_ports <<<"$CLIENT_NODE_RPC_PORT_LIST"
    compute_failed() { echo "error: compute startup barrier failed at index $1" >&2; }
    for ((i=0; i<client_cnt; ++i)); do
        launch_compute_node "$i" "$mode" &
        pids+=($!)
    done
    xz_wait_pids compute_failed "${pids[@]}" || return 1
    launch_compute_node -1 "$mode" || return 1
    printf -v tmp_q '%q' "$SPDK_X_DIR/xz_run_new/tmp"
    pids=()
    for ((i=0; i<client_cnt; ++i)); do
        node=${secondary_compute_node_list[i]}
        ssh "node$node" "deadline=\$((SECONDS+90))
          until grep -Fxq ready $tmp_q/eLSM_daemon.ready 2>/dev/null &&
                ss -H -ltn 'sport = :${client_rpc_ports[i]}' | grep -Fq -e '${client_rpc_ips[i]}:${client_rpc_ports[i]}' -e '${client_rpc_ips[i]}]:${client_rpc_ports[i]}'; do
              (( SECONDS < deadline )) || exit 1
              sleep 0.2
          done" &
        pids+=($!)
    done
    xz_wait_pids compute_failed "${pids[@]}" || return 1
    verify_process_running_in_all_node "${#compute_node_list[@]}" "${compute_node_list[@]}" eLSM_daemon
}
