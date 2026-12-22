#!/usr/bin/bash

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"

usage() {
    cat <<'EOF'
usage: init_on_node0.sh

Prepares the configured cluster for an experiment: verifies topology and
private networking, stops leftover processes, syncs and builds, resets SPDK,
makes BlobFS, starts ZooKeeper, storage, metadata_daemon, and
compute nodes. Prints "Cluster initialization complete" once every service is
ready. Launches no YCSB workload; run_ycsb_experiment.sh does that.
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

cd "$repo_root" || exit 1

rm -f -- ./core.*

source "${script_dir}/tools/load_config.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/kill_nodes.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/sync_code_and_compile.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/prepare_spdk.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/run_storage_nodes.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/run_metadata_daemon.sh"
source "${SPDK_X_DIR}/xz_run_new/tools/run_secondary_compute_nodes.sh"

mapfile -t all_nodes < <(xz_unique_nodes "${cluster_node_list[@]}" "${standby_compute_node_list[@]}")
all_node_cnt=${#all_nodes[@]}
echo "all_nodes:" "${all_nodes[@]}"
echo "all_node_cnt: ${all_node_cnt}"


echo -e "\e[33m 0 verify configured topology and private network\e[0m"
"${repo_root}/xz_run_new/tools/check_experiment_cluster.sh" topology || exit 1


echo -e "\e[33m 1 kill all eLSM tree process in all nodes\e[0m"
if ! "${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all; then
    echo "error: initial stop_experiment_cluster.sh all failed; not retrying. Resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
    exit 1
fi

init_roles_started=0
init_cpu_applied=0
init_irq_applied=0
init_external_stop=0
init_readiness_published=0
init_exit_cleanup() {
    local rc=$?
    trap - EXIT
    if [ "$rc" -ne 0 ] && [ "$init_external_stop" -eq 0 ]; then
        if [ "$init_roles_started" -eq 1 ]; then
            echo "warning: init failed after starting roles; stopping cluster once; evidence remains in ${SPDK_X_DIR}/xz_run_new/tmp" >&2
            if ! "${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh" all; then
                echo "error: stop after failed init failed; resolve any D-state process, then run ${repo_root}/xz_run_new/tools/stop_experiment_cluster.sh all" >&2
                rc=1
            fi
        else
            if [ "$init_irq_applied" -eq 1 ]; then
                "${repo_root}/xz_run_new/tools/configure_nic_irq_affinity.sh" restore || rc=1
            fi
            if [ "$init_cpu_applied" -eq 1 ]; then
                "${repo_root}/xz_run_new/tools/configure_cpu_performance.sh" restore || rc=1
            fi
        fi
    fi
    exit "$rc"
}
trap init_exit_cleanup EXIT
init_signal_exit() {
    if [ "$init_readiness_published" -eq 1 ]; then
        init_external_stop=1
    fi
    exit "$1"
}
init_external_stop_handler() {
    init_external_stop=1
    exit 143
}
trap 'init_signal_exit 130' INT
trap 'init_signal_exit 143' TERM
trap init_external_stop_handler USR1

"${repo_root}/xz_run_new/tools/prune_experiment_results.sh" --apply || exit 1
tmp_root="${SPDK_X_DIR}/xz_run_new/tmp"
if [ -L "$tmp_root" ]; then
    echo "error: experiment tmp root must not be a symlink: ${tmp_root}" >&2
    exit 1
fi
rm -rf -- "${tmp_root:?}"
mkdir -p "$tmp_root"
printf '%s\n' "$CLUSTER_RUNTIME_P_ARGS" >"${tmp_root}/cluster_runtime_p_args.txt"
printf '%s\n' "$CLUSTER_RUNTIME_P_ARGS_STORAGE" >"${tmp_root}/cluster_runtime_p_args_storage.txt"

echo -e "\e[33m 2 sync code and compile\e[0m"
if [ "$rebuild_code" -ge 1 ]; then
    sync_code_and_compile "${all_nodes[@]}" >${SPDK_X_DIR}/xz_run_new/tmp/sync_to_all_nodes.log 2>&1 || exit 1
fi

echo -e "\e[33m 2.1 verify cluster binaries and configs\e[0m"
if ! "${repo_root}/xz_run_new/tools/check_experiment_cluster.sh" binaries \
    >"${SPDK_X_DIR}/xz_run_new/tmp/pre_start_binary_check.log" 2>&1; then
    cat "${SPDK_X_DIR}/xz_run_new/tmp/pre_start_binary_check.log" >&2
    echo "error: role binaries or configs differ from the controller." >&2
    echo "retry with ELSMTREE_REBUILD_CODE=1" >&2
    echo "or stop_experiment_cluster.sh all, then deploy_workspace_artifacts.sh" >&2
    exit 1
fi

echo -e "\e[33m 3.0 verify experiment processes are gone before SPDK reset\e[0m"
"${repo_root}/xz_run_new/tools/check_experiment_cluster.sh" stopped-all || exit 1


echo -e "\e[33m 3.1 release spdk env\e[0m"
run_spdk_on_nodes release || exit 1

echo -e "\e[33m 3.2 init spdk env\e[0m"
run_spdk_on_nodes init || exit 1

echo -e "\e[33m 3.3 configure CPU boost and performance governor\e[0m"
init_cpu_applied=1
"${repo_root}/xz_run_new/tools/configure_cpu_performance.sh" apply \
    >"${SPDK_X_DIR}/xz_run_new/tmp/cpu_performance.log" 2>&1 || {
    cat "${SPDK_X_DIR}/xz_run_new/tmp/cpu_performance.log" >&2
    "${repo_root}/xz_run_new/tools/configure_cpu_performance.sh" restore || true
    init_cpu_applied=0
    exit 1
}


echo -e "\e[33m 3.4 configure private NIC IRQ affinity\e[0m"
init_irq_applied=1
"${repo_root}/xz_run_new/tools/configure_nic_irq_affinity.sh" apply \
    >"${SPDK_X_DIR}/xz_run_new/tmp/nic_irq_affinity.log" 2>&1 || {
    cat "${SPDK_X_DIR}/xz_run_new/tmp/nic_irq_affinity.log" >&2
    "${repo_root}/xz_run_new/tools/configure_nic_irq_affinity.sh" restore || true
    "${repo_root}/xz_run_new/tools/configure_cpu_performance.sh" restore || true
    init_irq_applied=0
    init_cpu_applied=0
    exit 1
}


echo -e "\e[33m 4 run storage nodes\e[0m"
init_roles_started=1
run_storage_nodes || exit 1

echo -e "\e[33m 5 make blobfs\e[0m"
echo "storage_node_ip_map: ${storage_node_ip_map}"
for ((i = 0; i < ${#storage_node_list[@]}; i++)); do
    echo "------------ ${remote_ssd_name_list[$i]} make blobfs ------------"
    ssh "$main_node_host" "cd $(printf '%q' "$SPDK_X_DIR") && export LD_LIBRARY_PATH=$(printf '%q' "$SPDK_RUNTIME_LIBRARY_PATH")\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH} && ./test/blobfs/mkfs/mkfs $(printf '%q' "$all_node_config_file") $(printf '%q' "${remote_ssd_name_list[$i]}") -P $(printf '%q' "$blobfs_partition_count")" >${SPDK_X_DIR}/xz_run_new/tmp/mkfs_${remote_ssd_name_list[$i]}.log 2>&1 || exit 1
    echo "storage_node_ip_map: ${storage_node_ip_map}" >>${SPDK_X_DIR}/xz_run_new/tmp/mkfs_${remote_ssd_name_list[$i]}.log

    current_storage_node=${storage_node_list[$i]}
    # for other storage nodes
    for node in "${storage_node_list[@]}"; do
        if [ "$node" -eq "$current_storage_node" ]; then
            continue
        fi
        echo "node${storage_node_list[$i]} attach to node${node}" >>${SPDK_X_DIR}/xz_run_new/tmp/mkfs_${remote_ssd_name_list[$i]}.log 2>&1
        printf -v q_rpc '%q' "${SPDK_X_DIR}/scripts/rpc.py"
        command="${q_rpc} -s /tmp/nvmf_target.sock bdev_nvme_attach_controller -b Node$node -t RDMA -f IPv4 -a ${base_ip}$((node + 1)) -s ${nvmf_trsvcid} -n nqn.2016-06.io.spdk:cnode$node -l 0 -o 0"
        echo ssh "node${storage_node_list[$i]}" "$command"
        ssh "node${storage_node_list[$i]}" "$command" >>${SPDK_X_DIR}/xz_run_new/tmp/mkfs_${remote_ssd_name_list[$i]}.log 2>&1
        echo "node${storage_node_list[$i]} attach to node${node} ok" >>${SPDK_X_DIR}/xz_run_new/tmp/mkfs_${remote_ssd_name_list[$i]}.log 2>&1
    done

    echo -e "\e[32m------------ ${remote_ssd_name_list[$i]} make blobfs ok ---------\e[0m"
done


echo -e "\e[33m 6 run zookeeper\e[0m"
start_zookeeper_process || exit 1


echo -e "\e[33m 6.5 run metadata_daemon on all compute nodes\e[0m"
ELSMTREE_BLOBFS_LAYOUT_PUBLISH=1 run_metadata_daemon || exit 1


echo "7 wait for active block allocator"
deadline=$((SECONDS + 180))
while true; do
    if ready=$(timeout 10 "$ZK_HOME/bin/zkCli.sh" -server "$zk_server" get /a/blobfs_proxy/block_alloc_ready 2>&1) &&
       grep -Eq '^[1-9][0-9]*[|][0-9.]+:[0-9]+$' <<<"$ready"; then
        break
    fi
    if (( SECONDS >= deadline )); then
        echo "Block allocator readiness timed out: $ready" >&2
        exit 1
    fi
    sleep 0.2
done

echo -e "\e[33m 8 start compute cluster\e[0m"
run_compute_nodes || exit 1

trap '' INT TERM
init_readiness_published=1
init_external_stop=1
echo "Cluster initialization complete"
trap - INT TERM
exit 0
