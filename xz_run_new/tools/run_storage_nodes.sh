#!/usr/bin/bash

_xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
source "${_xz_script_dir}/load_config.sh"

_xz_start_storage_node() {
    local nid=$1 config=$2 target_bdev=${3:-} ip_map=${4:-} xzdk_port=${5:-}
    local q_spdk q_tmp q_binary q_config q_process_log q_rpc command q_bdev=""
    local override_arg="" examine=0
    if [ -n "$target_bdev" ]; then
        examine=1
        printf -v q_bdev '%q' "$target_bdev"
        printf -v override_arg -- '-p kStorageNodeIpMap=%q' "$ip_map"
    fi
    printf -v q_spdk '%q' "$SPDK_X_DIR"
    printf -v q_tmp '%q' "${SPDK_X_DIR}/xz_run_new/tmp"
    printf -v q_binary '%q' "${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target"
    printf -v q_config '%q' "$config"
    printf -v q_process_log '%q' "${SPDK_X_DIR}/xz_run_new/tmp/nvmf_target.txt"
    printf -v q_rpc '%q' "${SPDK_X_DIR}/scripts/rpc.py"
    command=$(cat <<EOF
cd ${q_spdk} || exit 1
mkdir -p ${q_tmp}
if [ -e /tmp/nvmf_target.sock ] && ! pgrep -x my_nvmf_target >/dev/null; then
  rm -f /tmp/nvmf_target.sock
fi
modprobe -r nvme_rdma
modprobe nvme_rdma
nohup numactl --physcpubind=$storage_node_app_core_list --membind=$numa_node \
    ${q_binary} \
    -m "[$storage_node_reactor_core_list]" \
    -xz1 "[$storage_node_xz_rpc_reactor_core_list]" \
    $CLUSTER_RUNTIME_P_ARGS_STORAGE \
    ${override_arg} -c ${q_config} \
    -r /tmp/nvmf_target.sock >${q_process_log} 2>&1 &
rpc=(${q_rpc} -s /tmp/nvmf_target.sock)
deadline=\$((SECONDS + 60))
until [ -S /tmp/nvmf_target.sock ] && "\${rpc[@]}" rpc_get_methods >/dev/null 2>&1; do
  if [ \$SECONDS -ge \$deadline ]; then
    echo "error: nvmf target RPC not ready within 60s" >&2
    exit 1
  fi
  sleep 0.2
done
if [ ${examine} -eq 1 ]; then
    echo "FA_TS tag=nvmf_rpc_ready epoch=\$(date +%s.%N) realtime_ns=\$(date +%s%N)"
fi
"\${rpc[@]}" framework_wait_init
if [ ${examine} -eq 1 ]; then
    "\${rpc[@]}" bdev_examine -b ${q_bdev}
fi
"\${rpc[@]}" bdev_wait_for_examine
if [ ${examine} -eq 1 ]; then
    echo "FA_TS tag=nvmf_examine_done epoch=\$(date +%s.%N) realtime_ns=\$(date +%s%N)"
fi
if ! "\${rpc[@]}" nvmf_get_subsystems | grep -q '"trsvcid": "${nvmf_trsvcid}"'; then
  echo "error: nvmf listener on ${nvmf_trsvcid} not found" >&2
  exit 1
fi
if [ ${examine} -eq 1 ]; then
    deadline=\$((SECONDS + 30))
    until ss -H -ltn "sport = :${xzdk_port}" | grep -q .; do
        if [ \$SECONDS -ge \$deadline ]; then
            echo "error: XzDK :${xzdk_port} not listening within 30s" >&2
            exit 1
        fi
        sleep 0.2
    done
    echo "FA_TS tag=nvmf_xzdk_listen epoch=\$(date +%s.%N) realtime_ns=\$(date +%s%N)"
    ss -H -ltn "sport = :${xzdk_port}"
    tr '\0' ' ' < /proc/\$(pgrep -x my_nvmf_target)/cmdline; echo
fi
EOF
    )
    ssh "node${nid}" "$command" >"${SPDK_X_DIR}/xz_run_new/tmp/nvmf_target_${nid}_prepare.log" 2>&1
}

run_storage_nodes() {
    local node i
    local -a pids=()
    echo "all_storage_nodes: ${storage_node_list[*]}"
    for i in "${!storage_node_list[@]}"; do
        node=${storage_node_list[$i]}
        echo "--------------- node${node} run nvmf target-------------"
        _xz_start_storage_node "$node" "${storage_node_config_file_list[$i]}" &
        pids+=("$!")
        echo "storage_node_xz_rpc_reactor_core_list: ${storage_node_xz_rpc_reactor_core_list}"
    done

    storage_failed() {
        local failed_node=${storage_node_list[$1]}
        echo "error: node${failed_node} nvmf target failed (see xz_run_new/tmp/nvmf_target_${failed_node}_prepare.log)" >&2
    }
    xz_wait_pids storage_failed "${pids[@]}" || return 1
    for node in "${storage_node_list[@]}"; do
        echo -e "\e[32m--------------- node${node} run nvmf target ok ---------\e[0m"
    done
}
