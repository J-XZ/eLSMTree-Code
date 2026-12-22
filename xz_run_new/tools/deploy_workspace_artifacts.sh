#!/usr/bin/bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"

if [ "$#" -ne 0 ]; then
    echo "usage: deploy_workspace_artifacts.sh" >&2
    exit 2
fi

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

storage_nvmf="$(realpath -e -- "${SPDK_X_DIR}/build/lib/libspdk_nvmf.so")"
if [[ "$storage_nvmf" != "${SPDK_X_DIR}/build/lib/libspdk_nvmf.so."* ]]; then
    echo "error: libspdk_nvmf must resolve inside the workspace build/lib" >&2
    exit 1
fi
compute_blobfs="$(realpath -e -- "${SPDK_X_DIR}/build/lib/libspdk_blobfs.so")"
if [[ "$compute_blobfs" != "${SPDK_X_DIR}/build/lib/libspdk_blobfs.so."* ]]; then
    echo "error: libspdk_blobfs must resolve inside the workspace build/lib" >&2
    exit 1
fi
compute_my_signal="${SPDK_X_DIR}/my_signal/build/libmy_signal.so"
compute_thread_safe_print="${SPDK_X_DIR}/thread_safe_print/build/libthread_safe_print.so"
compute_thread_pool="${SPDK_X_DIR}/thread_pool/build/libthread_pool.so"
compute_libbloom="$(realpath -e -- "${SPDK_X_DIR}/libbloom/build/libbloom.so.2.0")"
declare -A artifact_path_by_role=(
    [compute]="${SPDK_X_DIR}/YCSB-cpp/build/ycsb"
    [daemon]="${SPDK_X_DIR}/build/leveldb_new/build/eLSM_daemon"
    [ctl]="${SPDK_X_DIR}/build/leveldb_new/build/cluster_ctl"
    [inspect]="${SPDK_X_DIR}/build/leveldb_new/build/elsm_inspect"
    [metadata_daemon]="${SPDK_X_DIR}/build/leveldb_new/build/metadata_daemon"
    [compute_blobfs]="$compute_blobfs"
    [compute_my_signal]="$compute_my_signal"
    [compute_thread_safe_print]="$compute_thread_safe_print"
    [compute_thread_pool]="$compute_thread_pool"
    [compute_libbloom]="$compute_libbloom"
    [storage]="${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target"
    [storage_nvmf]="$storage_nvmf"
    [mkfs]="${SPDK_X_DIR}/test/blobfs/mkfs/mkfs"
)
compute_roles=(compute daemon ctl inspect metadata_daemon)
if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then
    compute_roles=(compute daemon inspect metadata_daemon fault_blob)
    fault_lib="$SPDK_X_DIR/build/leveldb_new/build_fault/lib"
    export LD_LIBRARY_PATH="$fault_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    artifact_path_by_role[fault_blob]="$fault_lib/libspdk_blob.so.10.0"
    artifact_path_by_role[daemon]="$SPDK_X_DIR/build/leveldb_new/build_fault/eLSM_daemon"
    artifact_path_by_role[metadata_daemon]="$SPDK_X_DIR/build/leveldb_new/build_fault/metadata_daemon"
    zk_hook_dir="$SPDK_X_DIR/correctness_check/zk_hook"
    zk_hook_jar="$zk_hook_dir/zk_wal_hook.jar"
    if [[ ! -s $zk_hook_jar || $zk_hook_dir/PatchLog.java -nt $zk_hook_jar || \
          $zk_hook_dir/ZkWalHook.java -nt $zk_hook_jar || $zk_hook_dir/build.sh -nt $zk_hook_jar ]]; then
        "$zk_hook_dir/build.sh"
    fi
    if [ ! -s "$zk_hook_jar" ]; then
        echo "error: missing zk hook jar: $zk_hook_jar" >&2
        exit 1
    fi
fi
for role in ycsb_kvlog kv_log_verify; do
    if [[ -f $SPDK_X_DIR/YCSB-cpp/build_kvlog/$role ]]; then
        artifact_path_by_role[$role]="$SPDK_X_DIR/YCSB-cpp/build_kvlog/$role"
        compute_roles+=("$role")
    fi
done
for role in "${compute_roles[@]}" compute_blobfs compute_my_signal compute_thread_safe_print compute_thread_pool compute_libbloom storage storage_nvmf mkfs; do
    if [ ! -x "${artifact_path_by_role[$role]}" ]; then
        echo "error: missing workspace ${role} binary: ${artifact_path_by_role[$role]}" >&2
        exit 1
    fi
done

unique_nodes() {
    printf '%s\n' "$@" | awk 'NF && !seen[$0]++'
}
mapfile -t compute_nodes < <(unique_nodes "${compute_node_list[@]}" "${standby_compute_node_list[@]}")
mapfile -t storage_nodes < <(unique_nodes "${storage_node_list[@]}")
mapfile -t my_signal_nodes < <(unique_nodes "${compute_nodes[@]}" "${storage_nodes[@]}")

"${script_dir}/check_experiment_cluster.sh" stopped-all

declare -A node_items=()
queue_path() {
    local role=$1 node=$2 path=$3
    [ "$node" -eq "$controller_node_id" ] && return 0
    node_items[$node]+="${role}|${path}"$'\n'
}
queue_role() {
    queue_path "$1" "$2" "${artifact_path_by_role[$1]}"
}
for i in "${!storage_node_list[@]}"; do
    node=${storage_node_list[$i]}
    queue_role storage "$node"
    queue_role storage_nvmf "$node"
    queue_path storage_config "$node" "${storage_node_config_file_list[$i]}"
done
for node in "${compute_nodes[@]}"; do
    for role in "${compute_roles[@]}"; do queue_role "$role" "$node"; done
    queue_role compute_blobfs "$node"
    queue_role compute_libbloom "$node"
    queue_path compute_config "$node" "$all_node_config_file"
done
for node in "${my_signal_nodes[@]}"; do
    queue_role compute_my_signal "$node"
    queue_role compute_thread_safe_print "$node"
    queue_role compute_thread_pool "$node"
done
if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then
    for node in "${zk_node_list[@]}"; do
        queue_path zk_hook "$node" "$zk_hook_jar"
    done
fi
queue_role mkfs "$main_node_id"

deploy_node() {
    local node=$1 entry role path
    local -a dirs=() q_dirs=() entries=()
    declare -A seen_dir=()
    while IFS= read -r entry; do
        [ -n "$entry" ] || continue
        entries+=("$entry")
        path=${entry#*|}
        dir=$(dirname -- "$path")
        if [ -z "${seen_dir[$dir]+x}" ]; then
            seen_dir[$dir]=1
            dirs+=("$dir")
        fi
    done <<<"${node_items[$node]}"
    for dir in "${dirs[@]}"; do
        q_dirs+=("$(printf '%q' "$dir")")
    done
    ssh "node${node}" "mkdir -p -- ${q_dirs[*]}" || return 1
    for entry in "${entries[@]}"; do
        role=${entry%%|*}
        path=${entry#*|}
        xz_rsync_retry "${role} deploy to node${node}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
            "$path" "node${node}:${path}" || return 1
    done
}

pids=()
labels=()
for node in "${!node_items[@]}"; do
    deploy_node "$node" &
    pids+=($!)
    labels+=("node${node}")
done

deploy_failed() {
    echo "error: ${labels[$1]} deployment failed" >&2
}
xz_wait_pids deploy_failed "${pids[@]}" || exit 1

"${script_dir}/check_experiment_cluster.sh" binaries
printf 'deployed_workspace repo=%s\n' "$SPDK_X_DIR"
