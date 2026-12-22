#!/usr/bin/bash

# Archive the current local/remote tmp directories before the next init wipes
# them. The destination is ignored by Git and finalized atomically by rename.

set -euo pipefail

usage() {
    cat <<'EOF'
usage: archive_experiment.sh NAME

NAME must contain only letters, digits, dot, underscore, or dash. The script
creates xz_run_new/results/NAME_YYYYMMDDTHHMMSSZ and records the controller plus
every profile node's tmp directory, Git state, and binary/config preflight output.
The live zookeeper_data directory is deliberately excluded; readable ZooKeeper
logs remain available. The script never deletes source, tmp, or an archive.
EOF
}

if [ "$#" -eq 1 ] && { [ "$1" = -h ] || [ "$1" = --help ]; }; then
    usage
    exit 0
fi
if [ "$#" -ne 1 ] || ! [[ "$1" =~ ^[A-Za-z0-9._-]+$ ]]; then
    usage >&2
    exit 2
fi
archive_label=$1

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

tmp_root="${repo_root}/xz_run_new/tmp"
results_root="${repo_root}/xz_run_new/results"
if [ -L "$tmp_root" ] || [ ! -d "$tmp_root" ]; then
    echo "error: tmp must be an existing real directory: ${tmp_root}" >&2
    exit 1
fi
if find "$tmp_root" -type l -print -quit | grep -q .; then
    echo "error: refusing to archive symlinks from ${tmp_root}" >&2
    exit 1
fi
if [ -L "$results_root" ]; then
    echo "error: results root must not be a symlink: ${results_root}" >&2
    exit 1
fi
mkdir -p "$results_root"

timestamp=$(date -u +%Y%m%dT%H%M%SZ)
destination="${results_root}/${archive_label}_${timestamp}"
staging="${results_root}/.${archive_label}_${timestamp}.partial.$$"
if [ -e "$destination" ] || [ -e "$staging" ]; then
    echo "error: archive destination already exists" >&2
    exit 1
fi

archive_complete=0
on_exit() {
    if [ "$archive_complete" -ne 1 ] && [ -d "$staging" ]; then
        echo "error: archive incomplete; preserved staging directory: ${staging}" >&2
    fi
}
trap on_exit EXIT

mkdir -p "$staging"
# ZooKeeper transaction logs and snapshots are reproducible coordination state,
# not experiment evidence. Exclude them at copy time so even a failed staging
# archive never contains the potentially large live dataDir.
rsync -a --exclude='/zookeeper_data/' "${tmp_root}/" "${staging}/"

mapfile -t all_nodes < <(xz_unique_nodes "${cluster_node_list[@]}" "${standby_compute_node_list[@]}")
copy_remote_node() {
    local node=$1
    xz_rsync_retry "node${node} artifact rsync" -s -a -e "$XZ_LOCAL_RSYNC_SSH" \
        --exclude='/zookeeper_data/' \
        "node${node}:${SPDK_X_DIR}/xz_run_new/tmp/" "${staging}/remote_nodes/node${node}/" || return 1
}

copy_pids=()
copy_nodes=()
for node in "${all_nodes[@]}"; do
    if [ "$node" -eq "$controller_node_id" ]; then
        continue
    fi
    mkdir -p "${staging}/remote_nodes/node${node}"
    copy_remote_node "$node" &
    copy_pids+=($!)
    copy_nodes+=("$node")
done
copy_failed() {
    echo "error: artifact collection failed for node${copy_nodes[$1]}" >&2
}
xz_wait_pids copy_failed "${copy_pids[@]}" || exit 1

if find "$staging" -type l -print -quit | grep -q .; then
    echo "error: archived content contains a symlink; refusing to finalize" >&2
    exit 1
fi
if find "$staging" -type d -name zookeeper_data -print -quit | grep -q .; then
    echo "error: ZooKeeper dataDir entered the archive despite the exclusion" >&2
    exit 1
fi

{
    printf 'archive_name=%s\n' "$archive_label"
    printf 'created_utc=%s\n' "$timestamp"
    printf 'repo_root=%s\n' "$repo_root"
    printf 'cluster_profile=%s\n' "$cluster_profile"
    printf 'controller_node_id=%s\n' "$controller_node_id"
    printf 'cluster_node_list=%s\n' "${cluster_node_list[*]}"
    printf 'main_node_id=%s\n' "$main_node_id"
    printf 'secondary_compute_node_list=%s\n' "${secondary_compute_node_list[*]}"
    printf 'replica_executor_node_list=%s\n' "${replica_executor_node_list[*]}"
    printf 'replica_slot_owner_list=%s\n' "${replica_slot_owner_list[*]}"
    printf 'storage_node_list=%s\n' "${storage_node_list[*]}"
    printf 'zk_node_list=%s\n' "${zk_node_list[*]}"
    printf 'zk_server=%s\n' "$zk_server"
    printf 'build_type=%s\n' "$build_type"
    printf 'ycsb_fieldcount=%s\n' "$ycsb_fieldcount"
    printf 'ycsb_fieldlength=%s\n' "$ycsb_fieldlength"
    printf 'head=%s\n' "$(git -C "$repo_root" rev-parse HEAD)"
    printf '\n[local source/config sha256]\n'
    sha256sum \
        "${script_dir}/config.sh" \
        "${script_dir}/load_config.sh" \
        "${_xz_hardware_sh}" \
        "${cluster_profile}/cluster.sh" \
        "${all_node_config_file}" \
        "${storage_node_config_file_list[@]}"
    for runtime_file in cluster_runtime_p_args.txt cluster_runtime_p_args_storage.txt; do
        if [ -f "${staging}/${runtime_file}" ]; then
            printf '%s  xz_run_new/tmp/%s\n' \
                "$(sha256sum "${staging}/${runtime_file}" | awk '{print $1}')" \
                "$runtime_file"
        fi
    done
    printf '\n[git status --short]\n'
    git -C "$repo_root" status --short
    printf '\n[cluster binary/config check]\n'
    "${script_dir}/check_experiment_cluster.sh" binaries
} >"${staging}/manifest.txt"

mv -- "$staging" "$destination"
archive_complete=1
trap - EXIT
printf 'archive=%s\n' "$destination"
