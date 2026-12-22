#!/usr/bin/bash

# Remove only profile-derived cluster /tmp state and the main node's exact live
# ZooKeeper dataDir. Readable logs and unrelated system files are out of scope
# and must be managed by their own owners.

set -euo pipefail

usage() {
    cat <<'EOF'
usage: cleanup_experiment_tmp.sh [--dry-run|--apply]

The default is --dry-run. --apply first requires all experiment processes to
be stopped, then removes only profile-derived LevelDB directories on compute nodes, stale nvmf_target.sock{,.lock} on storage nodes, and the main node's live
ZooKeeper dataDir. Readable logs under xz_run_new/tmp are preserved.

Run this only after required logs have been archived. Do not run it between
the close and reopen phases of a recovery experiment.
EOF
}

mode=dry-run
case "${1:---dry-run}" in
    --dry-run)
        [ "$#" -le 1 ] || { usage >&2; exit 2; }
        ;;
    --apply)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        mode=apply
        ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

canonical_db_path=$(realpath -m -- "$db_log_path")
if [ "$canonical_db_path" != "$db_log_path" ] ||
   ! [[ "$db_log_path" =~ ^/tmp/[A-Za-z0-9._-]+$ ]]; then
    echo "error: kDbPath cleanup requires one normalized direct child of /tmp: ${db_log_path}" >&2
    exit 1
fi

if [ "$mode" = apply ]; then
    # Keep this safety check immediately adjacent to deletion. A stopped check
    # in an earlier phase is not accepted as authority to clean live state.
    "${script_dir}/check_experiment_cluster.sh" stopped-all
fi

declare -a records=()
declare -A seen=()
add_target() {
    local node=$1 kind=$2 target=$3 key
    if ! [[ "$node" =~ ^[0-9]+$ ]]; then
        echo "error: invalid node id: ${node}" >&2
        exit 1
    fi
    if ! [[ "$target" =~ ^/tmp/[A-Za-z0-9._-]+$ ]]; then
        echo "error: refusing non-direct /tmp target: ${target}" >&2
        exit 1
    fi
    key="${node}|${kind}|${target}"
    if [ -z "${seen[$key]+x}" ]; then
        seen[$key]=1
        records+=("$key")
    fi
}

for node in "${compute_node_list[@]}" "${standby_compute_node_list[@]}"; do
    add_target "$node" directory "$db_log_path"
done
for i in "${!secondary_compute_node_list[@]}"; do
    add_target "${secondary_compute_node_list[$i]}" directory \
        "${db_log_path}client${secondary_which_client[$i]}"
done

for node in "${storage_node_list[@]}"; do
    add_target "$node" socket /tmp/nvmf_target.sock
    add_target "$node" file /tmp/nvmf_target.sock.lock
done
extra_nvmf_hosts="${SPDK_X_DIR}/xz_run_new/tmp/watch_extra_nvmf_hosts"
if [ -f "$extra_nvmf_hosts" ]; then
    while IFS= read -r nid || [ -n "$nid" ]; do
        nid="${nid%%#*}"
        nid="${nid//[[:space:]]/}"
        [ -n "$nid" ] || continue
        [[ "$nid" =~ ^[0-9]+$ ]] || continue
        add_target "$nid" socket /tmp/nvmf_target.sock
        add_target "$nid" file /tmp/nvmf_target.sock.lock
    done < "$extra_nvmf_hosts"
fi

cleanup_one() {
    local record=$1 node kind target q_kind q_mode q_target
    IFS='|' read -r node kind target <<<"$record"
    printf -v q_kind '%q' "$kind"
    printf -v q_mode '%q' "$mode"
    printf -v q_target '%q' "$target"

    # Values are profile-derived and validated above; %q keeps them as one
    # remote shell word. All validation and deletion occur in the same shell.
    # shellcheck disable=SC2029
    ssh "node${node}" "set -euo pipefail
kind=${q_kind}
mode=${q_mode}
target=${q_target}
if [ ! -e \"\$target\" ] && [ ! -L \"\$target\" ]; then
  printf 'absent node=node%s path=%s\\n' '${node}' \"\$target\"
  exit 0
fi
if [ -L \"\$target\" ]; then
  echo \"error: refusing top-level symlink: \$target\" >&2
  exit 1
fi
resolved=\$(realpath -e -- \"\$target\")
if [ \"\$resolved\" != \"\$target\" ] || [ \"\$(dirname -- \"\$target\")\" != /tmp ]; then
  echo \"error: cleanup target escaped /tmp: \$target -> \$resolved\" >&2
  exit 1
fi
case \"\$kind\" in
  directory)
    [ -d \"\$target\" ] || { echo \"error: expected directory: \$target\" >&2; exit 1; }
    if find -P \"\$target\" -xdev -type l -print -quit | grep -q .; then
      echo \"error: refusing directory containing symlinks: \$target\" >&2
      exit 1
    fi
    ;;
  socket)
    [ -S \"\$target\" ] || { echo \"error: expected socket: \$target\" >&2; exit 1; }
    ;;
  file)
    [ -f \"\$target\" ] || { echo \"error: expected regular file: \$target\" >&2; exit 1; }
    ;;
  *)
    echo \"error: unsupported target kind: \$kind\" >&2
    exit 1
    ;;
esac
bytes=\$(du -sx -B1 -- \"\$target\" 2>/dev/null | cut -f1)
printf '%s node=node%s bytes=%s kind=%s path=%s\\n' \"\$mode\" '${node}' \"\${bytes:-0}\" \"\$kind\" \"\$target\"
if [ \"\$mode\" = apply ]; then
  if [ \"\$kind\" = directory ]; then
    find -P \"\$target\" -xdev -depth -delete
  else
    rm -f -- \"\$target\"
  fi
  if [ -e \"\$target\" ] || [ -L \"\$target\" ]; then
    echo \"error: cleanup did not remove exact target: \$target\" >&2
    exit 1
  fi
fi"
}

pids=()
labels=()
for record in "${records[@]}"; do
    cleanup_one "$record" &
    pids+=($!)
    labels+=("$record")
done
cleanup_failed() {
    echo "error: cleanup failed for ${labels[$1]}" >&2
}
xz_wait_pids cleanup_failed "${pids[@]}" || exit 1

cleanup_zookeeper_data_on_node() {
    local host=$1
    local expected="${repo_root}/xz_run_new/tmp/zookeeper_data"
    local q_mode q_target q_expected
    [ "$ZK_DATA_DIR" = "$expected" ] || {
        echo "error: unexpected ZooKeeper cleanup target: ${ZK_DATA_DIR}" >&2
        return 1
    }
    printf -v q_mode '%q' "$mode"
    printf -v q_target '%q' "$ZK_DATA_DIR"
    printf -v q_expected '%q' "$expected"
    ssh "$host" "set -euo pipefail
mode=${q_mode}; target=${q_target}; expected=${q_expected}
test \"\$target\" = \"\$expected\"
if [ ! -e \"\$target\" ] && [ ! -L \"\$target\" ]; then
  echo 'absent node=${host} path='\"\$target\"
  exit 0
fi
[ ! -L \"\$target\" ] && [ -d \"\$target\" ] || { echo \"error: ZooKeeper dataDir must be a real directory: \$target\" >&2; exit 1; }
resolved=\$(realpath -e -- \"\$target\")
[ \"\$resolved\" = \"\$expected\" ] || { echo \"error: ZooKeeper dataDir escaped expected path: \$resolved\" >&2; exit 1; }
if find -P \"\$target\" -xdev -type l -print -quit | grep -q .; then
  echo \"error: refusing ZooKeeper dataDir containing symlinks: \$target\" >&2
  exit 1
fi
bytes=\$(du -sx -B1 -- \"\$target\" 2>/dev/null | cut -f1)
printf '%s node=${host} bytes=%s kind=directory path=%s\\n' \"\$mode\" \"\${bytes:-0}\" \"\$target\"
if [ \"\$mode\" = apply ]; then
  find -P \"\$target\" -xdev -depth -delete
  [ ! -e \"\$target\" ] && [ ! -L \"\$target\" ] || { echo \"error: cleanup did not remove ZooKeeper dataDir: \$target\" >&2; exit 1; }
fi"
}

cleanup_zookeeper_data() {
    local host
    local -a zk_pids=() zk_hosts=()
    for host in "${zk_host_list[@]}"; do
        cleanup_zookeeper_data_on_node "$host" &
        zk_pids+=($!)
        zk_hosts+=("$host")
    done
    zk_cleanup_failed() {
        echo "error: ZooKeeper dataDir cleanup failed on ${zk_hosts[$1]}" >&2
    }
    xz_wait_pids zk_cleanup_failed "${zk_pids[@]}" || return 1
}

cleanup_zookeeper_data
