#!/usr/bin/bash

# Read-only, fail-closed checks shared by normal experiments and bug-fix
# validation. This script never kills a process, resets SPDK, or deploys files.

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"
# shellcheck source=xz_run_new/tools/kill_nodes.sh
source "${script_dir}/kill_nodes.sh"

usage() {
    cat <<'EOF'
usage: check_experiment_cluster.sh COMMAND

Read-only commands:
  processes        Report eLSM_daemon/ycsb/metadata_daemon/my_nvmf_target on profile nodes and
                   the project ZooKeeper process on the configured main. Returns 2 if a
                   matching process is in D state.
  stopped-compute  Require eLSM_daemon/ycsb/metadata_daemon to be absent on compute nodes.
                   All-role artifact deployment requires stopped-all instead.
  stopped-db       Require eLSM_daemon and ycsb to be absent.
  reopen-services  Require storage targets, metadata_daemon and ZooKeeper to be running.
  stopped-all      Require every experiment process, including ZooKeeper, to
                   be absent everywhere.
                   Use immediately before a manual SPDK reset.
  binaries         Verify each role executable, main-node mkfs, and configs
                   against the controller; fail if ldd misses a dependency or
                   a resolved first-party shared library (libmy_signal etc.)
                   differs from the controller's copy.
  topology         Verify ordered roles, private nodeN DNS, remote hostname,
                   experiment NIC/MTU, and the shared repository path.
  preflight        Run topology, stopped-all, then binaries.

This script never kills, resets, reboots, deploys, or edits configuration.
EOF
}

all_nodes=("${cluster_node_list[@]}")

remote_topology_script='set -euo pipefail; expected_host=$1; nic=$2; expected_cidr=$3; expected_mtu=$4; repo=$5; [ "$(hostname -s)" = "$expected_host" ]; ip -o -4 addr show dev "$nic" | grep -Fq " ${expected_cidr} "; [ "$(cat "/sys/class/net/${nic}/mtu")" = "$expected_mtu" ]; [ -d "$repo" ]; [ "$(realpath -e -- "$repo")" = "$repo" ]; printf "topology node=%s private_ip=%s nic=%s mtu=%s repo=%s\\n" "$expected_host" "${expected_cidr%/*}" "$nic" "$expected_mtu" "$repo"'

verify_topology() {
    local node expected_ip resolved_ip output failed=0 command
    local pids=() labels=()
    printf 'controller=node%s repo=%s profile=%s\n' "$controller_node_id" "$repo_root" "$cluster_profile"
    printf 'cluster_order=%s main=node%s secondaries=%s storage=%s\n' "${cluster_node_list[*]}" "$main_node_id" "${secondary_compute_node_list[*]}" "${storage_node_list[*]}"
    for node in "${cluster_node_list[@]}"; do
        expected_ip="${base_ip}$((node + 1))"
        resolved_ip=$(getent ahostsv4 "node${node}" | awk '$2 == "STREAM" { print $1; exit }')
        if [ "$resolved_ip" != "$expected_ip" ]; then
            echo "error: node${node} resolves to ${resolved_ip:-nothing}, expected private ${expected_ip}" >&2
            failed=1
            continue
        fi
        command="bash -c $(printf '%q' "$remote_topology_script") xz-topology $(printf '%q' "node${node}") $(printf '%q' "$nic_ifname") $(printf '%q' "${expected_ip}/24") $(printf '%q' "$nic_mtu") $(printf '%q' "$repo_root")"
        (
            if ! output=$(ssh "node${node}" "$command" 2>&1); then
                echo "error: topology validation failed on node${node}" >&2
                printf '%s\n' "$output" >&2
                exit 1
            fi
            printf '%s\n' "$output"
        ) &
        pids+=($!)
        labels+=("node${node}")
    done
    topology_failed() {
        echo "error: ${labels[$1]} topology check failed" >&2
    }
    xz_wait_pids topology_failed "${pids[@]}" || failed=1
    [ "$failed" -eq 0 ]
}

run_process_report() {
    local role_rc=0 zk_rc=0
    report_processes_in_all_node "${#all_nodes[@]}" "${all_nodes[@]}" \
        ycsb eLSM_daemon metadata_daemon target mkfs || role_rc=$?
    report_zookeeper_process || zk_rc=$?
    if [ "$role_rc" -eq 2 ] || [ "$zk_rc" -eq 2 ]; then
        return 2
    fi
    [ "$role_rc" -eq 0 ] && [ "$zk_rc" -eq 0 ]
}

require_compute_stopped() {
    local nodes=()
    mapfile -t nodes < <(xz_unique_nodes "${compute_node_list[@]}")
    verify_process_absent_in_all_node "${#nodes[@]}" "${nodes[@]}" "$@"
}

require_all_stopped() {
    local role_rc=0 zk_rc=0 extra_rc=0
    local extra="${SPDK_X_DIR}/xz_run_new/tmp/watch_extra_nvmf_hosts"
    local extra_nodes=() nid
    verify_process_absent_in_all_node "${#all_nodes[@]}" "${all_nodes[@]}" \
        ycsb eLSM_daemon metadata_daemon target mkfs || role_rc=$?
    if [ -f "$extra" ]; then
        while IFS= read -r nid || [ -n "$nid" ]; do
            nid="${nid%%#*}"
            nid="${nid//[[:space:]]/}"
            [ -n "$nid" ] || continue
            [[ "$nid" =~ ^[0-9]+$ ]] || continue
            extra_nodes+=("$nid")
        done < "$extra"
        if (( ${#extra_nodes[@]} )); then
            mapfile -t extra_nodes < <(xz_unique_nodes "${extra_nodes[@]}")
            verify_process_absent_in_all_node "${#extra_nodes[@]}" "${extra_nodes[@]}" \
                target mkfs || extra_rc=$?
        fi
    fi
    verify_zookeeper_absent || zk_rc=$?
    [ "$role_rc" -eq 0 ] && [ "$extra_rc" -eq 0 ] && [ "$zk_rc" -eq 0 ]
}

first_party_lib_dirs=(libbloom/build my_signal/build thread_pool/build thread_safe_print/build)
first_party_lib_digests_script='
set -euo pipefail
elf=$1 repo=$2 role=$3
shift 3
ldd "$elf" | awk "\$2 == \"=>\" { print \$3 }" | while IFS= read -r so; do
    so=$(realpath -e -- "$so")
    for dir in "$@"; do
        if [ "${so%/*}" = "$repo/$dir" ]; then
            printf "LIB %s %s\n" "$(sha256sum -- "$so" | cut -d" " -f1)" "$so"
            continue 2
        fi
    done
    if [[ "$role" = storage && "$so" == "$repo/build/lib/libspdk_nvmf.so."* ]]; then
        printf "LIB %s %s\n" "$(sha256sum -- "$so" | cut -d" " -f1)" "$so"
    fi
    if [[ ( "$role" = metadata_daemon || "$role" = compute || "$role" = mkfs ) && "$so" == "$repo/build/lib/libspdk_blobfs.so."* ]]; then
        printf "LIB %s %s\n" "$(sha256sum -- "$so" | cut -d" " -f1)" "$so"
    fi
done | sort -u'

first_party_lib_digests_command() {
    local role=$1 path=$2
    printf 'export LD_LIBRARY_PATH=%q${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}; bash -c %q xz-libs %q %q %q' \
        "$SPDK_RUNTIME_LIBRARY_PATH" "$first_party_lib_digests_script" "$path" "$SPDK_X_DIR" "$role"
    printf ' %q' "${first_party_lib_dirs[@]}"
}

remote_digest_and_ldd() {
    local role=$1
    local node=$2
    local path=$3
    local expected_digest=$4
    local expected_libs=$5
    local output digest q_path q_ldpath libs

    # This read-only check uses fixed absolute paths for each role.
    # shellcheck disable=SC2029
    printf -v q_path '%q' "$path"
    printf -v q_ldpath '%q' "$SPDK_RUNTIME_LIBRARY_PATH"
    output=$(ssh "node${node}" "set -eu; export LD_LIBRARY_PATH=${q_ldpath}\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH}; test -x ${q_path}; sha256sum ${q_path}; ldd ${q_path}; $(first_party_lib_digests_command "$role" "$path")" 2>&1) || {
        echo "error: ${role} node${node} executable/ldd check failed: ${path}" >&2
        printf '%s\n' "$output" >&2
        return 1
    }
    if grep -q 'not found' <<<"$output"; then
        echo "error: ${role} node${node} has a missing shared library: ${path}" >&2
        printf '%s\n' "$output" >&2
        return 1
    fi
    digest=$(awk 'NR == 1 {print $1}' <<<"$output")
    if [ "$digest" != "$expected_digest" ]; then
        echo "error: ${role} digest mismatch on node${node}: expected ${expected_digest}, got ${digest}" >&2
        return 1
    fi
    libs=$(grep '^LIB ' <<<"$output" || true)
    if [ "$libs" != "$expected_libs" ]; then
        echo "error: ${role} node${node} first-party shared libraries differ from the controller (${path})" >&2
        diff <(printf '%s\n' "$expected_libs") <(printf '%s\n' "$libs") >&2 || true
        return 1
    fi
    printf 'binary role=%s node=node%s sha256=%s path=%s\n' "$role" "$node" "$digest" "$path"
    if [ -n "$libs" ]; then
        awk -v role="$role" -v node="node${node}" \
            '{ printf "lib role=%s node=%s sha256=%s path=%s\n", role, node, $2, $3 }' <<<"$libs"
    fi
}

remote_file_digest() {
    local role=$1
    local node=$2
    local path=$3
    local expected_digest=$4
    local digest q_path
    # path is selected from the validated cluster profile, never user input.
    # shellcheck disable=SC2029
    printf -v q_path '%q' "$path"
    digest=$(ssh "node${node}" "test -f ${q_path} && sha256sum ${q_path}" | awk 'NR == 1 {print $1}') || {
        echo "error: ${role} config digest failed on node${node}: ${path}" >&2
        return 1
    }
    if [ "$digest" != "$expected_digest" ]; then
        echo "error: ${role} config mismatch on node${node}: expected ${expected_digest}, got ${digest} (${path})" >&2
        return 1
    fi
    printf 'config role=%s node=node%s sha256=%s path=%s\n' "$role" "$node" "$digest" "$path"
}

verify_role_binary() {
    local role=$1
    local path=$2
    shift 2
    local expected_digest expected_libs expected_nvmf node
    if [ ! -x "$path" ]; then
        echo "error: controller reference executable is missing: ${path}" >&2
        return 1
    fi
    expected_digest=$(sha256sum "$path" | awk '{print $1}')
    expected_libs=$(bash -c "$(first_party_lib_digests_command "$role" "$path")") || {
        echo "error: cannot resolve controller first-party libraries for ${path}" >&2
        return 1
    }
    if [ "$role" = storage ]; then
        expected_nvmf=$(realpath -e -- "${SPDK_X_DIR}/build/lib/libspdk_nvmf.so") || return 1
        if ! grep -Fq " $expected_nvmf" <<<"$expected_libs"; then
            echo "error: controller storage target does not resolve the workspace libspdk_nvmf" >&2
            return 1
        fi
    fi
    if [[ "$role" = metadata_daemon || "$role" = mkfs ]]; then
        local expected_blobfs
        expected_blobfs=$(realpath -e -- "${SPDK_X_DIR}/build/lib/libspdk_blobfs.so") || return 1
        if ! grep -Fq " $expected_blobfs" <<<"$expected_libs"; then
            echo "error: controller ${role} does not resolve the workspace libspdk_blobfs" >&2
            return 1
        fi
    fi
    local -a checks=()
    for node in "$@"; do
        remote_digest_and_ldd "$role" "$node" "$path" "$expected_digest" "$expected_libs" &
        checks+=($!)
    done
    xz_wait_pids "" "${checks[@]}"
}

verify_role_config() {
    local role=$1
    local path=$2
    shift 2
    local expected_digest node
    if [ ! -f "$path" ]; then
        echo "error: controller reference config is missing: ${path}" >&2
        return 1
    fi
    expected_digest=$(sha256sum "$path" | awk '{print $1}')
    for node in "$@"; do
        remote_file_digest "$role" "$node" "$path" "$expected_digest"
    done
}

verify_binaries_and_configs() {
    local compute_nodes=() storage_nodes=() binary
    local pids=() labels=()
    mapfile -t compute_nodes < <(xz_unique_nodes "${compute_node_list[@]}" "${standby_compute_node_list[@]}")
    mapfile -t storage_nodes < <(xz_unique_nodes "${storage_node_list[@]}")

    # Each role check is read-only and independent. Run them concurrently, but
    # retain a single all-or-nothing barrier before returning success.
    verify_role_binary compute "${SPDK_X_DIR}/YCSB-cpp/build/ycsb" "${compute_nodes[@]}" &
    pids+=($!); labels+=(compute-binary)
    local binaries=(eLSM_daemon cluster_ctl) dir
    if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then
        binaries+=(elsm_inspect)
        verify_role_config zk_hook "${SPDK_X_DIR}/correctness_check/zk_hook/zk_wal_hook.jar" "${zk_node_list[@]}" &
        pids+=($!); labels+=(zk-hook-jar)
    fi
    for binary in "${binaries[@]}"; do
        dir=build
        if [[ $binary == eLSM_daemon ]]; then
            dir=$_xz_daemon_dir
        fi
        verify_role_binary compute "${SPDK_X_DIR}/build/leveldb_new/$dir/$binary" "${compute_nodes[@]}" &
        pids+=($!); labels+=("$binary")
    done
    verify_role_binary metadata_daemon "${SPDK_X_DIR}/build/leveldb_new/$_xz_daemon_dir/metadata_daemon" "${compute_nodes[@]}" &
    pids+=($!); labels+=(metadata-daemon-binary)
    verify_role_binary storage "${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target" "${storage_nodes[@]}" &
    pids+=($!); labels+=(storage-binary)
    verify_role_binary mkfs "${SPDK_X_DIR}/test/blobfs/mkfs/mkfs" "$main_node_id" &
    pids+=($!); labels+=(mkfs-binary)
    verify_role_config compute "${all_node_config_file}" "${compute_nodes[@]}" &
    pids+=($!); labels+=(compute-config)
    local i
    for i in "${!storage_node_list[@]}"; do
        verify_role_config storage "${storage_node_config_file_list[$i]}" "${storage_node_list[$i]}" &
        pids+=($!); labels+=("storage-config-node${storage_node_list[$i]}")
    done
    verification_failed() {
        echo "error: ${labels[$1]} verification failed" >&2
    }
    xz_wait_pids verification_failed "${pids[@]}"
}

case "${1:-}" in
    processes)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        run_process_report
        ;;
    stopped-compute)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        mapfile -t nodes < <(xz_unique_nodes "${compute_node_list[@]}")
        verify_process_absent_in_all_node "${#nodes[@]}" "${nodes[@]}" ycsb eLSM_daemon metadata_daemon
        ;;
    stopped-db)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        require_compute_stopped ycsb eLSM_daemon
        ;;
    reopen-services)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        live_storage=("${storage_node_list[@]}")
        if [ -n "${ELSMTREE_LIVE_STORAGE_NODE_IDS:-}" ]; then
            read -r -a live_storage <<<"${ELSMTREE_LIVE_STORAGE_NODE_IDS}"
        elif [ -x "${SPDK_X_DIR}/build/leveldb_new/build/elsm_inspect" ]; then
            if topo_out=$("${SPDK_X_DIR}/build/leveldb_new/build/elsm_inspect" topology --zk "${zk_server}" --copy-cnt "$((copy_cnt + 1))" 2>/dev/null); then
                mapfile -t resolved_storage < <(python3 - "$base_ip" "${storage_node_list[*]}" "$topo_out" <<'PY'
import sys
base_ip, defaults, topo = sys.argv[1], sys.argv[2].split(), sys.argv[3]
slots = {i: int(n) for i, n in enumerate(defaults)}
for line in topo.splitlines():
    if not line.startswith("SLOT_REPLACE "):
        continue
    kv = dict(tok.split("=", 1) for tok in line.split()[1:] if "=" in tok)
    slot = int(kv.get("slot", "-1"))
    members = kv.get("members", "")
    for item in members.split(","):
        if ":" in item:
            ip = item.split(":", 1)[1]
            if ip.startswith(base_ip):
                slots[slot] = int(ip[len(base_ip):]) - 1
for i in sorted(slots):
    print(slots[i])
PY
                )
                if (( ${#resolved_storage[@]} == ${#storage_node_list[@]} )); then
                    live_storage=("${resolved_storage[@]}")
                fi
            fi
        fi
        live_proxies=("${compute_node_list[@]}")
        if [ -n "${ELSMTREE_LIVE_PROXY_NODE_IDS:-}" ]; then
            read -r -a live_proxies <<<"${ELSMTREE_LIVE_PROXY_NODE_IDS}"
        fi
        verify_process_running_in_all_node "${#live_storage[@]}" "${live_storage[@]}" target &
        storage_check=$!
        verify_process_running_in_all_node "${#live_proxies[@]}" "${live_proxies[@]}" metadata_daemon &
        proxy_check=$!
        verify_zookeeper_running &
        zk_check=$!
        reopen_service_failed() { echo "error: a required reopen service is unavailable" >&2; }
        xz_wait_pids reopen_service_failed "$storage_check" "$proxy_check" "$zk_check"
        ;;
    stopped-all)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        require_all_stopped
        ;;
    binaries)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        verify_binaries_and_configs
        ;;
    topology)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        verify_topology
        ;;
    preflight)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        verify_topology
        require_all_stopped
        verify_binaries_and_configs
        ;;
    -h|--help)
        usage
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
