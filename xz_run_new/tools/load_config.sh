#!/usr/bin/bash
# shellcheck disable=SC2034,SC2154 # Exports are consumed by callers; profile variables are loaded dynamically.

# Load, validate, and derive the complete experiment configuration. This file
# contains execution logic; user-editable values belong only in config.sh.
if [ "${XZ_EXPERIMENT_CONFIG_LOADED:-0}" = 1 ]; then
  return 0 2>/dev/null || exit 0
fi

_xz_tools_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
SPDK_X_DIR="$(cd -- "${_xz_tools_dir}/../.." && pwd -P)"
CODE_SET="$(dirname -- "$SPDK_X_DIR")"
# mkfs is an in-tree SPDK shared app. ldd and a cwd-only exec need this path.
SPDK_RUNTIME_LIBRARY_PATH="${SPDK_X_DIR}/build/lib:${SPDK_X_DIR}/dpdk/build/lib"
if [ ! -f "${SPDK_X_DIR}/xz_run_new/tools/config.sh" ] ||
   [ ! -f "${SPDK_X_DIR}/leveldb_new/leveldb/CMakeLists.txt" ]; then
  echo "error: cannot identify eLSMTree repository root: ${SPDK_X_DIR}" >&2
  exit 1
fi

# scripts/configure_and_build.fish points ccache at the in-repo cache, but that
# export dies with the fish process. Without this the bash entry points fall back
# to ~/.cache/ccache and keep a second, partial copy of the same objects, so
# neither cache is ever fully warm.
export CCACHE_DIR="${SPDK_X_DIR}/.ccache_files"
# shellcheck source=xz_run_new/tools/config.sh
source "${_xz_tools_dir}/config.sh"

rebuild_code="${ELSMTREE_REBUILD_CODE:-$rebuild_code}"
build_type="${ELSMTREE_BUILD_TYPE:-$build_type}"

case "$cluster_profile" in
  /*) ;;
  *) cluster_profile="${SPDK_X_DIR}/${cluster_profile}" ;;
esac
case "$keyspace_example_file" in
  /*) ;;
  *) keyspace_example_file="${SPDK_X_DIR}/${keyspace_example_file}" ;;
esac

if [ "$rebuild_code" != 0 ] && [ "$rebuild_code" != 1 ] \
    && [ "$rebuild_code" != 2 ]; then
  echo "error: rebuild_code must be 0 (skip), 1 (full clean), or 2 (incremental)" >&2
  exit 1
fi
if [ "$build_type" != Debug ] && [ "$build_type" != Release ]; then
  echo "error: build_type must be Debug or Release" >&2
  exit 1
fi

XZ_SSH_CONTROL_DIR="/run/elsmtree-ssh-${UID}"
if [ -L "$XZ_SSH_CONTROL_DIR" ]; then
  echo "error: SSH control directory must not be a symlink: $XZ_SSH_CONTROL_DIR" >&2
  exit 1
fi
install -d -m 700 "$XZ_SSH_CONTROL_DIR" || exit 1

ssh() {
  command ssh \
    -o BatchMode=yes \
    -o StrictHostKeyChecking=accept-new \
    -o ControlMaster=auto \
    -o "ControlPath=${XZ_SSH_CONTROL_DIR}/%C" \
    -o ControlPersist=1h \
    -o ServerAliveInterval=30 \
    -o ServerAliveCountMax=3 \
    -o ConnectTimeout=10 \
    "$@"
}

# rsync launched locally cannot call the shell function, but it can reuse the
# same controller-side ControlMaster. This avoids a new SSH handshake for each deploy or
# artifact pull and materially reduces transient kex failures.
XZ_LOCAL_RSYNC_SSH="ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ControlMaster=auto -o ControlPath=${XZ_SSH_CONTROL_DIR}/%C -o ControlPersist=1h -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -o ConnectTimeout=10"

XZ_SSH_WRAPPER_LOADED=1

# Source-built Apache ZooKeeper (zookeeper_install.fish). Do not use the apt package.
# Prefix is zk_install/ so configure_and_build.fish's clean of build/ does not wipe it.
ZK_HOME=${SPDK_X_DIR}/zk_install
ZK_CFG=${SPDK_X_DIR}/zookeeper.cfg
ZK_DATA_DIR=${SPDK_X_DIR}/xz_run_new/tmp/zookeeper_data

xz_die() {
  echo "error: $*" >&2
  exit 1
}

_xz_private_listener=$(cat <<'REMOTE'
private_listener() {
    local bind=$1 port=$2 endpoints endpoint found=0
    endpoints=$(ss -H -ltn "sport = :$port") || return 2
    while read -r _ _ _ endpoint _; do
        [[ -n "$endpoint" ]] || continue
        case "$endpoint" in
            "$bind:$port"|"[::ffff:$bind]:$port") found=1 ;;
            *) echo "error: port $port is listening on unexpected address $endpoint" >&2; return 2 ;;
        esac
    done <<< "$endpoints"
    (( found ))
}
REMOTE
)

xz_require_file() {
  if [ ! -s "$1" ]; then
    xz_die "missing or empty file: $1"
  fi
}

xz_require_profile_json() {
  local json_path="$1"
  local resolved_json

  xz_require_file "$json_path"
  resolved_json="$(realpath -e -- "$json_path")" ||
    xz_die "cannot resolve profile JSON: $json_path"
  if [ "$(dirname -- "$resolved_json")" != "$cluster_profile" ]; then
    xz_die "profile JSON must be stored directly in $cluster_profile: $json_path"
  fi
}

xz_require_array() {
  local name="$1"
  if ! declare -p "$name" >/dev/null 2>&1; then
    xz_die "$name is not set"
  fi
}

xz_require_set() {
  local name="$1"
  if [ -z "${!name+x}" ]; then
    xz_die "$name is not set"
  fi
}

xz_require_nonempty() {
  local name
  for name in "$@"; do
    xz_require_set "$name"
    if [ -z "${!name}" ]; then
      xz_die "$name is empty"
    fi
  done
}

xz_unique_nodes() {
  local node
  local -A seen=()
  for node in "$@"; do
    [ -n "$node" ] || continue
    if [ -z "${seen[$node]+x}" ]; then
      printf '%s\n' "$node"
      seen[$node]=1
    fi
  done
}

xz_rsync_retry() {
  local label=$1 rc
  shift
  if rsync "$@"; then
    return 0
  else
    rc=$?
  fi
  echo "error: ${label} failed" >&2
  return "$rc"
}

xz_wait_pids() {
  local on_failure=$1 failure_index=0 pid failed=0
  shift
  for pid in "$@"; do
    if ! wait "$pid"; then
      failed=1
      if [ -n "$on_failure" ]; then
        "$on_failure" "$failure_index"
      fi
    fi
    failure_index=$((failure_index + 1))
  done
  return "$failed"
}

xz_csv_count() {
  local s="$1"
  if [ -z "$s" ]; then
    echo 0
    return
  fi
  local IFS=','
  local -a items
  read -r -a items <<< "$s"
  echo "${#items[@]}"
}

xz_expand_cpu_list() {
  local list=$1 token first last cpu
  local tokens=()
  IFS=',' read -r -a tokens <<<"$list"
  [ "${#tokens[@]}" -gt 0 ] || return 1
  for token in "${tokens[@]}"; do
    if [[ "$token" =~ ^[0-9]+$ ]]; then
      printf '%s\n' "$token"
    elif [[ "$token" =~ ^([0-9]+)-([0-9]+)$ ]]; then
      first=${BASH_REMATCH[1]}
      last=${BASH_REMATCH[2]}
      [ "$first" -le "$last" ] || return 1
      for ((cpu = first; cpu <= last; ++cpu)); do
        printf '%s\n' "$cpu"
      done
    else
      return 1
    fi
  done
}

xz_validate_cpu_list() {
  local name=$1 cpu expanded
  local cpus=()
  local -A seen=()
  if ! expanded=$(xz_expand_cpu_list "${!name}"); then
    xz_die "invalid CPU list ${name}=${!name}"
  fi
  mapfile -t cpus <<<"$expanded"
  [ "${#cpus[@]}" -gt 0 ] || xz_die "empty CPU list: ${name}"
  for cpu in "${cpus[@]}"; do
    [ -z "${seen[$cpu]+x}" ] || xz_die "duplicate CPU ${cpu} in ${name}"
    seen[$cpu]=1
  done
}

xz_cpu_lists_overlap() {
  local left=$1 right=$2 cpu overlap=1
  local -A seen=()
  while IFS= read -r cpu; do
    seen[$cpu]=1
  done < <(xz_expand_cpu_list "$left")
  while IFS= read -r cpu; do
    [ -z "${seen[$cpu]+x}" ] || overlap=0
  done < <(xz_expand_cpu_list "$right")
  return "$overlap"
}

xz_id_in_list() {
  local needle="$1"
  shift
  local x
  for x in "$@"; do
    if [ "$x" = "$needle" ]; then
      return 0
    fi
  done
  return 1
}

xz_storage_bdev_node_map() {
  local -n bdev_nodes=$1
  local i
  for i in "${!remote_ssd_name_list[@]}"; do
    bdev_nodes["${remote_ssd_name_list[$i]}"]=${storage_node_list[$i]}
  done
}

xz_normalize_pci_bdf() {
  local s
  s=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')
  if [[ "$s" =~ ^[0-9a-f]{2}:[0-9a-f]{2}\.[0-9a-f]+$ ]]; then
    s="0000:${s}"
  fi
  printf '%s\n' "$s"
}

xz_node_nvme_bdf() {
  xz_normalize_pci_bdf "${nvme_pcie_traddr_by_node[$1]:-$nvme_pcie_traddr}"
}

xz_validate_profile_jsons() {
  local i nid
  local -a nodes=()
  for i in "${!storage_node_list[@]}"; do
    nid=${storage_node_list[$i]}
    nodes+=("$nid" "${base_ip}$((nid + 1))" "${remote_ssd_name_list[$i]}"
      "${storage_node_config_file_list[$i]}" "$(xz_node_nvme_bdf "$nid")")
  done
  python3 - "$all_node_config_file" "${nodes[@]}" <<'PY_JSON'
import json
import re
import sys


def load_items(path):
    with open(path, encoding="utf-8") as src:
        data = json.load(src)
    return [(item.get("method"), item.get("params") or {})
            for sub in data.get("subsystems", [])
            for item in sub.get("config") or []]


def has_transport(address, kind):
    return str(address.get("trtype", "")).lower() == kind


def rdma_ports(addresses, mode, expected, path):
    ports = [str(addr.get("trsvcid", "")).strip() for addr in addresses]
    found = [port for port in ports if port]
    if mode == "listener" and len(found) == 2 and set(found) == {"4420", "4421"}:
        return "4420 4421"
    if len(found) != expected:
        sys.exit(f"error: expected {expected} RDMA {mode} trsvcid entries in {path}, found {found}")
    if len(set(found)) != 1:
        sys.exit(f"error: RDMA {mode} trsvcid entries are inconsistent in {path}: {found}")
    port = found[0]
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        sys.exit(f"error: invalid RDMA trsvcid in {path}: {port}")
    return port


all_json, *args = sys.argv[1:]
controllers = [p for method, p in load_items(all_json)
               if method == "bdev_nvme_attach_controller" and has_transport(p, "rdma")]
storage_ports = ""
for offset in range(0, len(args), 5):
    node, ip, ssd_name, path, disk = args[offset:offset + 5]
    items = load_items(path)
    nqn = f"nqn.2016-06.io.spdk:cnode{node}"
    listeners = [(p, p.get("listen_address") or {}) for method, p in items
                 if method == "nvmf_subsystem_add_listener"]
    rdma = [(p, addr) for p, addr in listeners if has_transport(addr, "rdma")]
    if not rdma or not all(p.get("nqn") == nqn and addr.get("traddr") == ip for p, addr in rdma) or not any(
        p.get("nqn") == nqn and (p.get("namespace") or {}).get("bdev_name") == ssd_name
        for method, p in items if method == "nvmf_subsystem_add_ns"
    ):
        sys.exit(f"error: {path} does not describe node{node} ({ip}, {ssd_name}) in storage mode")
    if not any(p.get("name") == f"Node{node}" and p.get("traddr") == ip and p.get("subnqn") == nqn
               for p in controllers):
        sys.exit(f"error: {all_json} does not describe node{node} ({ip}, {ssd_name}) in all mode")

    bdfs = [(p.get("traddr") or "").strip() for method, p in items
            if method == "bdev_nvme_attach_controller" and has_transport(p, "pcie")]
    found = [bdf for bdf in bdfs if bdf]
    if len(found) != 1:
        sys.exit(f"error: expected exactly one PCIe bdev_nvme_attach_controller traddr in {path}, found {found}")
    bdf = re.sub(r"[ \t\r\n\f\v]", "", found[0].lower())
    if re.fullmatch(r"[0-9a-f]{2}:[0-9a-f]{2}\.[0-9a-f]+", bdf):
        bdf = "0000:" + bdf
    if bdf != disk:
        sys.exit(f"error: node{node} data disk is {disk} in hardware.sh, but {path} PCIe traddr is {bdf}")

    ports = rdma_ports((addr for _, addr in rdma), "listener", 1, path)
    if storage_ports and storage_ports != ports:
        sys.exit(f"error: storage JSON NVMf trsvcid mismatch: {storage_ports} vs {ports} ({path})")
    storage_ports = ports

if not storage_ports:
    sys.exit("error: nvmf_trsvcid is empty")
port = storage_ports.split(" ", 1)[0]
all_port = rdma_ports(controllers, "controller", len(args) // 5, all_json)
if port != all_port:
    sys.exit(f"error: NVMf trsvcid mismatch between storage JSON ({port}) and all.json ({all_port})")
print(port)
PY_JSON
}

if [ -z "$cluster_profile" ]; then
  xz_die "cluster_profile is empty"
fi
if [ ! -d "$cluster_profile" ]; then
  xz_die "cluster_profile is not a directory: $cluster_profile"
fi
cluster_profile="$(cd -- "$cluster_profile" && pwd -P)"

_xz_hardware_sh="$(dirname "$cluster_profile")/hardware.sh"
xz_require_file "$_xz_hardware_sh"
xz_require_file "$cluster_profile/cluster.sh"
declare -gA nvme_pcie_traddr_by_node=()
# shellcheck source=/dev/null
source "$_xz_hardware_sh"
unset blobfs_partition_count
# shellcheck source=/dev/null
standby_compute_node_list=()
source "$cluster_profile/cluster.sh"

if [ -n "${ELSMTREE_CLIENT_THREADS:-}" ]; then
  client_thread_cnt="$ELSMTREE_CLIENT_THREADS"
fi
if ! [[ "$client_thread_cnt" =~ ^[1-9][0-9]*$ ]]; then
  xz_die "client_thread_cnt must be a positive integer"
fi

if [ "${ELSMTREE_ALLOW_CUSTOM_YCSB:-}" = "1" ]; then
  ycsb_fieldcount="${YCSB_FIELDCOUNT:-$ycsb_fieldcount}"
  ycsb_fieldlength="${YCSB_FIELDLENGTH:-$ycsb_fieldlength}"
fi
for _xz_kv_name in ycsb_fieldcount ycsb_fieldlength; do
  if ! [[ "${!_xz_kv_name}" =~ ^[1-9][0-9]*$ ]]; then
    xz_die "${_xz_kv_name} must be a positive integer"
  fi
done

xz_require_nonempty nic_ifname nic_mtu hugemem_mb \
  numa_node nvme_pcie_traddr
for _xz_bdf in "$nvme_pcie_traddr" "${nvme_pcie_traddr_by_node[@]}"; do
  [[ "$(xz_normalize_pci_bdf "$_xz_bdf")" =~ ^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$ ]] ||
    xz_die "hardware.sh data disk is not a PCI BDF: ${_xz_bdf}"
done
xz_require_nonempty nvme_nsze nvme_ncap nvme_attach_controllers \
  nvme_lbads ib_device_name_list primary_compute_node_core_list \
  primary_compute_node_agent_leveldb_bg primary_compute_node_dispatch_apply_core \
  primary_compute_node_reactor_core_list primary_compute_node_app_core_list \
  primary_compute_node_ycsb_core_list secondary_compute_node_core_list \
  secondary_compute_node_agent_leveldb_bg secondary_compute_node_dispatch_apply_core \
  secondary_compute_node_reactor_core_list secondary_compute_node_app_core_list storage_node_reactor_core_list \
  storage_node_xz_rpc_reactor_core_list storage_node_app_core_list primary_compute_node_irq_core_list \
  secondary_compute_node_irq_core_list storage_node_irq_core_list metadata_daemon_reactor_core_list \
  metadata_daemon_app_core_list
for _xz_optional_cpu_list in \
  primary_compute_node_write_reply_core_list \
  secondary_compute_node_write_reply_core_list; do
  xz_require_set "$_xz_optional_cpu_list"
  if [ -n "${!_xz_optional_cpu_list}" ]; then
    xz_validate_cpu_list "$_xz_optional_cpu_list"
  fi
done
if [ "${#secondary_compute_node_list[@]}" -gt 0 ]; then
  xz_require_nonempty secondary_metadata_daemon_reactor_core_list secondary_metadata_daemon_app_core_list
fi

for _xz_cpu_list_name in \
  primary_compute_node_core_list \
  primary_compute_node_agent_leveldb_bg \
  primary_compute_node_dispatch_apply_core \
  primary_compute_node_reactor_core_list \
  primary_compute_node_app_core_list \
  primary_compute_node_ycsb_core_list \
  secondary_compute_node_core_list \
  secondary_compute_node_agent_leveldb_bg \
  secondary_compute_node_dispatch_apply_core \
  secondary_compute_node_reactor_core_list \
  secondary_compute_node_app_core_list \
  storage_node_reactor_core_list \
  storage_node_xz_rpc_reactor_core_list \
  storage_node_app_core_list \
  primary_compute_node_irq_core_list \
  secondary_compute_node_irq_core_list \
  storage_node_irq_core_list \
  metadata_daemon_reactor_core_list \
  metadata_daemon_app_core_list; do
  xz_validate_cpu_list "$_xz_cpu_list_name"
done
for _xz_optional_cpu_list in \
  primary_compute_node_write_reply_core_list \
  secondary_compute_node_write_reply_core_list; do
  xz_require_set "$_xz_optional_cpu_list"
  if [ -n "${!_xz_optional_cpu_list}" ]; then
    xz_validate_cpu_list "$_xz_optional_cpu_list"
  fi
done
if [ "${#secondary_compute_node_list[@]}" -gt 0 ]; then
  for _xz_cpu_list_name in \
    secondary_metadata_daemon_reactor_core_list \
    secondary_metadata_daemon_app_core_list; do
    xz_validate_cpu_list "$_xz_cpu_list_name"
  done
fi
_xz_metadata_daemon_reactor_cnt=0
while IFS= read -r _; do
  _xz_metadata_daemon_reactor_cnt=$((_xz_metadata_daemon_reactor_cnt + 1))
done < <(xz_expand_cpu_list "$metadata_daemon_reactor_core_list")
if [ "$_xz_metadata_daemon_reactor_cnt" -lt 1 ] || [ "$_xz_metadata_daemon_reactor_cnt" -gt 8 ]; then
  xz_die "metadata_daemon_reactor_core_list must expand to 1..8 cores"
fi
if xz_cpu_lists_overlap "$metadata_daemon_reactor_core_list" "$metadata_daemon_app_core_list"; then
  xz_die "metadata_daemon reactor overlaps metadata_daemon application cores"
fi
for _xz_optional_cpu_list in \
  primary_compute_node_write_reply_core_list \
  secondary_compute_node_write_reply_core_list; do
  xz_require_set "$_xz_optional_cpu_list"
  if [ -n "${!_xz_optional_cpu_list}" ]; then
    xz_validate_cpu_list "$_xz_optional_cpu_list"
  fi
done
if [ "${#secondary_compute_node_list[@]}" -gt 0 ]; then
  _xz_secondary_metadata_daemon_reactor_cnt=0
  while IFS= read -r _; do
    _xz_secondary_metadata_daemon_reactor_cnt=$((_xz_secondary_metadata_daemon_reactor_cnt + 1))
  done < <(xz_expand_cpu_list "$secondary_metadata_daemon_reactor_core_list")
  if [ "$_xz_secondary_metadata_daemon_reactor_cnt" -lt 1 ] || \
      [ "$_xz_secondary_metadata_daemon_reactor_cnt" -gt 8 ]; then
    xz_die "secondary_metadata_daemon_reactor_core_list must expand to 1..8 cores"
  fi
  if xz_cpu_lists_overlap "$secondary_metadata_daemon_reactor_core_list" \
      "$secondary_metadata_daemon_app_core_list"; then
    xz_die "secondary metadata_daemon reactor overlaps secondary metadata_daemon application cores"
  fi
fi

if ! xz_cpu_lists_overlap "$primary_compute_node_ycsb_core_list" \
    "$primary_compute_node_app_core_list"; then
  if xz_cpu_lists_overlap \
      "${metadata_daemon_reactor_core_list},${metadata_daemon_app_core_list}" \
      "$primary_compute_node_ycsb_core_list"; then
    xz_die "metadata_daemon cores overlap YCSB far-NUMA list"
  fi
fi

if xz_cpu_lists_overlap "$primary_compute_node_dispatch_apply_core" \
    "${primary_compute_node_core_list},${primary_compute_node_agent_leveldb_bg},${primary_compute_node_reactor_core_list},${primary_compute_node_irq_core_list}"; then
  xz_die "primary dispatch_apply core overlaps a primary busy/bg/IRQ core"
fi
if xz_cpu_lists_overlap "$primary_compute_node_app_core_list" \
    "${primary_compute_node_core_list},${primary_compute_node_agent_leveldb_bg},${primary_compute_node_dispatch_apply_core},${primary_compute_node_reactor_core_list},${primary_compute_node_irq_core_list}"; then
  xz_die "primary application cores overlap a primary busy/IRQ core"
fi
if xz_cpu_lists_overlap "$primary_compute_node_ycsb_core_list" \
    "${primary_compute_node_core_list},${primary_compute_node_agent_leveldb_bg},${primary_compute_node_dispatch_apply_core},${primary_compute_node_reactor_core_list},${primary_compute_node_irq_core_list}"; then
  xz_die "primary YCSB cores overlap a primary busy/IRQ core"
fi
if [ -n "$primary_compute_node_write_reply_core_list" ] && xz_cpu_lists_overlap "$primary_compute_node_write_reply_core_list" \
    "${primary_compute_node_core_list},${primary_compute_node_agent_leveldb_bg},${primary_compute_node_dispatch_apply_core},${primary_compute_node_reactor_core_list},${primary_compute_node_irq_core_list},${primary_compute_node_app_core_list},${primary_compute_node_ycsb_core_list}"; then
  xz_die "primary write_reply cores overlap another primary role"
fi
ycsb_numa_node="${ycsb_numa_node:-$numa_node}"
ycsb_membind_node="${ELSMTREE_YCSB_MEMBIND_NODE-$ycsb_numa_node}"
if ! [[ $ycsb_numa_node =~ ^(0|[1-9][0-9]*)$ && $ycsb_membind_node =~ ^(0|[1-9][0-9]*)$ ]]; then
  xz_die "ycsb_numa_node and ELSMTREE_YCSB_MEMBIND_NODE must be non-negative integers"
fi
if [[ $ycsb_membind_node != "$numa_node" && $ycsb_membind_node != "$ycsb_numa_node" ]]; then
  xz_die "ELSMTREE_YCSB_MEMBIND_NODE is outside the profile NUMA nodes"
fi
if [[ $ycsb_numa_node != "$numa_node" ]]; then
  if xz_cpu_lists_overlap "$primary_compute_node_ycsb_core_list" "$primary_compute_node_app_core_list"; then
    xz_die "far NUMA YCSB cores overlap primary application cores"
  fi
  MAIN_YCSB_NUMACTL_ARGS=(--cpunodebind="$ycsb_numa_node" --membind="$ycsb_membind_node")
else
  MAIN_YCSB_NUMACTL_ARGS=(--physcpubind="$primary_compute_node_ycsb_core_list" --membind="$ycsb_membind_node")
fi
standalone_client_ycsb_core_list="${standalone_client_ycsb_core_list:-$primary_compute_node_ycsb_core_list}"
standalone_client_irq_core_list="${standalone_client_irq_core_list:-$primary_compute_node_irq_core_list}"
xz_validate_cpu_list standalone_client_ycsb_core_list
xz_validate_cpu_list standalone_client_irq_core_list
if xz_cpu_lists_overlap "$standalone_client_ycsb_core_list" "$standalone_client_irq_core_list"; then
  xz_die "standalone client YCSB cores overlap standalone client IRQ cores"
fi
STANDALONE_YCSB_NUMACTL_ARGS=(--physcpubind="$standalone_client_ycsb_core_list" --membind="$ycsb_membind_node")
MAIN_COMPUTE_NUMACTL_ARGS=(
  --physcpubind="$primary_compute_node_app_core_list"
  --membind="$numa_node"
)
if xz_cpu_lists_overlap "$secondary_compute_node_dispatch_apply_core" \
    "${secondary_compute_node_core_list},${secondary_compute_node_agent_leveldb_bg},${secondary_compute_node_reactor_core_list},${secondary_compute_node_irq_core_list}"; then
  xz_die "secondary dispatch_apply core overlaps a secondary busy/bg/IRQ core"
fi
if xz_cpu_lists_overlap "$secondary_compute_node_app_core_list" \
    "${secondary_compute_node_core_list},${secondary_compute_node_agent_leveldb_bg},${secondary_compute_node_dispatch_apply_core},${secondary_compute_node_reactor_core_list},${secondary_compute_node_irq_core_list}"; then
  xz_die "secondary application cores overlap a secondary busy/IRQ core"
fi
if [ -n "$secondary_compute_node_write_reply_core_list" ] && xz_cpu_lists_overlap "$secondary_compute_node_write_reply_core_list" \
    "${secondary_compute_node_core_list},${secondary_compute_node_agent_leveldb_bg},${secondary_compute_node_dispatch_apply_core},${secondary_compute_node_reactor_core_list},${secondary_compute_node_irq_core_list},${secondary_compute_node_app_core_list}"; then
  xz_die "secondary write_reply cores overlap another secondary role"
fi
if xz_cpu_lists_overlap "$storage_node_app_core_list" \
    "${storage_node_reactor_core_list},${storage_node_xz_rpc_reactor_core_list},${storage_node_irq_core_list}"; then
  xz_die "storage application cores overlap a storage busy/IRQ core"
fi

xz_require_array cluster_node_list
xz_require_nonempty main_node_id
xz_require_array secondary_compute_node_list
xz_require_array replica_executor_node_list
xz_require_array replica_slot_owner_list
xz_require_nonempty db_rpc_server_thread_cnt replica_copy_max_inflight replica_mem_max_inflight_rpcs \
  replica_mem_max_inflight_bytes
for _xz_budget in db_rpc_server_thread_cnt replica_copy_max_inflight replica_mem_max_inflight_rpcs replica_mem_max_inflight_bytes; do
  if ! [[ "${!_xz_budget}" =~ ^[1-9][0-9]*$ ]]; then
    xz_die "${_xz_budget} must be a positive integer"
  fi
done
for _xz_optional_cpu in primary_foreground_spdk_io_cores primary_replica_spdk_io_cores secondary_foreground_spdk_io_cores secondary_replica_spdk_io_cores; do
  xz_require_set "$_xz_optional_cpu"
done
xz_require_array storage_node_list
xz_require_array remote_ssd_name_list
xz_require_array storage_node_config_file_list
xz_require_nonempty storage_names_for_each_copy all_node_config_file primary_compute_node_sub_compaction_worker_core_list \
  base_ip cluster_node_count db_log_path \
  replication_batch_size large_binary_file_size_threshold
xz_require_set client_node_rpc_port_list

if ! [[ "$nic_mtu" =~ ^[1-9][0-9]*$ ]] || [ "$nic_mtu" -gt 65535 ]; then
  xz_die "nic_mtu must be an integer in [1, 65535]"
fi

if [ "${#storage_node_list[@]}" -lt 1 ]; then
  xz_die "storage_node_list is empty"
fi

if ! [[ "$cluster_node_count" =~ ^[1-9][0-9]*$ ]]; then
  xz_die "cluster_node_count must be a positive integer"
fi
if [ "$cluster_node_count" -gt 254 ]; then
  xz_die "cluster_node_count must not exceed 254 for the configured IPv4 scheme"
fi
case "$base_ip" in
  10.*|192.168.*|172.1[6-9].*|172.2[0-9].*|172.3[01].*) ;;
  *) xz_die "base_ip must be an RFC1918 private-network prefix: ${base_ip}" ;;
esac
if ! [[ "$main_node_id" =~ ^[0-9]+$ ]] ||
   [ "$main_node_id" -ge "$cluster_node_count" ]; then
  xz_die "main_node_id must be in [0, $((cluster_node_count - 1))]"
fi
for nid in "${cluster_node_list[@]}" "${secondary_compute_node_list[@]}" \
           "${storage_node_list[@]}" \
           "${!nvme_pcie_traddr_by_node[@]}"; do
  if ! [[ "$nid" =~ ^[0-9]+$ ]] || [ "$nid" -ge "$cluster_node_count" ]; then
    xz_die "physical node id must be in [0, $((cluster_node_count - 1))]: ${nid}"
  fi
done

compute_node_list=("$main_node_id" "${secondary_compute_node_list[@]}")
# Cold physical hosts stay outside the active orchestration and proxy lists.
xz_require_array standby_compute_node_list
declare -A standby_seen=()
for nid in "${standby_compute_node_list[@]}"; do
  if ! [[ "$nid" =~ ^(0|[1-9][0-9]*)$ ]] || [ "$nid" -ge "$cluster_node_count" ]; then
    xz_die "invalid standby compute node id: ${nid}"
  fi
  if [[ -n "${standby_seen[$nid]:-}" ]] ||
     xz_id_in_list "$nid" "${compute_node_list[@]}" "${storage_node_list[@]}" \
       "${replica_executor_node_list[@]}" "${replica_slot_owner_list[@]}"; then
    xz_die "duplicate or active standby compute node: ${nid}"
  fi
  standby_seen[$nid]=1
done
secondary_which_client=()
for ((i = 0; i < ${#secondary_compute_node_list[@]}; ++i)); do
  secondary_which_client+=("$i")
done

compute_node_cnt=${#compute_node_list[@]}
client_cnt=${#secondary_compute_node_list[@]}
copy_cnt=${#replica_slot_owner_list[@]}
main_node_ip="${base_ip}$((main_node_id + 1))"
main_node_host="node${main_node_id}"
zk_port=2181
if [[ -n "${ELSMTREE_ZK_NODES:-}" ]]; then
  _xz_zk_raw="${ELSMTREE_ZK_NODES//,/ }"
  read -r -a zk_node_list <<<"$_xz_zk_raw"
  unset _xz_zk_raw
elif ! declare -p zk_node_list >/dev/null 2>&1; then
  if [ "$compute_node_cnt" -ge 3 ]; then
    zk_node_list=("${compute_node_list[0]}" "${compute_node_list[1]}" "${compute_node_list[2]}")
  else
    zk_node_list=("$main_node_id")
  fi
fi
xz_require_array zk_node_list
if [ "${#zk_node_list[@]}" -eq 0 ]; then
  xz_die "zk_node_list must not be empty"
fi
declare -A _xz_zk_seen=()
zk_host_list=()
_xz_zk_endpoints=()
for nid in "${zk_node_list[@]}"; do
  if ! [[ "$nid" =~ ^(0|[1-9][0-9]*)$ ]] || ! xz_id_in_list "$nid" "${cluster_node_list[@]}"; then
    xz_die "invalid ZooKeeper node id (must belong to cluster_node_list): ${nid}"
  fi
  if [[ -n "${_xz_zk_seen[$nid]:-}" ]]; then
    xz_die "duplicate ZooKeeper node id: ${nid}"
  fi
  _xz_zk_seen[$nid]=1
  zk_host_list+=("node${nid}")
  _xz_zk_endpoints+=("${base_ip}$((nid + 1)):${zk_port}")
done
zk_server=$(IFS=,; printf '%s' "${_xz_zk_endpoints[*]}")
unset _xz_zk_seen _xz_zk_endpoints
cluster_ip_prefix="$base_ip"

if ! [[ "${blobfs_partition_count:-}" =~ ^[1-9][0-9]*$ ]] ||
    [ "${#blobfs_partition_count}" -gt 10 ] ||
    [ "$blobfs_partition_count" -gt 2147483647 ]; then
  xz_die "blobfs_partition_count must be a positive decimal integer in cluster.sh: ${blobfs_partition_count:-<missing or empty>}"
fi
if [ "$blobfs_partition_count" -lt "$compute_node_cnt" ]; then
  xz_die "blobfs_partition_count ${blobfs_partition_count} must be >= compute node count ${compute_node_cnt}"
fi
if ! [[ "$nvme_ncap" =~ ^[1-9][0-9]*$ ]] || ! [[ "$nvme_lbads" =~ ^[0-9]+$ ]] || \
    [ "$nvme_lbads" -gt 16 ]; then
  xz_die "blobfs_partition_count requires numeric nvme_ncap and nvme_lbads in hardware.sh"
fi
_xz_blobfs_total_bytes=$((nvme_ncap * (1 << nvme_lbads)))
_xz_blobfs_cluster_bytes=$((1024 * 1024))
if [ "$blobfs_partition_count" -gt $((_xz_blobfs_total_bytes / _xz_blobfs_cluster_bytes)) ]; then
  xz_die "blobfs_partition_count ${blobfs_partition_count} leaves zero-size aligned subvolumes"
fi
export blobfs_partition_count

controller_node_id=-1
_xz_controller_host=$(hostname -s 2>/dev/null || true)
if [[ "$_xz_controller_host" =~ ^node([0-9]+)$ ]]; then
  controller_node_id=${BASH_REMATCH[1]}
  if [ "$controller_node_id" -ge "$cluster_node_count" ]; then
    xz_die "controller hostname ${_xz_controller_host} is outside configured node range"
  fi
fi

secondary_compute_node_sub_compaction_worker_core_list="$primary_compute_node_sub_compaction_worker_core_list"

CLIENT_NODE_RPC_PORT_LIST="$client_node_rpc_port_list"

CLIENT_NODE_RPC_IP_LIST=""
for ((i = 0; i < ${#secondary_compute_node_list[@]}; i++)); do
  nid="${secondary_compute_node_list[$i]}"
  ip="${base_ip}$((nid + 1))"
  if [ -z "$CLIENT_NODE_RPC_IP_LIST" ]; then
    CLIENT_NODE_RPC_IP_LIST="$ip"
  else
    CLIENT_NODE_RPC_IP_LIST="${CLIENT_NODE_RPC_IP_LIST},${ip}"
  fi
done

export CLIENT_NODE_RPC_PORT_LIST="$CLIENT_NODE_RPC_PORT_LIST"
export CLIENT_NODE_RPC_IP_LIST="$CLIENT_NODE_RPC_IP_LIST"

if [ "${#remote_ssd_name_list[@]}" -ne "${#storage_node_list[@]}" ] ||
  [ "${#storage_node_config_file_list[@]}" -ne "${#storage_node_list[@]}" ]; then
  xz_die "remote_ssd_name_list (${#remote_ssd_name_list[@]}), storage_node_list (${#storage_node_list[@]}), storage_node_config_file_list (${#storage_node_config_file_list[@]}) lengths must match"
fi
_xz_client_port_cnt=$(xz_csv_count "$client_node_rpc_port_list")
if [ "$_xz_client_port_cnt" -ne "$client_cnt" ]; then
  xz_die "client_node_rpc_port_list has ${_xz_client_port_cnt} ports, expected ${client_cnt}"
fi

declare -A _xz_role_seen=()
for nid in "${compute_node_list[@]}"; do
  [ -z "${_xz_role_seen[compute:$nid]+x}" ] || xz_die "duplicate compute node id: ${nid}"
  _xz_role_seen[compute:$nid]=1
done
for nid in "${storage_node_list[@]}"; do
  [ -z "${_xz_role_seen[storage:$nid]+x}" ] || xz_die "duplicate storage node id: ${nid}"
  _xz_role_seen[storage:$nid]=1
done
declare -A _xz_cluster_seen=()
for nid in "${cluster_node_list[@]}"; do
  if [ -n "${_xz_cluster_seen[$nid]+x}" ]; then
    xz_die "cluster_node_list contains duplicate node id: ${nid}"
  fi
  _xz_cluster_seen[$nid]=1
done
for nid in "${storage_node_list[@]}"; do
  xz_id_in_list "$nid" "${compute_node_list[@]}" && xz_die "node${nid} cannot be both compute and storage"
done
for nid in "${compute_node_list[@]}" "${storage_node_list[@]}"; do
  xz_id_in_list "$nid" "${cluster_node_list[@]}" || xz_die "role node${nid} is missing from cluster_node_list"
done
for nid in "${cluster_node_list[@]}"; do
  xz_id_in_list "$nid" "${compute_node_list[@]}" || xz_id_in_list "$nid" "${storage_node_list[@]}" || xz_die "cluster node${nid} has no compute or storage role"
done
for nid in "${replica_executor_node_list[@]}"; do
  if ! [[ "$nid" =~ ^[0-9]+$ ]] || [ "$nid" -ge "$cluster_node_count" ] ||
     ! xz_id_in_list "$nid" "${compute_node_list[@]}"; then
    xz_die "replica_executor_node_list id ${nid} must be a compute node in range"
  fi
done
declare -A _xz_executor_seen=()
for nid in "${replica_executor_node_list[@]}"; do
  [ -z "${_xz_executor_seen[$nid]+x}" ] || xz_die "duplicate replica executor node id: ${nid}"
  _xz_executor_seen[$nid]=1
done
if [ "$compute_node_cnt" -le 2 ] && [ "$copy_cnt" -ne 0 ] && [ "$copy_cnt" -ne 2 ]; then
  xz_die "compute_node_cnt ${compute_node_cnt} requires copy_cnt=0 or 2"
fi
if [ "$copy_cnt" -gt 0 ]; then
  [ "${#replica_executor_node_list[@]}" -gt 0 ] || xz_die "replica_executor_node_list is empty"
  for nid in "${replica_slot_owner_list[@]}"; do
    xz_id_in_list "$nid" "${compute_node_list[@]}" || xz_die "replica slot owner ${nid} is not a compute node"
    xz_id_in_list "$nid" "${replica_executor_node_list[@]}" || xz_die "replica slot owner ${nid} is not a replica executor"
  done
  if [ "$compute_node_cnt" -ge "$copy_cnt" ]; then
    declare -A _xz_owner_seen=()
    for nid in "${replica_slot_owner_list[@]}"; do
      [ -z "${_xz_owner_seen[$nid]+x}" ] || xz_die "replica slot owners must be distinct when compute_node_cnt >= copy_cnt"
      _xz_owner_seen[$nid]=1
    done
  fi
fi

# Optional SPDK I/O core partitions must stay inside the role's NVMf cores.
for _xz_role in primary secondary; do
  for _xz_kind in foreground replica; do
    _xz_name="${_xz_role}_${_xz_kind}_spdk_io_cores"
    _xz_parent="${_xz_role}_compute_node_core_list"
    [ -n "${!_xz_name}" ] || continue
    xz_validate_cpu_list "$_xz_name"
    while IFS= read -r _xz_cpu; do
      if ! xz_cpu_lists_overlap "$_xz_cpu" "${!_xz_parent}"; then
        xz_die "${_xz_name} core ${_xz_cpu} is outside ${_xz_parent}"
      fi
    done < <(xz_expand_cpu_list "${!_xz_name}")
  done
done

REPLICA_EXECUTOR_NODE_IDS=$(IFS=,; printf '%s' "${replica_executor_node_list[*]}")
REPLICA_SLOT_OWNER_NODE_IDS=$(IFS=,; printf '%s' "${replica_slot_owner_list[*]}")
MAIN_OWNED_REPLICA_SLOTS=""
SECONDARY_OWNED_REPLICA_SLOTS=()
for ((i = 0; i < copy_cnt; ++i)); do
  if [ "${replica_slot_owner_list[$i]}" = "$main_node_id" ]; then
    [ -z "$MAIN_OWNED_REPLICA_SLOTS" ] || MAIN_OWNED_REPLICA_SLOTS+=","
    MAIN_OWNED_REPLICA_SLOTS+="$((i + 1))"
  fi
done
for ((i = 0; i < client_cnt; ++i)); do
  _xz_slots=""
  for ((j = 0; j < copy_cnt; ++j)); do
    if [ "${replica_slot_owner_list[$j]}" = "${secondary_compute_node_list[$i]}" ]; then
      [ -z "$_xz_slots" ] || _xz_slots+=","
      _xz_slots+="$((j + 1))"
    fi
  done
  SECONDARY_OWNED_REPLICA_SLOTS+=("$_xz_slots")
done
export REPLICA_EXECUTOR_NODE_IDS REPLICA_SLOT_OWNER_NODE_IDS MAIN_OWNED_REPLICA_SLOTS

metadata_daemon_grpc_port=3889

_xz_primary_busy_app="${primary_compute_node_core_list},${primary_compute_node_agent_leveldb_bg},${primary_compute_node_dispatch_apply_core}${primary_compute_node_write_reply_core_list:+,$primary_compute_node_write_reply_core_list},${primary_compute_node_reactor_core_list},${primary_compute_node_app_core_list},${primary_compute_node_ycsb_core_list},${primary_compute_node_irq_core_list}"
if [ -n "${primary_compute_node_main_edit_apply_core:-}" ]; then
  if ! [[ $primary_compute_node_main_edit_apply_core =~ ^(0|[1-9][0-9]{0,3})$ ]] ||
     (( primary_compute_node_main_edit_apply_core >= 1024 )); then
    xz_die "invalid primary_compute_node_main_edit_apply_core=$primary_compute_node_main_edit_apply_core"
  fi
  if xz_cpu_lists_overlap "$primary_compute_node_main_edit_apply_core" \
      "$_xz_primary_busy_app,$metadata_daemon_reactor_core_list,$metadata_daemon_app_core_list"; then
    xz_die "main_edit_apply core overlaps a primary or metadata_daemon core"
  fi
fi
_xz_secondary_busy_app="${secondary_compute_node_core_list},${secondary_compute_node_agent_leveldb_bg},${secondary_compute_node_dispatch_apply_core}${secondary_compute_node_write_reply_core_list:+,$secondary_compute_node_write_reply_core_list},${secondary_compute_node_reactor_core_list},${secondary_compute_node_app_core_list},${secondary_compute_node_irq_core_list}"
for _xz_nid in "${compute_node_list[@]}"; do
  if [ "$_xz_nid" = "$main_node_id" ]; then
    _xz_proxy_cores="${metadata_daemon_reactor_core_list},${metadata_daemon_app_core_list}"
    _xz_other="$_xz_primary_busy_app"
  else
    _xz_proxy_cores="${secondary_metadata_daemon_reactor_core_list},${secondary_metadata_daemon_app_core_list}"
    _xz_other="$_xz_secondary_busy_app"
  fi
  if xz_cpu_lists_overlap "$_xz_proxy_cores" "$_xz_other"; then
    xz_die "metadata_daemon cores overlap other roles on node${_xz_nid}"
  fi
done

storage_node_ip_map=""
for ((i = 0; i < ${#remote_ssd_name_list[@]}; i++)); do
  name="${remote_ssd_name_list[$i]}"
  nid="${storage_node_list[$i]}"
  ip="${base_ip}$((nid + 1))"
  if [ -z "$storage_node_ip_map" ]; then
    storage_node_ip_map="${name}:${ip}"
  else
    storage_node_ip_map="${storage_node_ip_map},${name}:${ip}"
  fi
done

IFS=';' read -r -a _xz_storage_groups <<< "$storage_names_for_each_copy"
_xz_expected_groups=$((copy_cnt + 1))
if [ "${#_xz_storage_groups[@]}" -ne "$_xz_expected_groups" ]; then
  xz_die "storage_names_for_each_copy has ${#_xz_storage_groups[@]} groups, expected ${_xz_expected_groups} (copy_cnt+1)"
fi
for _xz_group in "${_xz_storage_groups[@]}"; do
  IFS=',' read -r -a _xz_names <<< "$_xz_group"
  for _xz_name in "${_xz_names[@]}"; do
    _xz_found=0
    for _xz_ssd in "${remote_ssd_name_list[@]}"; do
      if [ "$_xz_name" = "$_xz_ssd" ]; then
        _xz_found=1
        break
      fi
    done
    if [ "$_xz_found" -eq 0 ]; then
      xz_die "storage name '${_xz_name}' is not in remote_ssd_name_list"
    fi
  done
done

declare -A _xz_blobfs_pool_member_seen=()
for _xz_group in "${_xz_storage_groups[@]}"; do
  IFS=',' read -r -a _xz_names <<< "$_xz_group"
  for _xz_name in "${_xz_names[@]}"; do
    if [ -n "${_xz_blobfs_pool_member_seen[$_xz_name]+x}" ]; then
      xz_die "storage name '${_xz_name}' appears in more than one BlobFS pool"
    fi
    _xz_blobfs_pool_member_seen[$_xz_name]=1
  done
done
for _xz_name in "${remote_ssd_name_list[@]}"; do
  if [ -z "${_xz_blobfs_pool_member_seen[$_xz_name]+x}" ]; then
    xz_die "storage name '${_xz_name}' is missing from storage_names_for_each_copy"
  fi
done

xz_require_file "$keyspace_example_file"
xz_require_profile_json "$all_node_config_file"
for _xz_json in "${storage_node_config_file_list[@]}"; do
  xz_require_profile_json "$_xz_json"
done

if ! command -v python3 >/dev/null 2>&1; then
  xz_die "python3 is required to read storage profile JSON"
fi
nvmf_trsvcid=$(xz_validate_profile_jsons) || xz_die "storage profile JSON validation failed"

CLUSTER_RUNTIME_P_ARR=()
CLUSTER_RUNTIME_P_ARGS=""
CLUSTER_RUNTIME_P_ARR_STORAGE=()
CLUSTER_RUNTIME_P_ARGS_STORAGE=""

xz_append_cluster_p() {
  local kv="$1=$2"
  local quoted
  CLUSTER_RUNTIME_P_ARR+=(-p "$kv")
  printf -v quoted '%q' "$kv"
  CLUSTER_RUNTIME_P_ARGS+=" -p ${quoted}"
}

xz_append_storage_p() {
  local kv="$1=$2"
  local quoted
  CLUSTER_RUNTIME_P_ARR_STORAGE+=(-p "$kv")
  printf -v quoted '%q' "$kv"
  CLUSTER_RUNTIME_P_ARGS_STORAGE+=" -p ${quoted}"
}

xz_append_both_p() {
  xz_append_cluster_p "$1" "$2"
  xz_append_storage_p "$1" "$2"
}

xz_append_both_p kStorageNodeNamesForEachCopy "$storage_names_for_each_copy"
xz_append_both_p kStorageNodeIpMap "$storage_node_ip_map"
xz_append_both_p kMainNodeIp "$main_node_ip"
xz_append_both_p kZookeeperServerHost "$zk_server"
xz_append_both_p kDbPath "$db_log_path"
xz_append_both_p kClusterIpPrefix "$cluster_ip_prefix"
xz_append_both_p kIbDeviceNameList "$ib_device_name_list"
xz_append_both_p kNumaSocket "$numa_node"
xz_append_both_p kClientNodeRpcIpList "$CLIENT_NODE_RPC_IP_LIST"
xz_append_both_p kClientNodeRpcPortList "$CLIENT_NODE_RPC_PORT_LIST"
xz_append_cluster_p kReplicaExecutorNodeIds "$REPLICA_EXECUTOR_NODE_IDS"
xz_append_cluster_p kReplicaSlotOwnerNodeIds "$REPLICA_SLOT_OWNER_NODE_IDS"
xz_append_cluster_p kDbRpcServerThreadCnt "$db_rpc_server_thread_cnt"
xz_append_cluster_p kReplicaCopyMaxInflight "$replica_copy_max_inflight"
xz_append_cluster_p kReplicaMemMaxInflightRpcs "$replica_mem_max_inflight_rpcs"
xz_append_cluster_p kReplicaMemMaxInflightBytes "$replica_mem_max_inflight_bytes"
xz_append_both_p kReplicationBatchSize "$replication_batch_size"
xz_append_cluster_p kLargeBinaryFileSizeThreshold "$large_binary_file_size_threshold"
xz_append_cluster_p kKeySpaceExampleFile "$keyspace_example_file"
_xz_compute_ids=("${compute_node_list[@]}" "${standby_compute_node_list[@]}")
_xz_compute_ips=()
for _xz_nid in "${_xz_compute_ids[@]}"; do
  _xz_compute_ips+=("${base_ip}$((_xz_nid + 1))")
done
xz_append_both_p kComputeNodeIds "$(IFS=,; printf '%s' "${_xz_compute_ids[*]}")"
xz_append_both_p kComputeNodeIpList "$(IFS=,; printf '%s' "${_xz_compute_ips[*]}")"
unset _xz_compute_ips _xz_compute_ids
if (( ${#standby_compute_node_list[@]} )); then xz_append_cluster_p kBlobfsProxyCount "$compute_node_cnt"; fi
xz_append_cluster_p kBlobfsPartitionCount "$blobfs_partition_count"

XZ_EXPERIMENT_CONFIG_LOADED=1

# lspci | grep Mellanox
# lspci -vvv -s ca:00.0 | grep NUMA

# for c in /sys/devices/system/cpu/cpu[0-9]*; do cpu=${c##*/cpu}; core=$(cat $c/topology/core_id); echo "$core $cpu"; done | sort -n | awk '!seen[$1]++{print $2}'
