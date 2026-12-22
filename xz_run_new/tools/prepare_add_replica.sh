#!/usr/bin/bash
# Prepare one or more spare storage nodes (comma-separated NIDs matching the
# homogeneous member count of the target slot) for later AddReplica:
# hugepage/VFIO check, deploy ELF, mkfs, start my_nvmf_target with -xz1 until
# :7626 listens. Does not freeze, apply, attach, or CopyBlocks.

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"
# shellcheck source=xz_run_new/tools/kill_nodes.sh
source "${script_dir}/kill_nodes.sh"
source "${script_dir}/run_storage_nodes.sh"

old_override=${PREPARE_OLD_IP_OVERRIDE:-}
args=()
while (( $# )); do
  case "$1" in
    --old-ip) old_override=${2:?missing old IP}; shift 2 ;;
    *) args+=("$1"); shift ;;
  esac
done
set -- "${args[@]}"
nids_arg="${1:-}"
target_slot="${2:-0}"
if (( $# > 2 )) || [ -z "$nids_arg" ] || ! [[ "$target_slot" =~ ^[0-9]+$ ]]; then
  echo "usage: $0 NID[,NID...] [SLOT] [--old-ip IP]" >&2
  exit 2
fi

IFS=';' read -r -a storage_groups <<<"$storage_names_for_each_copy"
if [ "$target_slot" -ge "${#storage_groups[@]}" ]; then
  echo "error: target_slot=${target_slot} out of range (groups=${#storage_groups[@]})" >&2
  exit 2
fi
IFS=',' read -r -a slot_bdevs <<<"${storage_groups[$target_slot]}"
IFS=',' read -r -a new_nids <<<"$nids_arg"

if [ "${#new_nids[@]}" -ne "${#slot_bdevs[@]}" ]; then
  echo "error: expected ${#slot_bdevs[@]} replacement NIDs for slot ${target_slot}, got ${#new_nids[@]} (${nids_arg})" >&2
  exit 2
fi

declare -A bdev_to_old_nid=()
xz_storage_bdev_node_map bdev_to_old_nid
topology=$(LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  "$SPDK_X_DIR/build/leveldb_new/build/elsm_inspect" topology --zk "$zk_server" --copy-cnt "${#storage_groups[@]}")
[[ "$topology" == PRIMARY_SLOT=* ]] || exit 1
while read -r tag slot gen members; do
  [[ "$tag" == SLOT_REPLACE ]] || continue
  IFS=',' read -r -a bindings <<<"${members#members=}"
  for binding in "${bindings[@]}"; do
    name=${binding%%:*}
    ip=${binding#*:}
    octet=${ip#"$base_ip"}
    if [[ ! -v bdev_to_old_nid[$name] || "$ip" != "$base_ip$octet" ||
          ! "$octet" =~ ^[1-9][0-9]{0,2}$ ]] || (( octet > cluster_node_count )); then
      echo "invalid live storage binding $binding" >&2
      exit 1
    fi
    bdev_to_old_nid[$name]=$((octet - 1))
  done
done <<<"$topology"
if [[ -n "$old_override" ]] && (( ${#slot_bdevs[@]} != 1 )); then
  echo "--old-ip requires a single member slot" >&2
  exit 2
fi

declare -A seen_new_nid=()
for nid in "${new_nids[@]}"; do
  if ! [[ "$nid" =~ ^[0-9]+$ ]]; then
    echo "usage: $0 NID[,NID...] [SLOT] [--old-ip IP]" >&2
    exit 2
  fi
  if [ -n "${seen_new_nid[$nid]+x}" ]; then
    echo "error: duplicate replacement nid=${nid}" >&2
    exit 2
  fi
  seen_new_nid[$nid]=1
  for occupied in "${compute_node_list[@]}" "${standby_compute_node_list[@]}" "${bdev_to_old_nid[@]}"; do
    if [ "$nid" = "$occupied" ]; then
      echo "error: nid=${nid} is already in use" >&2
      exit 1
    fi
  done
  if [ "$nid" -ge "$cluster_node_count" ]; then
    echo "error: nid=${nid} is outside cluster_node_count=${cluster_node_count}" >&2
    exit 1
  fi
done

old_nids=()
declare -A evicted_nids=()
new_storage_ip_map=""
for name in "${remote_ssd_name_list[@]}"; do
  new_storage_ip_map+="${new_storage_ip_map:+,}${name}:${base_ip}$((bdev_to_old_nid[$name] + 1))"
done
for ((i = 0; i < ${#slot_bdevs[@]}; ++i)); do
  bdev="${slot_bdevs[$i]}"
  ctrlr="${bdev%n1}"
  if [ -z "$ctrlr" ] || [ "$bdev" != "${ctrlr}n1" ]; then
    echo "error: invalid storage bdev in slot ${target_slot}: ${bdev}" >&2
    exit 1
  fi
  old_nid="${bdev_to_old_nid[$bdev]:-}"
  if ! [[ "$old_nid" =~ ^[0-9]+$ ]]; then
    echo "error: cannot resolve physical node for bdev ${bdev}" >&2
    exit 1
  fi
  old_nids+=("$old_nid")
  evicted_nids["$old_nid"]=1
  old_ip="${base_ip}$((old_nid + 1))"
  if [[ -n "$old_override" && "$old_override" != "$old_ip" ]]; then
    echo "old IP $old_override disagrees with topology $old_ip" >&2
    exit 1
  fi
  new_ip="${base_ip}$((new_nids[$i] + 1))"
  new_storage_ip_map="${new_storage_ip_map/${bdev}:${old_ip}/${bdev}:${new_ip}}"
done

so_src_nid=""
for name in "${remote_ssd_name_list[@]}"; do
  cand=${bdev_to_old_nid[$name]}
  if [ -z "${evicted_nids[$cand]+x}" ]; then
    so_src_nid="$cand"
    break
  fi
done
if [ -z "$so_src_nid" ]; then
  echo "error: no surviving storage node found to verify libmy_signal.so" >&2
  exit 1
fi

xz_other_port=7626
tmp_root="${SPDK_X_DIR}/xz_run_new/tmp"
mkdir -p "$tmp_root"
xzdk_cores="$storage_node_xz_rpc_reactor_core_list"
if [ -z "$xzdk_cores" ]; then
  echo "error: storage_node_xz_rpc_reactor_core_list is empty" >&2
  exit 1
fi

so_path="${SPDK_X_DIR}/my_signal/build/libmy_signal.so"
so_tmp="${tmp_root}/libmy_signal.storage.so"
if ! rsync -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
    "node${so_src_nid}:${so_path}" "$so_tmp"; then
  echo "error: failed to fetch storage libmy_signal.so from node${so_src_nid}" >&2
  exit 1
fi
local_so_sha=$(sha256sum "$so_path" | awk '{print $1}')
remote_so_sha=$(sha256sum "$so_tmp" | awk '{print $1}')
if [ "$remote_so_sha" != "$local_so_sha" ]; then
  echo "error: storage libmy_signal.so sha mismatch node${so_src_nid}=${remote_so_sha} local=${local_so_sha}" >&2
  exit 1
fi
so_fn=$(nm -D -- "$so_tmp" | grep -c FailNotify || true)

prepare_one_member() {
  local nid=$1
  local old_nid=$2
  local target_bdev=$3
  local target_ctrlr="${target_bdev%n1}"
  local old_ip="${base_ip}$((old_nid + 1))"
  local new_ip="${base_ip}$((nid + 1))"
  local json="${cluster_profile}/${nid}.json"
  local log="${tmp_root}/prepare_add_replica_node${nid}.log"
  : >"$log"

  local T_prep_start_epoch
  T_prep_start_epoch=$(date +%s.%N)
  echo "T_prepare_start=$(date -Iseconds) epoch=${T_prep_start_epoch} nid=${nid} new_ip=${new_ip} bdev=${target_bdev}" | tee -a "$log"

  stamp() {
    local tag=$1
    echo "FA_TS tag=${tag} epoch=$(date +%s.%N) realtime_ns=$(date +%s%N)" | tee -a "$log"
  }
  stamp prepare_add_replica_start

  if [ ! -s "$json" ]; then
    echo "error: missing AddReplica json ${json}" >&2
    return 1
  fi
  if grep -Fq "\"traddr\": \"${old_ip}\"" "$json"; then
    echo "error: ${json} still has dead primary traddr ${old_ip}" >&2
    return 1
  fi
  if ! grep -Fq "\"traddr\": \"${new_ip}\"" "$json"; then
    echo "error: ${json} listener traddr is not ${new_ip}" >&2
    return 1
  fi

  local bdf nvmf_json="${tmp_root}/add_replica_nvmf_node${nid}.json"
  local mkfs_json="${tmp_root}/add_replica_mkfs_node${nid}.json"
  bdf=$(python3 - "$json" "$target_ctrlr" "$nvmf_json" "$mkfs_json" "$new_ip" <<'PY'
import json
import sys

src, target_ctrlr, nvmf_path, mkfs_path, new_ip = sys.argv[1:]
with open(src, encoding="utf-8") as cfg:
    data = json.load(cfg)
subsystems = data.get("subsystems", [])
items = [item for sub in subsystems for item in sub.get("config", [])]
pcie = [i["params"] for i in items if i["method"] == "bdev_nvme_attach_controller"
        and i["params"]["trtype"] == "PCIe"]
listeners = [i["params"]["listen_address"]["traddr"] for i in items
             if i["method"] == "nvmf_subsystem_add_listener"]
if not listeners or any(ip != new_ip for ip in listeners):
    sys.exit("invalid replacement listener")
if len(pcie) == 1 and pcie[0]["name"] != target_ctrlr:
    number = target_ctrlr.removeprefix("Node")
    if not target_ctrlr.startswith("Node") or not number.isdecimal():
        sys.exit("invalid target controller")
    old = pcie[0]["name"]
    pcie[0]["name"] = target_ctrlr
    for item in items:
        params = item.get("params") or {}
        if "nqn" in params:
            params["nqn"] = "nqn.2016-06.io.spdk:cnode" + number
        if "namespace" in params:
            ns = params["namespace"]
            if ns["bdev_name"] != old + "n1":
                sys.exit("unexpected source namespace")
            ns.update(bdev_name=target_ctrlr + "n1", nguid=number.zfill(32),
                      uuid="00000000-0000-0000-0000-" + number.zfill(12))
with open(mkfs_path, "w", encoding="utf-8") as cfg:
    json.dump({**data, "subsystems": [sub for sub in subsystems if sub.get("subsystem") == "bdev"]},
              cfg, indent=2)
    cfg.write("\n")

for item in items:
    if item.get("method") == "bdev_set_options":
        item.setdefault("params", {})["bdev_auto_examine"] = False
controllers = (item.get("params") or {} for item in items
               if item.get("method") == "bdev_nvme_attach_controller")
bdf = next((p.get("traddr", "") for p in controllers
            if p.get("trtype") == "PCIe" and p.get("name") == target_ctrlr), "")
with open(nvmf_path, "w", encoding="utf-8") as cfg:
    json.dump(data, cfg, indent=2)
    cfg.write("\n")
print(bdf)
PY
  )
  if [ -z "$bdf" ]; then
    echo "error: cannot parse PCIe traddr for ${target_ctrlr} from ${json}" >&2
    return 1
  fi

  echo "---- node${nid} hugepage / VFIO (no prepare_spdk / reset) ----" | tee -a "$log"
  stamp vfio_check_enter
  if ! ssh "node${nid}" "set -euo pipefail
hp=\$(awk '/HugePages_Total/{print \$2}' /proc/meminfo)
echo HugePages_Total=\$hp
if [ \"\$hp\" = 0 ] || [ -z \"\$hp\" ]; then
  echo 'error: node${nid} has no hugepages; AddReplica will not prepare_spdk.sh' >&2
  exit 1
fi
drv=\$(basename \$(readlink /sys/bus/pci/devices/${bdf}/driver) 2>/dev/null || true)
echo pci_driver=${bdf}=\$drv
case \"\$drv\" in
  vfio-pci|uio_pci_generic) ;;
  *)
    echo \"error: ${bdf} is not vfio-pci/uio_pci_generic (got '\$drv'); AddReplica will not reset\" >&2
    exit 1
    ;;
esac
"; then
    echo "error: node${nid} hugepage/VFIO check failed" >&2
    return 1
  fi
  stamp vfio_check_done

  local extra="${tmp_root}/watch_extra_nvmf_hosts"
  if ! grep -qx "$nid" "$extra" 2>/dev/null; then
    echo "$nid" >>"$extra"
  fi
  echo "watch_extra_nvmf_hosts += ${nid}" | tee -a "$log"

  echo "---- ensure target directories on node${nid} ----" | tee -a "$log"
  ssh "node${nid}" "mkdir -p -- \
    $(printf '%q' "$(dirname -- "${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target")") \
    $(printf '%q' "${SPDK_X_DIR}/scripts") \
    $(printf '%q' "${SPDK_X_DIR}/python/spdk") \
    $(printf '%q' "${SPDK_X_DIR}/test/blobfs/mkfs") \
    $(printf '%q' "$cluster_profile") \
    $(printf '%q' "${SPDK_X_DIR}/build/lib") \
    $(printf '%q' "${SPDK_X_DIR}/dpdk/build/lib") \
    $(printf '%q' "$(dirname -- "$so_path")") \
    $(printf '%q' "${SPDK_X_DIR}/thread_safe_print/build") \
    $(printf '%q' "${SPDK_X_DIR}/thread_pool/build") \
    $(printf '%q' "${SPDK_X_DIR}/zk_install/lib") \
    $(printf '%q' "$tmp_root")"

  echo "---- stop leftover my_nvmf_target / mkfs on node${nid} if any ----" | tee -a "$log"
  stamp kill_leftover_enter
  kill_process_in_all_node 1 "$nid" target mkfs | tee -a "$log"
  stamp kill_leftover_done

  echo "---- deploy my_nvmf_target + ${nid}.json to node${nid} ----" | tee -a "$log"
  stamp deploy_enter
  deploy_one() {
    local src=$1 dest=$2
    xz_rsync_retry "rsync ${src} -> node${nid}:${dest}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
      "$src" "node${nid}:${dest}" || return 1
  }
  deploy_one "${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target" \
    "${SPDK_X_DIR}/my-nvmf-target/build/my_nvmf_target"
  deploy_one "${SPDK_X_DIR}/scripts/rpc.py" "${SPDK_X_DIR}/scripts/rpc.py"
  xz_rsync_retry "rsync python/spdk -> node${nid}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
    "${SPDK_X_DIR}/python/spdk/" "node${nid}:${SPDK_X_DIR}/python/spdk/" || return 1
  deploy_one "$json" "$json"
  deploy_one "$nvmf_json" "$nvmf_json"
  deploy_one "${SPDK_X_DIR}/test/blobfs/mkfs/mkfs" \
    "${SPDK_X_DIR}/test/blobfs/mkfs/mkfs"
  deploy_one "$so_tmp" "$so_path"
  deploy_one "${SPDK_X_DIR}/thread_safe_print/build/libthread_safe_print.so" \
    "${SPDK_X_DIR}/thread_safe_print/build/libthread_safe_print.so"
  deploy_one "${SPDK_X_DIR}/thread_pool/build/libthread_pool.so" \
    "${SPDK_X_DIR}/thread_pool/build/libthread_pool.so"
  xz_rsync_retry "rsync zk_install/lib -> node${nid}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
    "${SPDK_X_DIR}/zk_install/lib/" "node${nid}:${SPDK_X_DIR}/zk_install/lib/" || return 1
  echo "storage libmy_signal.so from node${so_src_nid} sha=${remote_so_sha} FailNotify=${so_fn}" | tee -a "$log"
  stamp deploy_done
  stamp rsync_spdk_lib_enter
  if [ -d "${SPDK_X_DIR}/build/lib" ]; then
    xz_rsync_retry "rsync build/lib -> node${nid}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
      "${SPDK_X_DIR}/build/lib/" "node${nid}:${SPDK_X_DIR}/build/lib/" || return 1
  fi
  stamp rsync_spdk_lib_done
  stamp rsync_dpdk_lib_enter
  if [ -d "${SPDK_X_DIR}/dpdk/build/lib" ]; then
    xz_rsync_retry "rsync dpdk/build/lib -> node${nid}" -s -a --checksum -e "$XZ_LOCAL_RSYNC_SSH" \
      "${SPDK_X_DIR}/dpdk/build/lib/" "node${nid}:${SPDK_X_DIR}/dpdk/build/lib/" || return 1
  fi
  stamp rsync_dpdk_lib_done

  echo "---- mkfs ${target_bdev} on node${nid} via local PCIe ${nid}.json (before my_nvmf_target) ----" | tee -a "$log"
  stamp mkfs_enter
  local mkfs_log="${tmp_root}/mkfs_${target_bdev}_add_replica.log"
  deploy_one "$mkfs_json" "$mkfs_json"
  local q_mkfs q_mkfs_json q_target_bdev q_ld q_spdk_mkfs
  printf -v q_mkfs '%q' "${SPDK_X_DIR}/test/blobfs/mkfs/mkfs"
  printf -v q_mkfs_json '%q' "$mkfs_json"
  printf -v q_target_bdev '%q' "$target_bdev"
  printf -v q_ld '%q' "$SPDK_RUNTIME_LIBRARY_PATH"
  printf -v q_spdk_mkfs '%q' "$SPDK_X_DIR"
  if ! ssh "node${nid}" "cd ${q_spdk_mkfs} && export LD_LIBRARY_PATH=${q_ld}\${LD_LIBRARY_PATH:+:\$LD_LIBRARY_PATH} && numactl --membind=${numa_node} ${q_mkfs} ${q_mkfs_json} ${q_target_bdev} -P $(printf '%q' "$blobfs_partition_count")" \
    >"$mkfs_log" 2>&1; then
    cat "$mkfs_log" >&2
    echo "error: mkfs ${target_bdev} on node${nid} failed" >&2
    return 1
  fi
  tee -a "$log" <"$mkfs_log"
  echo "mkfs ${target_bdev} on node${nid} ok" | tee -a "$log"
  stamp mkfs_done

  echo "---- start my_nvmf_target on node${nid} (same argv as run_storage_nodes.sh) ----" | tee -a "$log"
  stamp nvmf_start_enter
  if ! _xz_start_storage_node "$nid" "$nvmf_json" "$target_bdev" "$new_storage_ip_map" "$xz_other_port"; then
    cat "${tmp_root}/nvmf_target_${nid}_prepare.log" >&2
    echo "error: node${nid} nvmf target failed" >&2
    return 1
  fi
  tee -a "$log" <"${tmp_root}/nvmf_target_${nid}_prepare.log"
  echo "node${nid} nvmf target ok; :${xz_other_port} listening" | tee -a "$log"
  stamp nvmf_start_done

  local T_prep_done_epoch
  T_prep_done_epoch=$(date +%s.%N)
  python3 - "$nid" "$T_prep_start_epoch" "$T_prep_done_epoch" <<'PY' | tee -a "$log"
import sys
nid = sys.argv[1]
start, done = map(float, sys.argv[2:4])
print(
    "PREPARE_ADD_REPLICA_OK nid=%s t_prepare_wall=%.3f (not an HA stall metric)"
    % (nid, done - start)
)
PY
}

for ((i = 0; i < ${#new_nids[@]}; ++i)); do
  prepare_one_member "${new_nids[$i]}" "${old_nids[$i]}" "${slot_bdevs[$i]}"
done
