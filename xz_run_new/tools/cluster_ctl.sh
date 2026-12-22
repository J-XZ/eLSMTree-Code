#!/usr/bin/bash

set -euo pipefail

usage() {
  cat <<EOF
usage:
  Compute HA:
    $0 active-main
    $0 fail-compute DEAD_NODE_ID [host:port]
    $0 fail-main [TARGET_NODE_ID [OLD_MAIN_NODE_ID]]
  Storage HA:
    $0 freeze|unfreeze|apply|freeze-apply [host:port]
    $0 armed-failover-recover TOKEN NEW_IP OLD_IP COPY_IP COPY_PORT NQN TRSVCID SLOT [host:port]
    $0 add STAGE NEW_IP OLD_IP COPY_IP COPY_PORT NQN TRSVCID SLOT [host:port]
    $0 takeover-slot SLOT NEW_OWNER_NODE_ID NEW_OWNER_EPOCH [host:port]
  Runtime Control:
    $0 pause-compaction|enable-compaction [host:port]
    $0 set-replication-batch-size|set-post-failover-replication-batch-size BATCH_SIZE [host:port]
    $0 flush-pending-replication [TIMEOUT_MS] [host:port]
    $0 wait-compaction-idle [TIMEOUT_SEC] [host:port]
    $0 get-property NAME [host:port]
EOF
}

cmd="${1:-}"
if [ "$cmd" = "-h" ] || [ "$cmd" = "--help" ]; then
  usage
  exit 0
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

ctl="${SPDK_X_DIR}/build/leveldb_new/build/cluster_ctl"
if [ ! -x "$ctl" ]; then
  echo "error: missing $ctl (build cluster_ctl first)" >&2
  exit 1
fi

main_candidates() {
  local -a out=("${main_node_ip}:1912")
  local sb
  for sb in "${standby_compute_node_list[@]}"; do
    out+=("${base_ip}$((sb + 1)):1912")
  done
  printf '%s\n' "${out[@]}"
}

resolve_main_endpoint() {
  if (( ${#standby_compute_node_list[@]} == 0 )); then
    printf '%s\n' "${main_node_ip}:1912"
    return 0
  fi
  local -a candidates=()
  mapfile -t candidates < <(main_candidates)
  local active=""
  if active=$("$ctl" active-main "${candidates[@]}" 2>/dev/null); then
    printf '%s\n' "${active#* }"
    return 0
  fi
  printf '%s\n' "${main_node_ip}:1912"
}

detect_old_main_and_boot() {
  local explicit_old=${1:-} marker_q info mtime boot node best_node="" best_boot=0 best_mtime=-1
  printf -v marker_q '%q' "$SPDK_X_DIR/xz_run_new/tmp/eLSM_daemon.ready"
  if [[ -n $explicit_old ]]; then
    boot=$(ssh "node$explicit_old" "sed -n '2p' $marker_q 2>/dev/null" || true)
    [[ $boot =~ ^[1-9][0-9]*$ ]] || xz_die "missing old main boot identity on node$explicit_old"
    printf '%s %s\n' "$explicit_old" "$boot"
    return 0
  fi
  local -a nodes=("$main_node_id" "${standby_compute_node_list[@]}")
  for node in "${nodes[@]}"; do
    info=$(ssh "node$node" "if [ -r $marker_q ]; then printf '%s %s\n' \"\$(stat -c '%Y' $marker_q)\" \"\$(sed -n '2p' $marker_q)\"; fi" 2>/dev/null || true)
    read -r mtime boot <<<"$info"
    if [[ $mtime =~ ^[0-9]+$ && $boot =~ ^[1-9][0-9]*$ ]] && (( mtime > best_mtime )); then
      best_mtime=$mtime
      best_boot=$boot
      best_node=$node
    fi
  done
  [[ -n $best_node ]] || xz_die "missing old main boot identity"
  printf '%s %s\n' "$best_node" "$best_boot"
}

case "$cmd" in
  active-main)
    if [ "$#" -ne 1 ]; then usage >&2; exit 2; fi
    mapfile -t candidates < <(main_candidates)
    exec "$ctl" active-main "${candidates[@]}"
    ;;
  fail-main)
    (( $# <= 3 && compute_node_cnt >= 2 )) || xz_die "fail-main [TARGET_NODE_ID [OLD_MAIN_NODE_ID]] requires at least two compute nodes"
    source "${script_dir}/kill_nodes.sh"
    source "${script_dir}/run_secondary_compute_nodes.sh"
    read -r old old_boot < <(detect_old_main_and_boot "${3:-}")
    select_compute_main "${2-$old}"
    hosts=("$old")
    if [[ $main_node_id != "$old" ]]; then hosts+=("$main_node_id"); fi
    verify_process_absent_in_all_node "${#hosts[@]}" "${hosts[@]}" eLSM_daemon
    IFS=, read -ra ips <<<"$CLIENT_NODE_RPC_IP_LIST"
    IFS=, read -ra ports <<<"$CLIENT_NODE_RPC_PORT_LIST"
    survivors=()
    for ((i=0; i<client_cnt; ++i)); do survivors+=("${ips[i]}:${ports[i]}"); done
    start_ms=$(date +%s%3N)
    launch_compute_node -1 takeover
    exec "$ctl" wait-main-ready "$old" "$old_boot" "$main_node_id" "$start_ms" "$main_node_ip:1912" "${survivors[@]}"
    ;;
  freeze|unfreeze|apply|freeze-apply|pause-compaction|enable-compaction)
    if [ "$#" -eq 1 ]; then
      exec "$ctl" "$cmd" "$(resolve_main_endpoint)"
    elif [ "$#" -eq 2 ]; then
      exec "$ctl" "$cmd" "$2"
    fi
    ;;
  set-replication-batch-size|set-post-failover-replication-batch-size|get-property)
    if [ "$#" -eq 2 ]; then
      exec "$ctl" "$@" "$(resolve_main_endpoint)"
    elif [ "$#" -eq 3 ]; then
      exec "$ctl" "$@"
    fi
    ;;
  flush-pending-replication|wait-compaction-idle)
    if (( $# >= 1 && $# <= 3 )); then
      if (( $# == 1 )) || [[ ${!#} != *:* ]]; then
        exec "$ctl" "$@" "$(resolve_main_endpoint)"
      else
        exec "$ctl" "$@"
      fi
    fi
    ;;
  armed-failover-recover|add)
    if [ "$#" -eq 9 ]; then
      exec "$ctl" "$@" "$(resolve_main_endpoint)"
    elif [ "$#" -eq 10 ]; then
      exec "$ctl" "$@"
    fi
    ;;
  takeover-slot)
    if [ "$#" -eq 4 ]; then
      exec "$ctl" "$@" "$(resolve_main_endpoint)"
    elif [ "$#" -eq 5 ]; then
      exec "$ctl" "$@"
    fi
    ;;
  fail-compute)
    if (( $# >= 2 && $# <= 3 )); then
      if (( compute_node_cnt < 2 )); then
        echo "fail-compute requires at least two active compute nodes" >&2
        exit 2
      fi
      if [ "$#" -eq 2 ]; then
        exec "$ctl" "$cmd" "$2" "$(resolve_main_endpoint)"
      else
        exec "$ctl" "$cmd" "$2" "$3"
      fi
    fi
    ;;
esac

usage >&2
exit 2
