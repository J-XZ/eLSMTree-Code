#!/usr/bin/bash

_xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
source "${_xz_script_dir}/load_config.sh"

_xz_start_metadata_daemon_on_node() {
  local nid=$1 reactor=$2 app=$3 log=$4
  shift 4
  local ip="${base_ip}$((nid + 1))" script remote_argv
  local -a args
  local metadata_daemon_bin="$SPDK_X_DIR/build/leveldb_new/build/metadata_daemon"
  if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then
    metadata_daemon_bin="$SPDK_X_DIR/build/leveldb_new/build_fault/metadata_daemon"
  fi
  if [ "$ip" = "0.0.0.0" ]; then
    echo "error: metadata_daemon listen IP must not be 0.0.0.0 (node${nid})" >&2
    return 1
  fi
  script=$(cat <<'PROXY_REMOTE'
set -eu
repo=$1 log=$2 ip=$3 port=$4 cores=$5 numa=$6 binary=$7 nid=$8
shift 8
cd "$repo"
sudo_args=()
mkdir -p "${log%/*}"
if ss -H -ltn "sport = :$port" | grep -q .; then
    echo "error: blobfs proxy port is already listening: $port" >&2
    exit 1
fi
sudo "${sudo_args[@]}" "$repo/xz_run_new/tools/clear_page_cache.sh"
if [[ $binary == "$repo/build/leveldb_new/build_fault/metadata_daemon" ]]; then
    fault_lib="${binary%/*}/lib"
    test -r "$fault_lib/libspdk_blob.so.10.0"
    sudo_args+=("LD_LIBRARY_PATH=$fault_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}")
    sudo_args+=("ELSM_FAULT_CONTROL_FILE=/tmp/elsm_fault_metadata_daemon_node${nid}.ctl")
fi
nohup sudo "${sudo_args[@]}" numactl --physcpubind="$cores" --membind="$numa" \
    "$binary" "$@" >"$log" 2>&1 </dev/null &
agent_pid=$!
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
    kill -0 "$agent_pid" 2>/dev/null || break
    if grep -Fxq METADATA_DAEMON_READY "$log"; then
        if timeout 1 bash -c 'exec 3<>"/dev/tcp/$1/$2"' xz-proxy-ready "$ip" "$port" 2>/dev/null; then
            echo "metadata_daemon ready: node${nid} ${ip}:${port}"
            exit 0
        fi
    fi
    sleep 0.2
done
echo "error: metadata_daemon on node${nid} did not become ready within 180s" >&2
cat "$log" >&2
exit 1
PROXY_REMOTE
  )
  args=("$SPDK_X_DIR" "$log" "$ip" "$metadata_daemon_grpc_port" "$reactor,$app" "$numa_node"
    "$metadata_daemon_bin" "$nid"
    -p "kNvmfHostCpuCores=$reactor" -p "kConfigJsonPath=$all_node_config_file"
    -p "kCopyCnt=$copy_cnt" -p "kBlobfsProxyNodeId=$nid" -p "kBlobfsProxyIp=$ip" "$@")
  printf -v remote_argv ' %q' bash -c "$script" xz-proxy "${args[@]}"
  ssh "node${nid}" "$remote_argv"
}

run_metadata_daemon() {
  local nid reactor app tmp_root="${SPDK_X_DIR}/xz_run_new/tmp"
  local -a pids=() publish_arg=()
  mkdir -p "$tmp_root"
  for nid in "${compute_node_list[@]}"; do
    publish_arg=()
    if [ "$nid" = "$main_node_id" ]; then
      reactor=$metadata_daemon_reactor_core_list
      app=$metadata_daemon_app_core_list
      if [ "${ELSMTREE_BLOBFS_LAYOUT_PUBLISH:-0}" = 1 ]; then
        publish_arg=(-p kBlobfsLayoutPublish=1)
      fi
    else
      reactor=$secondary_metadata_daemon_reactor_core_list
      app=$secondary_metadata_daemon_app_core_list
    fi
    (
      rc=0
      _xz_start_metadata_daemon_on_node "$nid" "$reactor" "$app" "$tmp_root/metadata_daemon_node${nid}.txt" \
        -p "kClientCnt=$client_cnt" "${publish_arg[@]}" "${CLUSTER_RUNTIME_P_ARR[@]}" \
        >"$tmp_root/metadata_daemon_node${nid}.log" 2>&1 || rc=$?
      if [ "$rc" -eq 0 ]; then
        cat "$tmp_root/metadata_daemon_node${nid}.log"
      else
        cat "$tmp_root/metadata_daemon_node${nid}.log" >&2
        exit 1
      fi
    ) &
    pids+=("$!")
  done
  xz_wait_pids "" "${pids[@]}"
}
