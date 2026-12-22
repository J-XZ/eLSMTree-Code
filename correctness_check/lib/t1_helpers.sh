#!/usr/bin/env bash

declare -A members=()

t1_defaults() {
	test=$1 total=${ROUNDS:-$2} records=${RECORDS:-$3} case_index=0
	[[ $build_type == Release && $ELSMTREE_REBUILD_CODE == 0 && $copy_cnt == 2 &&
		$blobfs_partition_count == 3 && ${#compute_node_list[@]} == 3 ]] ||
		cc_fail_closed "requires deployed Release 3-proxy, 3-partition, 3-replica profile"
	export ELSMTREE_FAULT_INJECTION_BIN=1
	daemon_dir=${BIN}_fault
	unset ELSMTREE_LIVE_PROXY_NODE_IDS ELSMTREE_BLOBFS_LAYOUT_PUBLISH
}

t1_extra_digest() {
	local files=(YCSB-cpp/build/ycsb "$BIN/elsm_inspect" "$daemon_dir"/{eLSM_daemon,metadata_daemon,lib/libspdk_blob.so.10.0})
	if [[ $point == zk_* ]]; then files+=("$here/zk_hook/zk_wal_hook.jar"); fi
	cc_run 60 sha256sum "${files[@]}"
}

t1_ssh() {
	cc_run 30 "${CC_SSH[@]}" "node$1" "$2"
}

t1_tool() {
	cc_run 220 bash -euo pipefail -c 'source "$1/kill_nodes.sh"; source "$1/run_metadata_daemon.sh"; shift; "$@"' bash "$TOOLS" "$@"
}

t1_proxy_files() {
	local action=$1 n pid rc=0 jobs=() nodes=("${compute_node_list[@]}")
	if [[ $action == disarm ]]; then
		((ELSMTREE_FAULT_INJECTION_BIN)) || return 0
	else
		mkdir "$ROUND_DIR/$action"
	fi
	for n in "${nodes[@]}"; do
		if [[ $action == disarm ]]; then
			t1_ssh "$n" "sudo -n rm -f -- /tmp/elsm_fault_metadata_daemon_node$n.ctl" &
		else
			t1_ssh "$n" "cat -- $(printf %q "$REPO_ROOT/xz_run_new/tmp/metadata_daemon_node$n.txt")" \
				>"$ROUND_DIR/$action/metadata_daemon_node$n.txt" &
		fi
		jobs+=($!)
	done
	for pid in "${jobs[@]}"; do wait "$pid" || rc=1; done
	return "$rc"
}

t1_start_cluster() {
	cc_check_network >"$GROUP_DIR/network.log" 2>&1
	cc_digest "${group_args[@]}" >"$GROUP_DIR/digest"
	printf 'profile=%s nodes=%s main=%s seed=%s first=%s last=%s records=%s fault=%s\n%s\n' \
		"$cluster_profile" "${cluster_node_list[*]}" "$main_node_id" "$SEED" "$first" "$last" "$records" \
		"$ELSMTREE_FAULT_INJECTION_BIN" "$extra_digest" >"$GROUP_DIR/settings"
	if [[ $point == zk_* ]]; then
		local zkn
		for zkn in "${zk_node_list[@]}"; do
			t1_ssh "$zkn" "rm -f -- $(printf '%q' "$ELSM_ZK_FAULT_CONTROL_FILE")"
		done
	fi
	t1_proxy_files disarm
	cc_init_cluster >"$GROUP_DIR/init.log" 2>&1
}

t1_zk() {
	cc_run 10 "$ZK_HOME/bin/zkCli.sh" -server "$zk_server" -waitforconnection -timeout 3000 "$@" 2>&1
}

# Read all owners in one session and require exact live member identities.
t1_snapshot() {
	local expected=$1 excluded=$2 raw entries member n addr ready
	local -a rows live
	raw=$(
		t1_zk <<'ZK'
ls /a/blobfs_proxy/members
get /a/blobfs_proxy/owners/0
get /a/blobfs_proxy/owners/1
get /a/blobfs_proxy/owners/2
get /a/blobfs_proxy/block_alloc_owner
get /a/blobfs_proxy/block_alloc_ready
quit
ZK
	) || return 1
	printf '%s\n' "$raw" >"$ROUND_DIR/last-zk.log"
	mapfile -t rows < <(awk '{sub(/^\[zk: [^]]+\] /, ""); if ($0 ~ /^(\[([0-9]+-[0-9]+-[0-9]+(, )?)+\]|[0-9]+-[0-9]+-[0-9]+|([1-9][0-9]*\|)?[0-9.]+:[0-9]+)$/) print}' <<<"$raw")
	((${#rows[@]} == 6)) || return 1
	entries=${rows[0]:1:-1}
	IFS=', ' read -ra live <<<"$entries"
	((${#live[@]} == expected)) || return 1
	members=() active='' addr=${rows[4]} ready=${rows[5]}
	[[ $ready == *"|$addr" ]] || return 1
	for member in "${live[@]}"; do
		n=${member%%-*}
		[[ " ${compute_node_list[*]} " == *" $n "* && $n != "$excluded" && -z ${members[$n]:-} ]] || return 1
		members[$n]=$member
		if [[ $addr == "$base_ip$((n + 1)):$metadata_daemon_grpc_port" ]]; then active=$n; fi
	done
	[[ -n $active ]] || return 1
	owners=("${rows[@]:1:3}")
	for member in "${owners[@]}"; do
		n=${member%%-*}
		[[ ${members[$n]:-} == "$member" ]] || return 1
	done
	printf '%s members=%s owners=%s ready=%s\n' "$EPOCHREALTIME" "$entries" "${owners[*]}" "$ready" >>"$ROUND_DIR/owners.log"
}

t1_wait_ready() {
	local deadline=$((SECONDS + 600)) p n ok
	while ((SECONDS < deadline)); do
		if t1_snapshot "$1" "${2:-}"; then
			ok=1
			for p in 0 1 2; do
				n=${owners[p]%%-*}
				t1_ssh "$n" "grep -E '^FA_TS tag=proxy_partition_writable realtime_ns=[0-9]+ partition=$p member=${owners[p]}$' $(printf %q "$REPO_ROOT/xz_run_new/tmp/metadata_daemon_node$n.txt")" \
					>>"$ROUND_DIR/owners.log" || ok=0
			done
			if ((ok)); then return 0; fi
		fi
		sleep 0.25
	done
	cc_fail_closed "proxy takeover timed out expected=$1"
}

t1_begin_round() {
	ROUND_DIR=$GROUP_DIR/round_$round
	mkdir "$ROUND_DIR"
	RNG=$(((SEED + round * 1009 + case_index * 9176) & 2147483647))
	recovery_ms=0
	printf 'start=%s seed=%s\n' "$EPOCHREALTIME" "$RNG" >"$ROUND_DIR/metrics"
	t1_wait_ready 3
}

t1_stop_db() {
	local deadline path raw n log pid rc=0 jobs=()
	local base=${2:-$ROUND_DIR}
	local dir="$base/close_$1"
	cc_run 120 "$TOOLS/stop_experiment_cluster.sh" db >>"$base/stop.log" 2>&1 || rc=$?
	mkdir "$dir"
	for n in "${compute_node_list[@]}"; do
		log=secondary_compute_node.txt
		if [[ $n == "$main_node_id" ]]; then log=eLSM_daemon_main.txt; fi
		mkdir "$dir/node$n"
		t1_ssh "$n" "cat -- $(printf %q "$REPO_ROOT/xz_run_new/tmp/$log")" \
			>"$dir/node$n/$log" 2>>"$base/stop.log" &
		jobs+=($!)
	done
	for pid in "${jobs[@]}"; do wait "$pid" || rc=1; done
	((rc == 0)) || cc_fail_closed "failed to stop compute nodes or save logs: $dir"
	deadline=$((SECONDS + 90))
	for path in /a/elsm/cluster/members /elsm/cluster/members; do
		while true; do
			raw=$(t1_zk ls "$path") || :
			printf '%s\n' "$raw" >>"$base/stop.log"
			if grep -Fxq -e '[]' -e "Node does not exist: $path" <<<"$raw"; then break; fi
			((SECONDS < deadline)) || cc_fail_closed "timed out waiting for empty compute members: $path"
			sleep 0.25
		done
	done
}

t1_record_verdict() {
	local sec
	printf -v sec '%d.%03d' "$((recovery_ms / 1000))" "$((recovery_ms % 1000))"
	printf 'end=%s recovery_sec=%s\n' "$EPOCHREALTIME" "$sec" >>"$ROUND_DIR/metrics"
	cc_record_verdict "$test" "$round" "$scenario" PASS PASS PASS "$sec" "$ROUND_DIR"
}

t1_archive_and_cleanup() {
	local digest
	digest=$(cc_digest "${group_args[@]}")
	[[ $digest == "$(<"$GROUP_DIR/digest")" && $(t1_extra_digest) == "$extra_digest" ]] ||
		cc_fail_closed "group digest changed during run"
	cc_archive_and_cleanup "$LABEL" >"$GROUP_DIR/archive.log" 2>&1
	find "$GROUP_DIR" -type f ! -path "$GROUP_DIR/checksums" -print0 |
		cc_run 300 xargs -0 sha256sum >"$GROUP_DIR/checksums"
	cc_run 300 sha256sum --check --status "$GROUP_DIR/checksums"
	printf '%s\n' "$digest" >"$GROUP_DIR/pass"
}

t1_prepare_group() {
	[[ $main_node_id == "$controller_node_id" ]] ||
		cc_fail_closed "run T1 on profile main (node$main_node_id)"
	first=1 last=$ROUNDS
	unset ELSM_ZK_FAULT_CONTROL_FILE
	if [[ $point == zk_* ]]; then
		export ELSM_ZK_FAULT_CONTROL_FILE=/tmp/elsm_zk_fault.ctl
	fi
	extra_digest=$(t1_extra_digest)
	group_args=("T1_$scenario" "$point" "$RECORDS" "$ROUNDS" "$extra_digest")
	cc_begin_group "${group_args[@]}"
}

t1_preload() {
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run 1800 numactl "${MAIN_YCSB_NUMACTL_ARGS[@]}" YCSB-cpp/build/ycsb \
		-load -db leveldb -P YCSB-cpp/workloads/workloada -P YCSB-cpp/leveldb/leveldb.properties \
		-threads 12 -p "elsm.main_addr=$main_node_ip:1912" -p "kYcsbCpuCores=$primary_compute_node_ycsb_core_list" \
		-p "recordcount=$RECORDS" -p "operationcount=$RECORDS" >"$GROUP_DIR/load.log" 2>&1
	grep -Fxq "Load operations(ops): $RECORDS" "$GROUP_DIR/load.log"
	cc_wait_replicas >"$GROUP_DIR/idle.log" 2>&1
	t1_stop_db preload "$GROUP_DIR"
}

t1_restart_proxies_for_audit() {
	t1_tool kill_process_in_all_node 3 "${compute_node_list[@]}" metadata_daemon >>"$ROUND_DIR/stop.log" 2>&1
	t1_proxy_files crash
	t1_proxy_files disarm
	t1_tool run_metadata_daemon >"$ROUND_DIR/restart.log" 2>&1
	t1_wait_ready 3
	t1_proxy_files audit
}

t1_inspect() {
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run 300 "$BIN/elsm_inspect" "$@" 2>>"$ROUND_DIR/inspect.err"
}

t1_select_target() {
	local p parts=()
	cc_random "$blobfs_partition_count"
	partition=$RANDOM_INDEX
	victim=${owners[partition]%%-*}
	victim_pid=${members[$victim]#*-}
	victim_pid=${victim_pid%%-*}
	for p in "${!owners[@]}"; do
		if [[ ${owners[p]} == "${members[$victim]}" ]]; then parts+=("$p"); fi
	done
	local parts_csv
	parts_csv=$(
		IFS=,
		printf '%s' "${parts[*]}"
	)
	scope=(--only-partitions "$parts_csv" --copy-cnt "$((copy_cnt + 1))")
	cc_random "$((copy_cnt + 1))"
	slot=$RANDOM_INDEX
	file_args=(--proxy "$base_ip$((victim + 1)):$metadata_daemon_grpc_port" --slot "$slot"
		--partition "$partition" --partitions "$blobfs_partition_count")
	name_args=(--name-prefix "T1_${scenario}_$round")
	if [[ $scenario == delete_* ]]; then
		t1_inspect file-op --op create "${file_args[@]}" "${name_args[@]}" >"$ROUND_DIR/create.log"
		read -r _ _ name _ <"$ROUND_DIR/create.log"
		[[ $name == name=T1_* ]] || cc_fail_closed "failed to create delete target"
		name_args=(--name "${name#name=}")
	fi
}

t1_metadata_snapshot() {
	t1_inspect metadata-snapshot --zk "$zk_server" --partitions "$blobfs_partition_count" \
		"${scope[@]}" --out "$ROUND_DIR/meta_$1.tsv" >"$ROUND_DIR/snapshot_$1.log"
}

t1_zk_leader() {
	local zkn ip out mode
	if ((${#zk_node_list[@]} == 1)); then
		printf '%s\n' "${zk_node_list[0]}"
		return 0
	fi
	for zkn in "${zk_node_list[@]}"; do
		ip=$base_ip$((zkn + 1))
		out=$(timeout 2 bash -c 'exec 3<>"/dev/tcp/$1/$2"; printf srvr >&3; cat <&3' xz-zk-srvr "$ip" "${zk_port:-2181}" 2>/dev/null || true)
		mode=$(awk -F': ' '/^Mode:/ {print $2; exit}' <<<"$out")
		if [[ $mode == leader ]]; then
			printf '%s\n' "$zkn"
			return 0
		fi
	done
	cc_fail_closed "failed to locate ZooKeeper leader"
}

t1_trigger_fault() {
	local op=${scenario%%_*} pattern physical cmd zkn node_cmd node_ctl
	ctl_node=$victim
	ctl=/tmp/elsm_fault_metadata_daemon_node$victim.ctl
	fault_log=/tmp/elsm_fault_hit_node$victim.log
	printf 'point=%s\ntarget_hit=1\npartition=%s\nslot=%s\nlog_file=%s\n' \
		"$point" "$partition" "$slot" "$fault_log" >"$ROUND_DIR/control"
	if [[ $point == zk_* ]]; then
		ctl_node=$(t1_zk_leader)
		ctl=$ELSM_ZK_FAULT_CONTROL_FILE
		printf -v cmd 'if test -e /proc/%s; then test "$(cat /proc/%s/comm 2>/dev/null)" = metadata_daemon && test "$(sudo -n readlink /proc/%s/exe 2>/dev/null)" = %q && sudo -n kill -9 %s 2>/dev/null; fi; i=0; while test -e /proc/%s && test "$i" -lt 200; do sleep 0.01; i=$((i+1)); done' \
			"$victim_pid" "$victim_pid" "$victim_pid" "$daemon_dir/metadata_daemon" "$victim_pid" "$victim_pid"
		for zkn in "${zk_node_list[@]}"; do
			node_cmd=$cmd
			if [[ $victim != "$zkn" ]]; then
				node_cmd="ssh -o BatchMode=yes node$victim '$cmd'"
			fi
			node_ctl="$ROUND_DIR/control_zk_node$zkn"
			cat "$ROUND_DIR/control" >"$node_ctl"
			printf 'pid=%s\nkill_cmd=%s\n' "$victim_pid" "$node_cmd" >>"$node_ctl"
			t1_ssh "$zkn" "set -eu; sudo -n rm -f -- $fault_log; tmp=\$(mktemp /tmp/elsm_fault.XXXXXXXX); cat >\"\$tmp\"; mv -T -- \"\$tmp\" $ctl" <"$node_ctl"
		done
		cp -- "$ROUND_DIR/control_zk_node$ctl_node" "$ROUND_DIR/control"
	else
		t1_ssh "$ctl_node" "set -eu; sudo -n rm -f -- $fault_log; tmp=\$(mktemp /tmp/elsm_fault.XXXXXXXX); cat >\"\$tmp\"; mv -T -- \"\$tmp\" $ctl" <"$ROUND_DIR/control"
	fi
	t1_inspect file-op --op "$op" "${file_args[@]}" "${name_args[@]}" --allow-rpc-error >"$ROUND_DIR/file_op.log"
	pattern="^FILE_OP op=$op name=(T1_${scenario}_${round}_[0-9]+[.]sst) zk_path=(/a/b$slot/p$partition/[^ ]+) rpc_ok=0 status="
	[[ $(<"$ROUND_DIR/file_op.log") =~ $pattern ]] || cc_fail_closed "fault RPC was not interrupted"
	name=${BASH_REMATCH[1]} target=${BASH_REMATCH[2]}
	[[ $target == "/a/b$slot/p$partition/$name" ]] || cc_fail_closed "unexpected target path: $target"
	physical=$(awk -F '\t' -v t="$target" '$1==t {print $3}' "$ROUND_DIR/meta_before.tsv")
	if [[ $op == delete ]]; then
		[[ $name == "${name_args[1]}" && $physical == "$name" ]] || cc_fail_closed "delete target physical name mismatch: $target"
	else
		[[ -z $physical ]] || cc_fail_closed "create target already exists: $target"
	fi
}

t1_confirm_crash_and_takeover() {
	local start end expected zkn
	if [[ $point == zk_* ]]; then
		t1_ssh "$ctl_node" "set -e; deadline=\$((SECONDS+5)); while ! sudo -n test -s $fault_log; do ((SECONDS<deadline)) || exit 1; sleep 0.05; done; sudo -n cat $fault_log" >"$ROUND_DIR/fault.log"
		for zkn in "${zk_node_list[@]}"; do
			t1_ssh "$zkn" "sudo -n rm -f -- $ctl"
		done
	else
		t1_ssh "$ctl_node" "set -e; sudo -n rm -f -- $ctl; sudo -n cat $fault_log" >"$ROUND_DIR/fault.log"
	fi
	expected="FAULT_TRIGGERED point=$point hit=1 partition=$partition slot=$slot pid=$victim_pid detail=$name"
	[[ $(<"$ROUND_DIR/fault.log") == "$expected" ]] || cc_fail_closed "fault record mismatch: $point $name"
	t1_ssh "$victim" "deadline=\$((SECONDS+20)); while test -e /proc/$victim_pid; do ((SECONDS<deadline)) || exit 1; sleep 0.1; done"
	start=$(t1_ssh "$ctl_node" "sudo -n date -r $fault_log +%s%3N")
	if [[ $point == zk_* ]]; then
		for zkn in "${zk_node_list[@]}"; do
			t1_ssh "$zkn" "sudo -n rm -f -- $fault_log"
		done
	else
		t1_ssh "$ctl_node" "sudo -n rm -f -- $fault_log"
	fi
	t1_wait_ready 2 "$victim"
	end=$(awk -v p="partition=$partition" -v m="member=${owners[partition]}" \
		'$4==p && $5==m {print substr($3,13,13)}' "$ROUND_DIR/owners.log" | tail -1)
	[[ $end =~ ^[0-9]{13}$ && $start =~ ^[0-9]{13}$ ]] && ((end >= start)) || cc_fail_closed "invalid takeover timestamp"
	recovery_ms=$((end - start))
	printf 'victim=%s partition=%s fault_ms=%s writable_ms=%s\n' "$victim" "$partition" "$start" "$end" >>"$ROUND_DIR/metrics"
}

t1_verify_metadata() {
	local expected=()
	case $scenario in
	create_before_log | create_blobfs_log | create_blobfs | delete_before_zk_log) expected=(--expect equal) ;;
	create_zk_log | create_zk_broadcast) expected=(--expect added --target "$target") ;;
	delete_zk_log | delete_zk_broadcast | delete_blobfs_log | delete_blobfs) expected=(--expect removed --target "$target") ;;
	*) cc_fail_closed "$scenario" ;;
	esac
	t1_inspect metadata-verify --before "$ROUND_DIR/meta_before.tsv" --after "$ROUND_DIR/meta_after.tsv" \
		"${scope[@]}" "${expected[@]}" --proxy-logs "$ROUND_DIR/audit" >"$ROUND_DIR/verify.log"
}

t1_summary() {
	local stage
	printf 'T1\t0\t1\t2\t3\t4\n'
	for stage in "${stages[@]}"; do
		case $stage in create_before_log | delete_before_zk_log) printf '%s' "${stage%%_*}" ;; esac
		if [[ -v passed[$stage] ]]; then printf '\t%s/%s' "${passed[$stage]}" "$ROUNDS"; else printf '\t-'; fi
		case $stage in create_zk_broadcast | delete_blobfs) printf '\n' ;; esac
	done
}
