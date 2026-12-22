#!/usr/bin/env bash

t2_validate() {
	local occupied
	local -A used_nids=()
	[[ -n $base_ip && ${#compute_node_list[@]} == 3 && ${#storage_node_list[@]} == 3 && $copy_cnt == 2 ]] ||
		cc_fail_closed "requires 3-compute, 3-storage, 3-replica profile"
	for occupied in "${compute_node_list[@]}" "${standby_compute_node_list[@]}" "${storage_node_list[@]}"; do
		used_nids[$occupied]=1
	done
	EXTRA_STORAGE=$SPARE_STORAGE
	[[ $EXTRA_STORAGE =~ ^(0|[1-9][0-9]*)$ && ! -v used_nids[$EXTRA_STORAGE] && -s $cluster_profile/$EXTRA_STORAGE.json ]] ||
		cc_fail_closed "invalid spare storage node$EXTRA_STORAGE or missing $cluster_profile/$EXTRA_STORAGE.json"
	local value i
	[[ $SCALES != *$'\n'* ]] || cc_fail_closed "scales must be on a single line"
	read -ra scales <<<"$SCALES"
	((${#scales[@]})) || cc_fail_closed "missing scales"
	for value in "${scales[@]}"; do
		[[ $value =~ ^(0|[1-9][0-9]{0,9})$ ]] && ((value < BATCH)) || cc_fail_closed "scale must be less than batch size: $value"
	done
	IFS=, read -ra ports <<<"$CLIENT_NODE_RPC_PORT_LIST"
	declare -gA endpoints=()
	endpoints[$main_node_id]=$main_node_ip:1912
	for i in "${!secondary_compute_node_list[@]}"; do
		value=${secondary_compute_node_list[i]}
		endpoints[$value]=$base_ip$((value + 1)):${ports[i]}
	done
}

t2_ctl() {
	cc_run 600 "$TOOLS/cluster_ctl.sh" "$@"
}

t2_inspect() {
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run 620 "$BIN/elsm_inspect" "$@" --zk "$zk_server"
}

t2_parse_topology() {
	local line s bdev ip nid
	local -A used=()
	declare -gA slot_owner=()
	active=("${storage_node_list[@]}")
	[[ $1 =~ ^PRIMARY_SLOT=([012])[[:space:]] ]] || cc_fail_closed "invalid primary slot"
	PRIMARY_SLOT=${BASH_REMATCH[1]}
	while IFS= read -r line; do
		if [[ $line =~ ^REPLICA_OWNER\ slot=([012])\ node=([0-9]+)$ ]]; then
			slot_owner[${BASH_REMATCH[1]}]=${BASH_REMATCH[2]}
			continue
		fi
		[[ $line == SLOT_REPLACE* ]] || continue
		[[ $line =~ ^SLOT_REPLACE\ slot=([012])\ gen=[0-9]+\ members=([^:]+):([^,[:space:]]+)$ ]] ||
			cc_fail_closed "invalid slot binding: $line"
		s=${BASH_REMATCH[1]} bdev=${BASH_REMATCH[2]} ip=${BASH_REMATCH[3]}
		[[ $bdev == "${remote_ssd_name_list[s]}" ]] || cc_fail_closed "$line"
		active[s]=''
		for nid in "${storage_node_list[@]}" "$EXTRA_STORAGE"; do
			if [[ $ip == "$base_ip$((nid + 1))" ]]; then active[s]=$nid; fi
		done
	done <<<"$1"
	for nid in "${active[@]}"; do
		[[ -n $nid && ! -v used[$nid] ]] || cc_fail_closed "invalid or duplicate storage disk"
		used[$nid]=1
	done
	for nid in "${storage_node_list[@]}" "$EXTRA_STORAGE"; do
		if [[ ! -v used[$nid] ]]; then spare_nid=$nid; fi
	done
	primary_nid=${active[PRIMARY_SLOT]}
	primary_ip=$base_ip$((primary_nid + 1))
}

t2_topology() {
	local topology
	topology=$(t2_inspect topology --copy-cnt 3)
	printf '%s\n' "$topology" >>"$ROUND_DIR/topology.log"
	t2_parse_topology "$topology"
}

t2_start_cluster() {
	cc_check_network "$EXTRA_STORAGE" >"$GROUP_DIR/network.log" 2>&1
	cc_run 15 "${CC_SSH[@]}" "node$EXTRA_STORAGE" \
		"ip -4 addr show dev $nic_ifname | grep -F 'inet $base_ip$((EXTRA_STORAGE + 1))/24 '" >>"$GROUP_DIR/network.log"
	cc_init_cluster >"$GROUP_DIR/init.log" 2>&1
	printf 'profile=%s main=%s nodes=%s batch=%s scales=%s\n' \
		"$cluster_profile" "$main_node_id" "${cluster_node_list[*]}" "$BATCH" "$SCALES" >"$GROUP_DIR/settings"
	cc_digest T2 "$RECORDS" "$BATCH" "$SCALES" >"$GROUP_DIR/digest"
	sha256sum "$kv_bin"/{kv_log_verify,ycsb_kvlog} YCSB-cpp/workloads/workloada >"$GROUP_DIR/clients.sha256"
	t2_topology
	[[ $spare_nid == "$EXTRA_STORAGE" ]] || cc_fail_closed "unexpected initial spare disk"
}

t2_set_batch() {
	t2_ctl set-replication-batch-size "$1"
	t2_ctl set-post-failover-replication-batch-size "$1"
}

t2_prepare_spare() {
	cc_run 240 "$TOOLS/prepare_add_replica.sh" "$spare_nid" "$PRIMARY_SLOT" --old-ip "$primary_ip" \
		>"$ROUND_DIR/prepare_node$spare_nid.log" 2>&1
}

t2_expect() {
	local reply
	IFS= read -r -t "$2" reply <&"$ctl_out" || cc_fail_closed "timed out waiting for $1"
	printf '%s\n' "$reply" >>"$ROUND_DIR/control.log"
	[[ $reply == "$1 $token" ]] || cc_fail_closed "expected $1, got $reply"
}

t2_run_to_scale() {
	local deadline=$((SECONDS + 1500)) sample before
	before=$(stat -c %s "$kv_log")
	stop_file=$kv_dir/$round.stop
	trap 'touch -- "$stop_file"' EXIT
	cc_ycsb -run -p operationcount=2000000000 -p "kv_log_stop_file=$stop_file" >"$ROUND_DIR/run.log" 2>&1 &
	work_pid=$!
	while ((SECONDS < deadline)); do
		kill -0 "$work_pid" || cc_fail_closed "workload exited before trigger"
		sample=$(cc_run 15 "$TOOLS/cluster_ctl.sh" get-property leveldb.replica-slot-l0-stats "$main_addr")
		printf '%s %s\n' "$EPOCHREALTIME" "$sample"
		[[ " $sample " == *" batch_size=$BATCH "* && $sample =~ failover_scale=([0-9]+) ]] ||
			cc_fail_closed "invalid replication batch_size or failover_scale"
		actual=${BASH_REMATCH[1]}
		if ((actual >= scale)) && { ((scale > 0)) || [[ $(stat -c %s "$kv_log") -gt $before ]]; }; then
			touch -- "$stop_file"
			printf '%s\n' "$sample" >"$ROUND_DIR/trigger"
			wait "$work_pid"
			trap - EXIT
			grep -Fxq 'Run failed_operations(ops): 0' "$ROUND_DIR/run.log"
			[[ $(stat -c %s "$kv_log") -gt $before ]] || cc_fail_closed "KV log did not advance"
			grep -Eq '^Run operations\(ops\): [1-9][0-9]*$' "$ROUND_DIR/run.log"
			return
		fi
		sleep 0.1
	done
	cc_fail_closed "timed out waiting for scale $scale"
}

t2_trigger_freeze() (
	local line death=0 pid input output
	coproc DEATH {
		cc_run 75 bash -euc 'source "$1/kill_nodes.sh"; kill_primary_target_stream_on_node "$2" "$3" "$4"' \
			bash "$TOOLS" "$primary_nid" "$token" "$TARGET" 2>&1
	}
	pid=$DEATH_PID
	exec {input}>&"${DEATH[1]}" {output}<&"${DEATH[0]}"
	while IFS= read -rt 60 line <&"$output"; do
		printf '%s\n' "$line" >>"$ROUND_DIR/kill.log"
		if [[ $line == "KILL_DEATH_TOKEN token=$token node=$primary_nid "* ]]; then
			death=1
			printf 'GO %s\n' "$token" >&"$ctl_in"
			t2_expect FREEZE_OK 15
			printf 'FREEZE_ACK %s\n' "$token" >&"$input" || true
		fi
	done
	exec {input}>&- {output}<&-
	wait "$pid"
	((death)) || cc_fail_closed "missing storage death confirmation"
)

t2_trigger_fault() {
	local start owner bdev port
	t2_topology
	owner=${replica_slot_owner_list[0]}
	bdev=${remote_ssd_name_list[PRIMARY_SLOT]}
	port=${endpoints[$owner]##*:}
	token=t2_${BASHPID}_${round}_${RANDOM}
	coproc CONTROL {
		cc_run 4200 "$TOOLS/cluster_ctl.sh" armed-failover-recover "$token" \
			"$bdev=$base_ip$((spare_nid + 1))" "$bdev=$primary_ip" "$base_ip$((owner + 1))" "$port" \
			"nqn.2016-06.io.spdk:cnode${storage_node_list[PRIMARY_SLOT]}" "$nvmf_trsvcid" "$PRIMARY_SLOT" \
			2>>"$ROUND_DIR/control.log"
	}
	ctl_pid=$CONTROL_PID
	exec {ctl_in}>&"${CONTROL[1]}" {ctl_out}<&"${CONTROL[0]}"
	t2_expect READY 30
	kill -0 "$ctl_pid"
	start=${EPOCHREALTIME/./}
	t2_trigger_freeze
	t2_expect APPLY_OK 1800
	t2_expect ADD_STAGE0_OK 1800
	promote_ms=$(((${EPOCHREALTIME/./} - start) / 1000))
	printf -v recovery_sec '%d.%03d' "$((promote_ms / 1000))" "$((promote_ms % 1000))"
	rm -- "$stop_file"
}

t2_attach_sources() {
	local i rpc cmd bdevs
	printf -v rpc '%q -s /tmp/nvmf_target.sock' "$REPO_ROOT/scripts/rpc.py"
	cmd='set -e; '
	for i in "${!active[@]}"; do
		((i != PRIMARY_SLOT)) || continue
		cmd+="timeout 25 $rpc bdev_nvme_attach_controller -b ${remote_ssd_name_list[i]%n1} -t RDMA -f IPv4 -a $base_ip$((active[i] + 1)) -s $nvmf_trsvcid -n nqn.2016-06.io.spdk:cnode${storage_node_list[i]} -l 0 -o 0 >&2; "
	done
	cmd+="timeout 20 $rpc bdev_wait_for_examine >&2; timeout 20 $rpc bdev_get_bdevs"
	bdevs=$(cc_run 105 "${CC_SSH[@]}" "node$spare_nid" "bash -c $(printf %q "$cmd")")
	printf '%s\n' "$bdevs"
	for i in "${!active[@]}"; do
		((i == PRIMARY_SLOT)) || [[ $bdevs == *"\"${remote_ssd_name_list[i]}\""* ]] || cc_fail_closed "missing replication source"
	done
}

t2_rebuild_third_replica() {
	local old=$PRIMARY_SLOT replacement=$spare_nid dead=$primary_nid
	t2_attach_sources >"$ROUND_DIR/attach.log" 2>&1
	printf 'ADD_STAGE1_GO %s\n' "$token" >&"$ctl_in"
	exec {ctl_in}>&-
	t2_expect ADD_STAGE1_OK 1800
	exec {ctl_out}<&-
	wait "$ctl_pid"
	t2_topology
	[[ $PRIMARY_SLOT != "$old" && ${active[old]} == "$replacement" && $spare_nid == "$dead" ]] ||
		cc_fail_closed "unexpected topology after replica rebuild"
	new_slot=$old
	local owner=${slot_owner[$new_slot]:?missing new replica owner}
	owner_addr=${endpoints[$owner]:?unknown replica owner endpoint}
	printf 'slot=%s owner_addr=%s node=%s\n' "$new_slot" "$owner_addr" "$replacement" >>"$ROUND_DIR/topology.log"
}

t2_wait_converged() {
	{
		cc_wait_replicas
		t2_inspect gc --wait-converged --timeout-sec 600 --poll-ms 1000 --stable-samples 3
	} >>"$ROUND_DIR/convergence.log" 2>&1
}

t2_archive_and_cleanup() {
	[[ $(cc_digest T2 "$RECORDS" "$BATCH" "$SCALES") == "$(<"$GROUP_DIR/digest")" ]] || cc_fail_closed "group digest changed during run"
	sha256sum -c "$GROUP_DIR/clients.sha256"
	cc_archive_and_cleanup "$LABEL" >"$GROUP_DIR/archive.log" 2>&1
	sha256sum "$GROUP_DIR"/{summary.tsv,archive/manifest.txt} "$GROUP_DIR"/round_*/{verdict.tsv,trigger,run.log,verify-*.log,control.log} >"$GROUP_DIR/checksums"
}
