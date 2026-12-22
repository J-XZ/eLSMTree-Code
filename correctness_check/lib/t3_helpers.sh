#!/usr/bin/env bash

t3_inspect() {
	local limit=${inspect_timeout:-120}
	((limit > 0)) || cc_fail_closed "VT inspection timed out"
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run "$limit" "$BIN/elsm_inspect" "$@" --zk "$zk_server"
}

t3_validate() {
	[[ -n $base_ip && ${#compute_node_list[@]} == 3 && ${#storage_node_list[@]} == 3 &&
		$copy_cnt == 2 && ${#secondary_compute_node_list[@]} -ge 1 ]] ||
		cc_fail_closed "requires 3-compute, 3-storage, 3-replica profile with secondary compute nodes"
	[[ -z $SCAN_NODE || " ${secondary_compute_node_list[*]} " == *" $SCAN_NODE "* ]] ||
		cc_fail_closed "node$SCAN_NODE is not a secondary compute node"
	[[ -x YCSB-cpp/build/ycsb ]] || cc_fail_closed "missing YCSB-cpp/build/ycsb"
	expected_slots=$((copy_cnt + 1))
}

t3_select_scan_node() {
	local index=$((($1 - 1) % ${#secondary_compute_node_list[@]}))
	scan_nid=${SCAN_NODE:-${secondary_compute_node_list[index]}}
}

t3_cleanup_bg() {
	local pid
	touch -- "$stop" "$armed" || true
	for pid in "$scan_pid" "$update_pid"; do
		[[ -n $pid ]] || continue
		kill -TERM "$pid" 2>/dev/null || true
		wait "$pid" 2>/dev/null || true
	done
}

t3_start_cluster() {
	cc_check_network >"$GROUP_DIR/network.log" 2>&1
	cc_init_cluster >"$GROUP_DIR/init.log" 2>&1
	cc_kv_begin
	printf 'profile=%s main=%s nodes=%s scan_node=%s\n' \
		"$cluster_profile" "$main_node_id" "${cluster_node_list[*]}" "$scan_nid" >>"$GROUP_DIR/settings"
	cc_digest T3 "$RECORDS" "$scan_nid" >"$GROUP_DIR/digest"
	sha256sum "$kv_bin/ycsb_kvlog" YCSB-cpp/build/ycsb YCSB-cpp/workloads/workload{a,e} >"$GROUP_DIR/clients.sha256"
}

t3_load() {
	local topology
	cc_kv_load
	cc_wait_replicas >>"$ROUND_DIR/init.log" 2>&1
	t3_inspect gc --wait-converged --timeout-sec 120 --poll-ms 500 --stable-samples 3 >>"$ROUND_DIR/init.log" 2>&1
	topology=$(t3_inspect topology --copy-cnt "$expected_slots")
	printf '%s\n' "$topology" >"$ROUND_DIR/topology.log"
	[[ $topology =~ ^PRIMARY_SLOT=([012])[[:space:]] ]] || cc_fail_closed "invalid primary slot"
	primary_slot=${BASH_REMATCH[1]}
}

t3_start_scan_and_updates() {
	local deadline
	local -a args=(-P YCSB-cpp/leveldb/leveldb.properties -threads 1 -p "elsm.main_addr=$main_addr"
		-p "kYcsbCpuCores=$primary_compute_node_ycsb_core_list" -p requestdistribution=uniform
		-p "recordcount=$RECORDS" -p operationcount=2000000000)
	ready=$ROUND_DIR/scan.ready
	armed=$ROUND_DIR/scan.armed
	stop=$ROUND_DIR/update.stop
	scan_pid='' update_pid=''
	trap t3_cleanup_bg EXIT

	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		numactl "${MAIN_YCSB_NUMACTL_ARGS[@]}" "$kv_bin/ycsb_kvlog" -run -db leveldb \
		-P YCSB-cpp/workloads/workloade "${args[@]}" -p scanproportion=1 -p insertproportion=0 \
		-p "kv_log_scan_expect_path=$kv_log" -p "kv_log_snapshot_ready_file=$ready" \
		-p "kv_log_crash_armed_file=$armed" >"$ROUND_DIR/scan.log" 2>&1 &
	scan_pid=$!
	deadline=$((SECONDS + 60))
	until [[ -s $ready && $(<"$ready") =~ ^[1-9][0-9]*$ ]]; do
		kill -0 "$scan_pid" && ((SECONDS < deadline)) || cc_fail_closed "snapshot scan not ready"
		sleep 0.1
	done
	kill -0 "$scan_pid"

	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		numactl "${MAIN_YCSB_NUMACTL_ARGS[@]}" YCSB-cpp/build/ycsb -run -db leveldb \
		-P YCSB-cpp/workloads/workloada "${args[@]}" -p "run_stop_file=$stop" >"$ROUND_DIR/update.log" 2>&1 &
	update_pid=$!
}

t3_wait_vts_blocked() {
	local deadline=$((SECONDS + 300)) count remaining
	ops_at_vt=''
	while ((SECONDS < deadline)); do
		kill -0 "$scan_pid"
		kill -0 "$update_pid"
		if [[ -n $ops_at_vt ]]; then
			count=$(<"$ready")
			if [[ $count =~ ^[1-9][0-9]*$ ]] && ((count >= ops_at_vt + 2)); then return; fi
		else
			remaining=$((deadline - SECONDS))
			inspect_timeout=$((remaining < 120 ? remaining : 120)) t3_inspect dump-vt >"$ROUND_DIR/vt_before_crash.txt"
			if awk -F '[ =]' -v slot="$primary_slot" -v prefix="cn_${scan_nid}_" '
                $1=="VT_SLOT" && $7==slot {applied=$13; seen=1}
                $1=="VT_HOLDER" && $3==slot && index($5,prefix)==1 {target_floor=$7; held=1}
                $1=="VT_ENTRY" && $3==slot && $7=="committed" && $9>0 &&
                    seen && held && $5>applied && $5>target_floor {blocked=1}
                END {exit !blocked}' "$ROUND_DIR/vt_before_crash.txt"; then
				ops_at_vt=$(<"$ready")
				[[ $ops_at_vt =~ ^[1-9][0-9]*$ ]] || cc_fail_closed "invalid scan op count"
				printf 'ops_at_vt=%s\n' "$ops_at_vt" >>"$ROUND_DIR/settings"
			fi
		fi
		sleep 0.2
	done
	cc_fail_closed "timed out waiting for two verified scans while VT is blocked"
}

t3_crash_and_verify_scan() {
	local deadline update_rc=0 scan_rc=0
	touch -- "$armed"
	cc_run 90 bash -euc '
        source "$1/kill_nodes.sh"
        XZ_KILL_WAIT=until_dead kill_process_in_all_node 1 "$2" eLSM_daemon
        verify_process_absent_in_all_node 1 "$2" eLSM_daemon
    ' bash "$TOOLS" "$scan_nid" >"$ROUND_DIR/kill.log" 2>&1
	fault_start_ms=$(date +%s%3N)
	[[ $(grep -c '^KILL_TRACE event=signal_sent .* comm=eLSM_daemon ' "$ROUND_DIR/kill.log") == 1 ]] &&
		! grep -q 'warning: kill -KILL' "$ROUND_DIR/kill.log" || cc_fail_closed "unexpected fault injection kill"

	touch -- "$stop"
	deadline=$((SECONDS + 5))
	while kill -0 "$update_pid" 2>/dev/null; do
		if ((SECONDS >= deadline)); then
			kill -TERM "$update_pid" 2>/dev/null || true
			break
		fi
		sleep 0.1
	done
	wait "$update_pid" || update_rc=$?
	update_pid=''

	deadline=$((SECONDS + 60))
	while kill -0 "$scan_pid" 2>/dev/null; do
		((SECONDS < deadline)) || cc_fail_closed "snapshot scan exit timed out"
		sleep 0.1
	done
	wait "$scan_pid" || scan_rc=$?
	scan_pid=''
	trap - EXIT
	printf 'update_rc=%s scan_rc=%s\n' "$update_rc" "$scan_rc" >>"$ROUND_DIR/settings"
	((update_rc == 0 || update_rc == 4 || update_rc > 128)) || cc_fail_closed "unexpected update exit code: $update_rc"
	((scan_rc == 0)) || cc_fail_closed "unexpected scan exit code: $scan_rc"
	awk -F '[ =]' -v min="$((ops_at_vt + 2))" '
        /^KV_LOG_SNAPSHOT_SCAN_SUMMARY verified_ops=[0-9]+ mismatches=0 pre_crash_errors=0 crash_interrupted=1$/ && $3>=min {ok++}
        END {exit (ok!=1)}' "$ROUND_DIR/scan.log" || cc_fail_closed "snapshot scan verification failed"
}

t3_recover_and_verify_vt() {
	local deadline elapsed
	cc_run 600 "$TOOLS/cluster_ctl.sh" fail-compute "$scan_nid" >"$ROUND_DIR/recover.log" 2>&1
	cc_wait_replicas >>"$ROUND_DIR/recover.log" 2>&1
	t3_inspect gc --wait-converged --timeout-sec 120 --poll-ms 500 --stable-samples 3 >>"$ROUND_DIR/recover.log" 2>&1
	deadline=$((SECONDS + 15))
	while ((SECONDS < deadline)); do
		inspect_timeout=$((deadline - SECONDS)) t3_inspect dump-vt >"$ROUND_DIR/vt_after_recovery.txt"
		if awk -F '[ =]' -v n="$expected_slots" -v node="$scan_nid" '
            $1=="VT_SLOT" {
                slots++
                if (NF==15 && $9==$11 && $11==$13 && $13==$15) aligned[$7]++
            }
            $1=="VT_HOLDER" && $5 ~ ("^(cn|slot_owner)_" node "_") {bad=1}
            $1=="VT_SUMMARY" {
                if (NF!=9 || $7!=0 || $9!=0) bad=1
                summaries[$3]++
            }
            END {
                for (i=0;i<n;i++) if (aligned[i]!=1 || summaries[i]!=1) bad=1
                exit (bad || slots!=n)
            }' "$ROUND_DIR/vt_after_recovery.txt"; then
			elapsed=$(($(date +%s%3N) - fault_start_ms))
			printf -v recovery_sec '%d.%03d' "$((elapsed / 1000))" "$((elapsed % 1000))"
			return
		fi
		sleep 0.5
	done
	cc_fail_closed "failed-node references not cleared or replica slots not converged"
}
