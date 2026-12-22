#!/usr/bin/env bash
set -Eeuo pipefail
REPO_ROOT=$(cd -- "${BASH_SOURCE[0]%/*}/../.." && pwd -P)
TOOLS=$REPO_ROOT/xz_run_new/tools
BIN=$REPO_ROOT/build/leveldb_new/build
TARGET=$REPO_ROOT/my-nvmf-target/build/my_nvmf_target
export ELSMTREE_REBUILD_CODE=${ELSMTREE_REBUILD_CODE:-0}

cc_run() {
	timeout -k 5 "$@"
}

cc_fail_closed() {
	trap - ERR
	if [[ -d ${ROUND_DIR:-} ]]; then
		printf 'FAIL %s\n' "$*" >>"$ROUND_DIR/failure.log"
	fi
	printf 'FAIL %s evidence=%s (preserved; stopping)\n' "$*" "${ROUND_DIR:-${EVIDENCE_DIR:-none}}" >&2
	exit 1
}

cc_parse_args() {
	local suite=$1 choices=$2 opt value
	shift 2
	CASE=all ROUNDS='' SEED=20261213 RESUME=0 EVIDENCE_DIR=''
	SPARE_STORAGE=${ELSMTREE_SPARE_STORAGE_NODE:-}
	local -a options=(
		"  --profile DIR     required, cluster profile dir (or ELSMTREE_CLUSTER_PROFILE)"
	)
	if [[ $suite == t2 ]]; then
		RECORDS=5000000 BATCH=10000 SCALES='0 1000 2000 3000 4000 5000 6000 7000 8000 9000'
		options+=("  --spare-storage N required, spare storage node ID (or ELSMTREE_SPARE_STORAGE_NODE)"
			"  --records N       initial key count (default $RECORDS)"
			"  --batch N         replication batch size (default $BATCH)"
			"  --scales \"N ...\"  failover backlog targets (default $SCALES)")
	elif [[ $suite == t1 ]]; then
		RECORDS=200000 ROUNDS=3
		options+=("  --rounds N        rounds per fault point (default $ROUNDS)"
			"  --seed S          fault selection seed (default $SEED)"
			"  --records N       preload keys per group (default $RECORDS)")
	elif [[ $suite == t3 ]]; then
		RECORDS=300000 ROUNDS=1 SCAN_NODE=''
		options+=("  --rounds N        test rounds (default $ROUNDS)"
			"  --records N       preload keys per round (default $RECORDS)"
			"  --scan-node N     secondary compute node ID (default round-robin)")
	fi
	if [[ $suite == t1 ]]; then
		options=("  --case $choices  default all" "${options[@]}" "  --resume          skip passed groups with intact evidence and matching digest")
	fi
	if [[ $suite != t1 ]]; then
		KV_LOG_DIR=/dev/shm/elsm_kv_log
		options+=("  --kv-log-dir DIR  default $KV_LOG_DIR")
	fi
	while (($#)); do
		opt=$1
		shift
		case $opt in
		--help)
			printf '%s\n' "Usage: $0 [options]" \
				"${options[@]}" \
				"  --evidence-dir DIR  default /tmp/elsm_correctness_evidence/${suite}_<timestamp>" \
				"Note: running this test initializes and formats the experimental NVMe disks."
			exit 0
			;;
		--resume)
			[[ $suite == t1 ]] || cc_fail_closed "$opt"
			RESUME=1
			continue
			;;
		--rounds) [[ $suite == t1 || $suite == t3 ]] || cc_fail_closed "$opt" ;;
		--scan-node) [[ $suite == t3 ]] || cc_fail_closed "$opt" ;;
		--case | --seed) [[ $suite == t1 ]] || cc_fail_closed "$opt" ;;
		--batch | --scales | --spare-storage) [[ $suite == t2 ]] || cc_fail_closed "$opt" ;;
		--kv-log-dir) [[ $suite != t1 ]] || cc_fail_closed "$opt" ;;
		--records | --evidence-dir | --profile) ;;
		*) cc_fail_closed "unknown option: $opt" ;;
		esac
		value=${1:-}
		[[ -n $value && $value != --* ]] || cc_fail_closed "missing value for $opt"
		shift
		case $opt in
		--case)
			[[ "|$choices|" == *"|$value|"* && $value != *'|'* ]] || cc_fail_closed "invalid case: $value"
			CASE=$value
			;;
		--evidence-dir) EVIDENCE_DIR=$value ;;
		--profile) export ELSMTREE_CLUSTER_PROFILE=$value ;;
		--kv-log-dir) KV_LOG_DIR=$(realpath -m -- "$value") ;;
		--scales) SCALES=$value ;;
		*)
			[[ $value =~ ^(0|[1-9][0-9]{0,9})$ ]] && ((value <= 2147483647)) &&
				[[ $opt == --seed || $opt == --spare-storage || $opt == --scan-node || $value != 0 ]] ||
				cc_fail_closed "invalid option value: $opt $value"
			opt=${opt#--}
			opt=${opt//-/_}
			printf -v "${opt^^}" '%s' "$value" 2>/dev/null || cc_fail_closed "$opt"
			;;
		esac
	done
	[[ -n ${ELSMTREE_CLUSTER_PROFILE:-} ]] || cc_fail_closed "specify cluster profile via --profile DIR or ELSMTREE_CLUSTER_PROFILE"
	if [[ $suite == t2 ]]; then
		[[ -n ${SPARE_STORAGE:-} ]] || cc_fail_closed "specify spare storage node via --spare-storage N or ELSMTREE_SPARE_STORAGE_NODE"
	fi
	RNG=$SEED
	if ((RESUME)); then
		[[ -d $EVIDENCE_DIR ]] || cc_fail_closed "--resume requires an existing --evidence-dir"
	fi
	printf -v stamp '%(%Y%m%dT%H%M%S)T' -1
	EVIDENCE_DIR=${EVIDENCE_DIR:-/tmp/elsm_correctness_evidence/${suite}_${stamp}_$$}
	trap 'cc_fail_closed "rc=$? line=$LINENO cmd=$BASH_COMMAND"' ERR
	EVIDENCE_DIR=$(cc_run 5 realpath -m -- "$EVIDENCE_DIR")
	[[ $EVIDENCE_DIR != "$REPO_ROOT/xz_run_new/"* && $EVIDENCE_DIR != *[$'\t\n']* ]] || cc_fail_closed "invalid evidence dir"
	cc_run 10 mkdir -p -- "$EVIDENCE_DIR"
	ENTRY=$(cc_run 5 realpath -- "$0")
	cd "$REPO_ROOT"
}

cc_random() {
	RNG=$(((1103515245 * RNG + 12345) & 2147483647))
	RANDOM_INDEX=$((RNG % $1))
}

cc_load_profile() {
	local vars
	vars=$(cc_run 30 bash -euc '
        source "$1/load_config.sh" >&2
        declare -p controller_node_id primary_compute_node_ycsb_core_list cluster_profile base_ip nic_ifname main_node_id main_node_ip zk_server zk_node_list zk_port \
          storage_node_list remote_ssd_name_list replica_slot_owner_list secondary_compute_node_list \
          cluster_node_list standby_compute_node_list CLIENT_NODE_RPC_PORT_LIST nvmf_trsvcid \
          XZ_LOCAL_RSYNC_SSH MAIN_YCSB_NUMACTL_ARGS CLUSTER_RUNTIME_P_ARR client_cnt \
          keyspace_example_file SPDK_RUNTIME_LIBRARY_PATH build_type ZK_HOME compute_node_list metadata_daemon_grpc_port blobfs_partition_count copy_cnt
    ' bash "$TOOLS")
	eval "${vars//declare /declare -g }"
	read -ra CC_SSH <<<"$XZ_LOCAL_RSYNC_SSH"
}

cc_check_network() {
	local nid ip addr rest route
	for nid in "${cluster_node_list[@]}" "${standby_compute_node_list[@]}" "$@"; do
		ip=$base_ip$((nid + 1))
		addr=$(cc_run 5 getent ahostsv4 "node$nid")
		while read -r addr rest; do
			[[ $addr == "$ip" ]] || cc_fail_closed "node$nid IP mismatch"
		done <<<"$addr"
		route=$(cc_run 5 ip -4 route get "$ip")
		[[ " $route " == *" dev $nic_ifname "* || $route == "local $ip dev lo "* ]] ||
			cc_fail_closed "node$nid not routed via experimental NIC"
	done
	cc_run 60 "$TOOLS/check_experiment_cluster.sh" topology
}

cc_digest() {
	{
		printf '%s\n' "$@" "$SEED" "$build_type" "${MAIN_YCSB_NUMACTL_ARGS[@]}" "${CLUSTER_RUNTIME_P_ARR[@]}"
		cc_run 90 sha256sum "$BIN"/{eLSM_daemon,metadata_daemon,cluster_ctl,elsm_inspect} \
			"$TARGET" "$cluster_profile"/*.{sh,json} "$cluster_profile/../hardware.sh" \
			"$keyspace_example_file" YCSB-cpp/leveldb/leveldb.properties "$TOOLS"/*.sh correctness_check/lib/*.sh "$ENTRY"
	} | cc_run 100 sha256sum
}

cc_begin_group() {
	LABEL=$1
	GROUP_DIR=$EVIDENCE_DIR/$LABEL
	ROUND_DIR=$GROUP_DIR
	SKIP=0
	if [[ -e $GROUP_DIR ]]; then
		((RESUME)) && [[ -s $GROUP_DIR/pass && -s $GROUP_DIR/archive/manifest.txt ]] ||
			cc_fail_closed "existing or incomplete group: $LABEL"
		local digest
		digest=$(cc_digest "$@")
		[[ $(<"$GROUP_DIR/pass") == "$digest" ]] || cc_fail_closed "digest mismatch for $LABEL"
		[[ -s $GROUP_DIR/checksums && -s $EVIDENCE_DIR/verdicts.tsv ]] || cc_fail_closed "missing resume evidence"
		cc_run 60 sha256sum --check --status "$GROUP_DIR/checksums"
		cc_run 10 awk 'NR==FNR {v[$0]=1; next} !($0 in v) {exit 1}' "$EVIDENCE_DIR/verdicts.tsv" "$GROUP_DIR"/round_*/verdict.tsv
		SKIP=1
		printf 'SKIP %s\n' "$LABEL"
		return
	fi
	cc_run 10 mkdir -- "$GROUP_DIR"
}

cc_init_cluster() {
	if [[ -d xz_run_new/tmp && -z ${CC_ARCHIVED:-} ]]; then
		local previous
		previous=$(cc_run 240 "$TOOLS/archive_experiment.sh" "before_$LABEL")
		previous=${previous##*archive=}
		[[ $previous == "$REPO_ROOT/xz_run_new/results/"* && -s $previous/manifest.txt ]] ||
			cc_fail_closed "incomplete prior archive"
		cc_run 300 cp -a -- "$previous" "$GROUP_DIR/previous"
	fi
	CC_ARCHIVED=''
	cc_run 240 ./xz_run_new/init_on_node0.sh
	cc_run 120 "$TOOLS/check_experiment_cluster.sh" binaries
}

cc_stop_cluster() {
	cc_run 120 "$TOOLS/stop_experiment_cluster.sh" all
}

cc_archive_and_cleanup() {
	local label=$1 result archive
	result=$(cc_run 240 "$TOOLS/archive_experiment.sh" "$label")
	printf '%s\n' "$result"
	archive=${result##*archive=}
	[[ $archive == "$REPO_ROOT/xz_run_new/results/"* && -s $archive/manifest.txt ]] || cc_fail_closed "incomplete archive"
	cc_run 300 cp -a -- "$archive" "$EVIDENCE_DIR/$label/archive"
	if [[ -n ${EXTRA_STORAGE:-} ]]; then
		cc_run 5 grep -Fxq "$EXTRA_STORAGE" xz_run_new/tmp/watch_extra_nvmf_hosts
		cc_run 60 rsync -sa -e "$XZ_LOCAL_RSYNC_SSH" \
			"node$EXTRA_STORAGE:$REPO_ROOT/xz_run_new/tmp/nvmf_target.txt" "$GROUP_DIR/node$EXTRA_STORAGE.log"
	fi
	cc_stop_cluster
	cc_run 120 "$TOOLS/cleanup_experiment_tmp.sh" --apply
	CC_ARCHIVED=1
}

cc_record_verdict() {
	printf 'VERDICT test=%s round=%s case=%s data=%s state=%s recovery=%s recovery_sec=%s evidence=%s\n' "$@"
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$@" >>"$EVIDENCE_DIR/verdicts.tsv"
	if [[ -n ${ROUND_DIR:-} ]]; then
		printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$@" >"$ROUND_DIR/verdict.tsv"
	fi
}

cc_print_summary() {
	cc_run 10 awk -F '\t' -v test="$1" '
        $1==test {
            if (!n[$3]++) keys[++k]=$3
            ok[$3]+=($4=="PASS" && $5=="PASS" && $6=="PASS")
            sec[$3]+=$7; total++; passed+=($4=="PASS" && $5=="PASS" && $6=="PASS")
        }
        END {
            printf "%s  %-18s %-12s %s\n",test,"case","PASS/total","avg recovery(s)"
            for(i=1;i<=k;i++){
                c=keys[i]; printf "      %-18s %-12s %.3f\n",c,ok[c] "/" n[c],sec[c]/n[c]
            }
            printf "%s  total=%d passed=%d failed=%d\n",test,total,passed,total-passed
        }' "$EVIDENCE_DIR/verdicts.tsv"
}

cc_kv_setup() {
	[[ $main_node_id == "$controller_node_id" && $build_type == Release && $ELSMTREE_REBUILD_CODE == 0 ]] ||
		cc_fail_closed "run on profile main (node$main_node_id) with deployed Release binaries"
	unset ELSM_ZK_FAULT_CONTROL_FILE
	main_addr=$main_node_ip:1912
	kv_bin=$REPO_ROOT/YCSB-cpp/build_kvlog
	local -x LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
	local binary deps
	for binary in "$kv_bin"/{ycsb_kvlog,kv_log_verify}; do
		[[ -x $binary ]] || cc_fail_closed "missing binary: $binary"
		deps=$(ldd "$binary")
		[[ $deps != *"not found"* ]] || cc_fail_closed "$deps"
	done
	mkdir -p -- "$KV_LOG_DIR"
}

cc_kv_begin() {
	kv_dir=$(mktemp -d "$KV_LOG_DIR/$LABEL.XXXXXXXX")
	kv_log=$kv_dir/kv.log
	printf 'kv_log=%s main_addr=%s records=%s\n' "$kv_log" "$main_addr" "$RECORDS" >>"$GROUP_DIR/settings"
}

cc_ycsb() {
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run 1800 numactl "${MAIN_YCSB_NUMACTL_ARGS[@]}" "$kv_bin/ycsb_kvlog" \
		-db leveldb -P YCSB-cpp/workloads/workloada -P YCSB-cpp/leveldb/leveldb.properties \
		-threads 12 -p "elsm.main_addr=$main_addr" -p "kYcsbCpuCores=$primary_compute_node_ycsb_core_list" \
		-p "recordcount=$RECORDS" -p "kv_log_path=$kv_log" -p readproportion=0.5 -p updateproportion=0.5 "$@"
}

cc_kv_load() {
	cc_ycsb -load "$@" >"$ROUND_DIR/load.log" 2>&1
	grep -Fxq "Load operations(ops): $RECORDS" "$ROUND_DIR/load.log"
	[[ -s $kv_log ]] || cc_fail_closed "missing KV log"
}

cc_wait_replicas() {
	cc_run 600 "$TOOLS/cluster_ctl.sh" wait-compaction-idle
	cc_run 120 "$TOOLS/cluster_ctl.sh" flush-pending-replication 60000
}

cc_kv_verify() {
	local mode=$1 expected=KV_LOG_VERIFY_PRIMARY_PASS
	shift
	if [[ $mode == verify-replica ]]; then expected="KV_LOG_VERIFY_REPLICA_PASS slot=$new_slot"; fi
	LD_LIBRARY_PATH="$SPDK_RUNTIME_LIBRARY_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
		cc_run 1500 numactl "${MAIN_YCSB_NUMACTL_ARGS[@]}" "$kv_bin/kv_log_verify" \
		--mode "$mode" "$@" --kv-log "$kv_log" >"$ROUND_DIR/$mode.log" 2>&1
	grep -Fq "$expected checked=$RECORDS log_entries=" "$ROUND_DIR/$mode.log"
}

cc_kv_cleanup() {
	rm -- "$kv_log"
	rmdir -- "$kv_dir"
}
