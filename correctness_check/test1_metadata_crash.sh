#!/usr/bin/env bash
set -Eeuo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source "$here/lib/common.sh"
source "$here/lib/t1_helpers.sh"

stages=(create_before_log create_blobfs_log create_blobfs create_zk_log create_zk_broadcast
	delete_before_zk_log delete_zk_log delete_zk_broadcast delete_blobfs_log delete_blobfs)
declare -A points=(
	[create_before_log]=blobfs_create_before_log
	[create_blobfs_log]=blobfs_create_log
	[create_blobfs]=blobfs_create_after_blobfs_before_zk
	[create_zk_log]=zk_create_log
	[create_zk_broadcast]=blobfs_create_after_zk_before_reply
	[delete_before_zk_log]=blobfs_delete_before_zk_log
	[delete_zk_log]=zk_delete_log
	[delete_zk_broadcast]=blobfs_delete_after_zk_before_blobfs
	[delete_blobfs_log]=blobfs_delete_log
	[delete_blobfs]=blobfs_delete_after_blobfs_before_reply
)
cc_parse_args t1 "all|create|delete|$(
	IFS='|'
	echo "${stages[*]}"
)" "$@"
cc_load_profile
t1_defaults T1 3 200000
declare -A passed=()

for scenario in "${stages[@]}"; do
	case_index=$((case_index + 1))
	[[ $CASE == all || $CASE == "$scenario" || $CASE == "${scenario%%_*}" ]] || continue
	point=${points[$scenario]}
	t1_prepare_group
	if ((SKIP)); then
		passed[$scenario]=$ROUNDS
		continue
	fi
	t1_start_cluster
	t1_preload
	for ((round = 1; round <= ROUNDS; round++)); do
		t1_begin_round
		t1_select_target
		t1_metadata_snapshot before
		t1_trigger_fault
		t1_confirm_crash_and_takeover
		t1_restart_proxies_for_audit
		t1_metadata_snapshot after
		t1_verify_metadata
		t1_record_verdict
		passed[$scenario]=$round
	done
	t1_archive_and_cleanup
done
t1_summary
