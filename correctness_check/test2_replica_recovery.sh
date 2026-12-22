#!/usr/bin/env bash
set -Eeuo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source "$here/lib/common.sh"
source "$here/lib/t2_helpers.sh"

cc_parse_args t2 '' "$@"
export ELSMTREE_FAULT_INJECTION_BIN=0
cc_load_profile
t2_validate
cc_kv_setup
cc_begin_group T2
t2_start_cluster
cc_kv_begin

t2_set_batch "$BATCH"
# shellcheck disable=SC2119
cc_kv_load
cc_wait_replicas >>"$GROUP_DIR/init.log" 2>&1
t2_prepare_spare

summary=$GROUP_DIR/summary.tsv
printf 'scale\tactual\tpromote_ms\tadd_ms\tprimary\treplica\tslot\towner\n' >"$summary"
round=0
for scale in "${scales[@]}"; do
	round=$((round + 1))
	ROUND_DIR=$GROUP_DIR/round_$round
	mkdir "$ROUND_DIR"
	t2_run_to_scale >"$ROUND_DIR/scale.log" 2>&1
	t2_trigger_fault
	cc_kv_verify verify-primary --main-addr "$main_addr"

	start_ms=$(date +%s%3N)
	t2_rebuild_third_replica
	t2_wait_converged
	add_ms=$(($(date +%s%3N) - start_ms))
	cc_kv_verify verify-replica --owner-addr "$owner_addr" --slot "$new_slot"

	cc_record_verdict T2 "$round" "backlog_$scale" PASS PASS PASS "$recovery_sec" "$ROUND_DIR"
	printf '%s\t%s\t%s\t%s\tPASS\tPASS\t%s\t%s\n' \
		"$scale" "$actual" "$promote_ms" "$add_ms" "$new_slot" "$owner_addr" >>"$summary"
	if ((round < ${#scales[@]})); then t2_prepare_spare; fi
done

cat "$summary"
t2_archive_and_cleanup
cc_kv_cleanup
