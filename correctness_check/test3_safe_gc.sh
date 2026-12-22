#!/usr/bin/env bash
set -Eeuo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
source "$here/lib/common.sh"
source "$here/lib/t3_helpers.sh"

cc_parse_args t3 '' "$@"
export ELSMTREE_FAULT_INJECTION_BIN=0
cc_load_profile
t3_validate
cc_kv_setup

for ((round = 1; round <= ROUNDS; round++)); do
	t3_select_scan_node "$round"
	cc_begin_group "T3_round_${round}"
	t3_start_cluster
	t3_load

	t3_start_scan_and_updates
	t3_wait_vts_blocked
	t3_crash_and_verify_scan
	t3_recover_and_verify_vt

	cc_record_verdict T3 "$round" "node${scan_nid}" PASS PASS PASS "$recovery_sec" "$ROUND_DIR"
	cc_archive_and_cleanup "$LABEL"
	cc_kv_cleanup
done

cc_print_summary T3
