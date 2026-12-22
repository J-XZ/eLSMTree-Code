#!/usr/bin/env bash

# Fast, non-destructive gate for ordinary source changes.  This script only
# builds existing local build trees and runs the project's registered unit
# tests; it never starts the cluster or touches SPDK/NVMe state.

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"
leveldb_build="${repo_root}/build/leveldb_new/build"
ycsb_build="${repo_root}/YCSB-cpp/build"
jobs=${ELSMTREE_TEST_JOBS:-$(nproc)}
ctest_args=()
if [[ "${1:-}" == --non-loopback ]]; then
    ctest_args=(-LE loopback)
    export GTEST_FILTER='*-XzWaitSimpleRpc.SendMessageUntilTimesOutWhenNobodyListens:XzRpcLifecycleTest.ConnectionFailureIsBounded'
    shift
fi
if (( $# != 0 )); then
    echo "usage: $0 [--non-loopback]" >&2
    exit 2
fi

# Share the in-repo cache that scripts/configure_and_build.fish populates.
# Otherwise this gate compiles against ~/.cache/ccache and misses everything the
# regular build already cached.
export CCACHE_DIR="${repo_root}/.ccache_files"

if ! [[ "$jobs" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: ELSMTREE_TEST_JOBS must be a positive integer" >&2
    exit 2
fi
for build_dir in "$leveldb_build" "$ycsb_build"; do
    if [ ! -f "${build_dir}/CMakeCache.txt" ]; then
        echo "error: CMake build tree is not configured: ${build_dir}" >&2
        echo "run scripts/configure_and_build.fish first" >&2
        exit 1
    fi
done
if ! grep -q '^LEVELDB_BUILD_TESTS:BOOL=ON$' \
    "${leveldb_build}/CMakeCache.txt"; then
    echo "error: LevelDB build tree has LEVELDB_BUILD_TESTS disabled" >&2
    exit 1
fi

echo "==> Building production entry points and project tests"
cmake --build "$leveldb_build" \
     --target metadata_daemon eLSM_daemon elsm_client_test session_lease_test leveldb_tests env_posix_test tombstone_gc_test l0_bloom_test \
     compaction_schedule_test compaction_reservation_test \
     compaction_ledger_test planner_shard_test \
    file_number_lease_test compaction_authority_test membership_test \
    credit_policy_test zookeeper_session_test \
    flush_status_gate_test compaction_io_gate_test     write_rpc_status_test \
    xz_grpc_retry_test resharding_drain_test shard_epoch_test reshard_window_test reshard_plan_test dispatched_writer_queue_test cluster_join_test \
    rpc_object_registry_test version_edit_outbox_test version_edit_stream_test version_block_gc_test \
    mem_replica_gc_test replica_publish_state_test replica_ha_recovery_test xz_config_test block_allocator_client_test block_alloc_ha_test \
    blobfs_distributed_file_test blobfs_proxy_reconcile_test blobfs_layout_test blobfs_proxy_routing_test \
    storage_node_manager_test xz_grpc_deferred_test deferred_version_install_test \
    xz_rpc_error_handling_test xz_rpc_lifecycle_test cluster_ctl elsm_inspect --parallel "$jobs"
cmake --build "$ycsb_build" --target ycsb ycsb_outcome_test ycsb_trace_test --parallel "$jobs"

echo "==> Running registered project unit tests"
ctest --test-dir "$ycsb_build" --output-on-failure -L project -j "$jobs"
ctest --test-dir "$leveldb_build" --output-on-failure --timeout 60 \
    -L project "${ctest_args[@]}" -j "$jobs"
