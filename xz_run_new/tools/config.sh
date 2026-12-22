#!/usr/bin/bash
rebuild_code=1

build_type=Release

client_thread_cnt="${ELSMTREE_CLIENT_THREADS:-12}"

ycsb_fieldcount=10
ycsb_fieldlength=100

keyspace_example_file="${ELSMTREE_KEYSPACE_EXAMPLE_FILE:-xz_run_new/keyspace/ycsb.txt}"

cluster_profile="${ELSMTREE_CLUSTER_PROFILE:-xz_run_new/profiles/r6525/3c_3s_3rep}"
