#!/usr/bin/bash

base_ip="10.10.1."
db_log_path=/tmp/testDB
replication_batch_size=2500
large_binary_file_size_threshold=0.8
blobfs_partition_count=3

cluster_node_list=(0 1 2 3 4 5)
replica_executor_node_list=(0 1 2)
replica_slot_owner_list=(1 2)
main_node_id=0
secondary_compute_node_list=(1 2)
storage_node_list=(3 4 5)

remote_ssd_name_list=(Node3n1 Node4n1 Node5n1)
storage_names_for_each_copy="Node3n1;Node4n1;Node5n1"

all_node_config_file="$cluster_profile/all.json"
storage_node_config_file_list=(
  "$cluster_profile/3.json"
  "$cluster_profile/4.json"
  "$cluster_profile/5.json"
)

client_node_rpc_port_list="3813,3814"

metadata_daemon_reactor_core_list="49,50,51"
metadata_daemon_app_core_list="52-53"
secondary_metadata_daemon_reactor_core_list="40,41,42"
secondary_metadata_daemon_app_core_list="43"
primary_compute_node_app_core_list="54-60,118-124"
primary_compute_node_sub_compaction_worker_core_list="0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0"
