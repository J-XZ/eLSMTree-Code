#!/usr/bin/bash

cluster_node_count=16

nic_ifname=enp129s0f0np0
nic_mtu=9000
hugemem_mb=45000
numa_node=0
ycsb_numa_node="$numa_node"
nvme_pcie_traddr=0000:c1:00.0
nvme_nsze=1515005200
nvme_ncap=1515005200
nvme_attach_controllers=0x41
nvme_lbads=9
ib_device_name_list=enp129s0f0np0,mlx5_2

primary_compute_node_core_list="32,33,34,44"
primary_compute_node_agent_leveldb_bg="35"
primary_compute_node_dispatch_apply_core="28"
primary_compute_node_main_edit_apply_core="31"
primary_compute_node_write_reply_core_list="29,30"
primary_compute_node_reactor_core_list="36,37,38,39"
primary_compute_node_app_core_list="49-60,113-124"
primary_compute_node_ycsb_core_list="0-27,64-91"
standalone_client_ycsb_core_list="0-31,64-95"

secondary_compute_node_core_list="32,33,34,44"
secondary_compute_node_agent_leveldb_bg="35"
secondary_compute_node_dispatch_apply_core="28"
secondary_compute_node_write_reply_core_list="29,30"
secondary_compute_node_reactor_core_list="36,37,38,39"
secondary_compute_node_app_core_list="45-60,109-124"

storage_node_reactor_core_list="32,33,34,35,36,37,52,53,54,55"
storage_node_xz_rpc_reactor_core_list="38,39,40,41,42,43,44,45,46,47"
storage_node_app_core_list="48-51,56-60,112-115,120-124"

primary_compute_node_irq_core_list="61,62,63"
secondary_compute_node_irq_core_list="61,62,63"
storage_node_irq_core_list="61,62,63"
standalone_client_irq_core_list="48-63"

db_rpc_server_thread_cnt=15

replica_copy_max_inflight=16
replica_mem_max_inflight_rpcs=256
replica_mem_max_inflight_bytes=$((64 * 1024 * 1024))
primary_foreground_spdk_io_cores=""
primary_replica_spdk_io_cores=""
secondary_foreground_spdk_io_cores=""
secondary_replica_spdk_io_cores=""
