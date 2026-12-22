# eLSM Tree: An Elastic, Distributed Log-Structured Merge-Tree for Disaggregated Data Centers

## Cluster Requirements

- **7 nodes** in total (3 compute nodes + 3 storage nodes for basic YCSB workloads, plus 1 extra node for correctness verification).
- Linux (Ubuntu/Debian) nodes with passwordless `sudo` and passwordless SSH from `node0` to all nodes using private hostnames (`nodeN`, `10.10.1.x`).
- RDMA-capable NIC (RoCE/InfiniBand) and dedicated raw NVMe SSD(s) on storage nodes for SPDK NVMe-oF and BlobFS.

## Clone

Run on `node0`:

```bash
git clone --recurse-submodules https://github.com/J-XZ/eLSMTree-Code.git
cd eLSMTree-Code
```

## First-Time Setup & Build

1. Edit `xz_run_new/tools/config.sh` to select `cluster_profile`, `build_type` (`Release` or `Debug`), and `rebuild_code` (`1`: full clean build, `2`: incremental build, `0`: skip sync/build).
2. Run once on a new cluster to sync source and install dependencies (SPDK, GSL, ZooKeeper, etc.) on all nodes:

```bash
./xz_run_new/first_time_init_node0.sh
```

3. Build and initialize the cluster:

```bash
ELSMTREE_REBUILD_CODE=1 ./xz_run_new/init_on_node0.sh
```

## Run YCSB (Load / A / B / C / D / E)

### YCSB-Load Only

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_SKIP_RUN=1 \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

### YCSB-A / B / C / D / E (Init + Load + Run)

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_WORKLOAD_FILE=workloada \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_WORKLOAD_FILE=workloadb \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_WORKLOAD_FILE=workloadc \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_WORKLOAD_FILE=workloadd \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

```bash
ELSMTREE_REBUILD_CODE=0 ELSMTREE_ALLOW_CUSTOM_YCSB=1 YCSB_WORKLOAD_FILE=workloade \
  YCSB_OPERATION_COUNT=100000 YCSB_RUN_ROUNDS=1 \
  ./xz_run_new/run_exp/run_ycsb_experiment.sh
```

## Correctness Verification (`correctness_check/`)

Build:

```bash
cmake -G Ninja -DCMAKE_BUILD_TYPE=Release -DELSM_FAULT_INJECTION=ON -DLEVELDB_BUILD_BENCHMARKS=OFF \
  -DCMAKE_C_COMPILER=/usr/bin/clang -DCMAKE_CXX_COMPILER=/usr/bin/clang++ \
  -B build/leveldb_new/build_fault leveldb_new/leveldb
cmake --build build/leveldb_new/build_fault --target eLSM_daemon metadata_daemon --parallel "$(nproc)"

cmake -G Ninja -DCMAKE_BUILD_TYPE=Release -DYCSB_KV_LOG=ON \
  -DCMAKE_C_COMPILER=/usr/bin/clang -DCMAKE_CXX_COMPILER=/usr/bin/clang++ \
  -B YCSB-cpp/build_kvlog YCSB-cpp
cmake --build YCSB-cpp/build_kvlog --target ycsb_kvlog kv_log_verify --parallel "$(nproc)"
```

- **Metadata server crash safety** (**6 nodes**: 3 compute + 3 storage):

```bash
ELSMTREE_CLUSTER_PROFILE=xz_run_new/profiles/r6525/3c_3s_3rep \
  ELSMTREE_FAULT_INJECTION_BIN=1 ./xz_run_new/tools/deploy_workspace_artifacts.sh
./correctness_check/test1_metadata_crash.sh \
  --profile xz_run_new/profiles/r6525/3c_3s_3rep
```

- **Primary replica crash safety** (**7 nodes**: 3 compute + 3 storage + 1 spare storage with SPDK initialized):

```bash
ELSMTREE_CLUSTER_PROFILE=xz_run_new/profiles/r6525/3c_3s_3rep \
  ELSMTREE_FAULT_INJECTION_BIN=0 ./xz_run_new/tools/deploy_workspace_artifacts.sh
./correctness_check/test2_replica_recovery.sh \
  --profile xz_run_new/profiles/r6525/3c_3s_3rep \
  --spare-storage 6
```

- **Safe block reclamation and compute-crash reference cleanup** (**6 nodes**: 3 compute + 3 storage):

```bash
ELSMTREE_CLUSTER_PROFILE=xz_run_new/profiles/r6525/3c_3s_3rep \
  ELSMTREE_FAULT_INJECTION_BIN=0 ./xz_run_new/tools/deploy_workspace_artifacts.sh
./correctness_check/test3_safe_gc.sh \
  --profile xz_run_new/profiles/r6525/3c_3s_3rep
```
