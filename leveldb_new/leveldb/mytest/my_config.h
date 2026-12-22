#pragma once

#include "mytest/client_input.h"
#include <atomic>
#include <cstdint>
#include <forward_list>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace my_config {

// Placeholder for file paths that must be supplied at runtime (-p / argv / -c).
inline constexpr const char kUnsetFilePath[] = "<unset-config-path>";

inline bool IsUnsetFilePath(const std::string& path) {
  return path.empty() || path == kUnsetFilePath;
}

void RequireReadableFilePathOrDie(const char* key, const std::string& path);

[[noreturn]] void XzConfigMissing(const char* key);

std::string FormatCpuCoreMask(const std::vector<int>& cores);

// Logical local NVMe ns. AddReplica keeps slot-0 name Node3n1 on a new
// physical IP; do not derive Node{octet-1}n1 from the host id.
inline std::string LocalBdevNameForIp(
    const std::map<std::string, std::string>& ip_map, const std::string& my_ip,
    int last_octet) {
  for (const auto& kv : ip_map) {
    if (kv.second == my_ip) {
      return kv.first;
    }
  }
  return "Node" + std::to_string(last_octet - 1) + "n1";
}

// Compiled in. Not a -p key.
inline constexpr int kCompiledBlobfsProxyPort = 3889;
inline constexpr int kCompiledDbRpcServerPort = 1912;
inline constexpr int kCompiledWaitConnectPort = 7644;
inline constexpr int kCompiledXzOtherSockPort = 7626;
inline constexpr int kCompiledStorageDrainPort = 7627;

static_assert(kCompiledBlobfsProxyPort > 0 && kCompiledDbRpcServerPort > 0 &&
              kCompiledWaitConnectPort > 0 && kCompiledXzOtherSockPort > 0 &&
              kCompiledStorageDrainPort > 0);

enum class Role { kCompute, kNvmfTarget };

// -p keys that belong to XzConfig. CPU lists and kConfigJsonPath stay outside.
inline constexpr const char* kRuntimeConfigKeys[] = {
    "kStorageNodeNamesForEachCopy",
    "kStorageNodeIpMap",
    "kMainNodeIp",
    "kZookeeperServerHost",
    "kDbPath",
    "kClusterIpPrefix",
    "kIbDeviceNameList",
    "kNumaSocket",
    "kClientNodeRpcIpList",
    "kClientNodeRpcPortList",
    "kReplicationBatchSize",
    "kLargeBinaryFileSizeThreshold",
    "kKeySpaceExampleFile",
    "kClientCnt",
    "kCopyCnt",
    "kWhichCopy",
    "kWhichClient",
    "kComputeNodeIds",
    "kComputeNodeIpList",
    "kBlobfsProxyNodeId",
    "kBlobfsProxyCount",
    "kBlobfsProxyIp",
    "kBlobfsPartitionCount",
    "kBlobfsLayoutPublish",
    "kReplicaExecutorNodeIds",
    "kReplicaSlotOwnerNodeIds",
    "kOwnedReplicaSlots",
    "kDbRpcServerThreadCnt",
    "kForegroundSpdkIoCores",
    "kReplicaSpdkIoCores",
    "kReshardWindowNodeCnt",
    "kReshardImbalanceRatio",
    "kReplicaCopyMaxInflight",
    "kReplicaMemMaxInflightRpcs",
    "kReplicaMemMaxInflightBytes",
};

class XzConfig {
 public:
  XzConfig();
  void Apply(const std::string& key, const std::string& value);
  void ValidateOrDie(Role role) const;

  template <typename Props>
  void ApplyContainedKeys(const Props& props) {
    for (const char* key : kRuntimeConfigKeys) {
      if (props.ContainsKey(key)) {
        Apply(key, props.GetProperty(key));
      }
    }
  }

  [[nodiscard]] auto GetClientNodeRpcPortList() const
      -> const std::vector<int>& {
    return kClientNodeRpcPortList_;
  }
  [[nodiscard]] auto GetClientNodeRpcIpList() const
      -> const std::vector<std::string>& {
    return kClientNodeRpcIpList_;
  }
  [[nodiscard]] auto GetReplicationBatchSize() const -> uint64_t {
    if (kReplicationBatchSize_ == 0) {
      XzConfigMissing("kReplicationBatchSize");
    }
    return kReplicationBatchSize_;
  }
  [[nodiscard]] auto GetLargeBinaryFileSizeThreshold() const -> double {
    return RequireNonNegative(large_binary_file_size_threshold_,
                              "kLargeBinaryFileSizeThreshold");
  }

  std::vector<uint32_t> GetProxyNodeIds() const {
    if (!proxy_count_) return compute_node_ids_;
    return {compute_node_ids_.begin(),
            compute_node_ids_.begin() + proxy_count_};
  }
  const std::vector<uint32_t>& GetComputeNodeIds() const {
    return compute_node_ids_;
  }
  const std::vector<std::string>& GetComputeNodeIpList() const {
    return compute_node_ip_list_;
  }
  int GetBlobfsProxyNodeId() const { return blobfs_proxy_node_id_; }

  [[nodiscard]] auto GetBlobfsPartitionCount() const -> int {
    return blobfs_partition_count_;
  }
  [[nodiscard]] auto GetBlobfsLayoutPublish() const -> bool {
    return blobfs_layout_publish_;
  }
  [[nodiscard]] auto GetReplicaExecutorNodeIds() const
      -> const std::vector<int>& {
    return replica_executor_node_ids_;
  }
  [[nodiscard]] auto GetReplicaSlotOwnerNodeIds() const
      -> const std::vector<int>& {
    return replica_slot_owner_node_ids_;
  }
  [[nodiscard]] auto GetOwnedReplicaSlots() const -> const std::vector<int>& {
    return owned_replica_slots_;
  }
  [[nodiscard]] auto GetDbRpcServerThreadCnt() const -> int {
    return db_rpc_server_thread_cnt_;
  }
  [[nodiscard]] auto GetForegroundSpdkIoCores() const
      -> const std::vector<int>& {
    return foreground_spdk_io_cores_;
  }
  [[nodiscard]] auto GetReplicaSpdkIoCores() const -> const std::vector<int>& {
    return replica_spdk_io_cores_;
  }
  int GetReshardWindowNodeCnt() const { return reshard_window_node_cnt_; }
  double GetReshardImbalanceRatio() const { return reshard_imbalance_ratio_; }
  [[nodiscard]] auto GetReplicaCopyMaxInflight() const -> int {
    return replica_copy_max_inflight_;
  }
  [[nodiscard]] auto GetReplicaMemMaxInflightRpcs() const -> int {
    return replica_mem_max_inflight_rpcs_;
  }
  [[nodiscard]] auto GetReplicaMemMaxInflightBytes() const -> uint64_t {
    return replica_mem_max_inflight_bytes_;
  }

  bool HasStorageTopology() const {
    return !storage_node_names_for_each_copy_.empty() &&
           !storage_node_ip_map_.empty();
  }
  [[nodiscard]] auto GetStorageNodeNamesForEachCopy() const
      -> const std::vector<std::vector<std::string>>& {
    return RequireNonEmpty(storage_node_names_for_each_copy_,
                           "kStorageNodeNamesForEachCopy");
  }
  [[nodiscard]] auto GetStorageNodeIpMap() const
      -> const std::map<std::string, std::string>& {
    if (const auto* published =
            storage_node_ip_snapshot_.load(std::memory_order_acquire)) {
      return *published;
    }
    return RequireNonEmpty(storage_node_ip_map_, "kStorageNodeIpMap");
  }
  void ReplaceStorageNodeIps(
      const std::vector<std::pair<std::string, std::string>>& updates);
  [[nodiscard]] auto GetMainNodeIp() const -> const std::string& {
    return RequireNonEmpty(main_node_ip_, "kMainNodeIp");
  }
  [[nodiscard]] auto GetBlobfsProxyIp() const -> const std::string& {
    return RequireNonEmpty(blobfs_proxy_ip_, "kBlobfsProxyIp");
  }
  [[nodiscard]] auto GetDbRpcServerIp() const -> const std::string& {
    return GetMainNodeIp();
  }
  [[nodiscard]] auto GetZookeeperServerHost() const -> const std::string& {
    return RequireNonEmpty(zookeeper_server_host_, "kZookeeperServerHost");
  }
  [[nodiscard]] auto GetDbPath() const -> const std::string& {
    return RequireNonEmpty(db_path_, "kDbPath");
  }
  [[nodiscard]] auto GetClusterIpPrefix() const -> const std::string& {
    return RequireNonEmpty(cluster_ip_prefix_, "kClusterIpPrefix");
  }
  [[nodiscard]] auto GetIbDeviceNameList() const
      -> const std::vector<std::string>& {
    return RequireNonEmpty(ib_device_name_list_, "kIbDeviceNameList");
  }
  [[nodiscard]] auto GetNumaSocket() const -> int {
    return RequireNonNegative(numa_socket_, "kNumaSocket");
  }
  [[nodiscard]] auto GetBlobfsProxyPort() const -> int {
    return kCompiledBlobfsProxyPort;
  }
  [[nodiscard]] auto GetDbRpcServerPort() const -> int {
    return kCompiledDbRpcServerPort;
  }
  [[nodiscard]] auto GetWaitConnectPort() const -> int {
    return kCompiledWaitConnectPort;
  }
  [[nodiscard]] auto GetXzOtherSockPort() const -> int {
    return kCompiledXzOtherSockPort;
  }
  [[nodiscard]] auto GetStorageDrainPort() const -> int {
    return kCompiledStorageDrainPort;
  }
  [[nodiscard]] auto GetKeySpaceExample() const
      -> const std::vector<std::string>& {
    if (IsUnsetFilePath(key_space_example_file_)) {
      XzConfigMissing("kKeySpaceExampleFile");
    }
    return key_space_example_;
  }
  [[nodiscard]] auto GetWhichCopy() const -> int { return which_copy_; }

 private:
  template <typename T>
  static const T& RequireNonEmpty(const T& value, const char* key) {
    if (value.empty()) XzConfigMissing(key);
    return value;
  }

  template <typename T>
  static T RequireNonNegative(T value, const char* key) {
    if (value < 0) XzConfigMissing(key);
    return value;
  }

  void ResetToPlaceholders();
  bool LoadKeyFile(const std::string& path);
  void LoadKeyFileOrDie(const std::string& path);
  void LogLoaded() const;
  void CheckStorageNamesInMap(const std::string& die_key) const;
  void CheckNetworkParse() const;

  std::vector<int> kClientNodeRpcPortList_;
  std::vector<std::string> kClientNodeRpcIpList_;
  uint64_t kReplicationBatchSize_ = 0;
  double large_binary_file_size_threshold_ = -1;

  std::vector<std::vector<std::string>> storage_node_names_for_each_copy_;
  std::map<std::string, std::string> storage_node_ip_map_;
  std::string main_node_ip_;
  std::string blobfs_proxy_ip_;
  std::string zookeeper_server_host_;
  std::string db_path_;
  std::string cluster_ip_prefix_;
  std::vector<std::string> ib_device_name_list_;
  int numa_socket_ = -1;
  std::string key_space_example_file_;
  std::vector<std::string> key_space_example_;
  int client_cnt_ = -1;
  int proxy_count_ = 0;
  int copy_cnt_ = -1;
  int which_copy_ = -1;
  int which_client_ = -1;
  std::vector<uint32_t> compute_node_ids_;
  std::vector<std::string> compute_node_ip_list_;
  int blobfs_proxy_node_id_ = -1;
  int blobfs_partition_count_ = -1;
  bool blobfs_layout_publish_ = false;
  std::vector<int> replica_executor_node_ids_;
  std::vector<int> replica_slot_owner_node_ids_;
  std::vector<int> owned_replica_slots_;
  int db_rpc_server_thread_cnt_ = 15;
  std::vector<int> foreground_spdk_io_cores_;
  std::vector<int> replica_spdk_io_cores_;
  int reshard_window_node_cnt_ = 3;
  double reshard_imbalance_ratio_ = 1.5;
  int replica_copy_max_inflight_ = 16;
  int replica_mem_max_inflight_rpcs_ = 256;
  uint64_t replica_mem_max_inflight_bytes_ = 64ULL * 1024 * 1024;
  std::mutex storage_node_ip_update_mu_;
  std::forward_list<std::map<std::string, std::string>>
      storage_node_ip_snapshots_;
  std::atomic<const std::map<std::string, std::string>*>
      storage_node_ip_snapshot_{nullptr};
};

extern XzConfig g_xz_config;

int LastOctetAfterPrefix(const std::string& ipv4, const std::string& prefix);

extern const int kZookeeperReceiveTimeout;
extern const std::string kNvmfJsonConfig;
}  // namespace my_config
