#include <cmath>
#include "mytest/my_config.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <sys/stat.h>
#include <vector>

namespace {

[[noreturn]] void Die(const std::string& key, const std::string& msg) {
  std::fprintf(stderr, "XzConfig failed: %s %s\n", key.c_str(), msg.c_str());
  std::fflush(stderr);
  thread_safe_print::ThreadSafePrintLineToStdErr("XzConfig failed:", key, msg);
  std::exit(1);
}

std::vector<std::string> Split(const std::string& s, char delim) {
  std::vector<std::string> out;
  std::string item;
  std::stringstream ss(s);
  while (std::getline(ss, item, delim)) {
    out.push_back(std::move(item));
  }
  return out;
}

std::vector<std::string> SplitNonEmpty(const std::string& s, char delim) {
  std::vector<std::string> out;
  for (auto& item : Split(s, delim)) {
    if (!item.empty()) {
      out.push_back(std::move(item));
    }
  }
  return out;
}

template <typename T>
T ParseOrDie(const std::string& key, const std::string& value) {
  const char* error =
      std::is_same_v<T, double> ? "not a number: " : "not an integer: ";
  try {
    size_t pos = 0;
    T parsed;
    if constexpr (std::is_same_v<T, int>) {
      parsed = std::stoi(value, &pos);
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      parsed = std::stoull(value, &pos);
    } else {
      static_assert(std::is_same_v<T, double>);
      parsed = std::stod(value, &pos);
    }
    if (pos == value.size()) return parsed;
  } catch (...) {
  }
  Die(key, error + value);
}

int ParsePositiveIntOrDie(const std::string& key, const std::string& value) {
  const int parsed = ParseOrDie<int>(key, value);
  if (parsed <= 0) Die(key, "must be a positive integer: " + value);
  return parsed;
}

std::vector<int> ParseIntListOrDie(const std::string& key,
                                   const std::string& value) {
  std::vector<int> out;
  for (const auto& tok : SplitNonEmpty(value, ',')) {
    out.push_back(ParseOrDie<int>(key, tok));
  }
  return out;
}

template <typename T>
std::string JoinComma(const std::vector<T>& v) {
  std::ostringstream ss;
  for (size_t i = 0; i < v.size(); ++i) {
    if (i != 0) {
      ss << ',';
    }
    ss << v[i];
  }
  return ss.str();
}

std::string FormatGroups(const std::vector<std::vector<std::string>>& groups) {
  std::ostringstream ss;
  for (size_t g = 0; g < groups.size(); ++g) {
    if (g != 0) {
      ss << ';';
    }
    ss << JoinComma(groups[g]);
  }
  return ss.str();
}

std::string FormatIpMap(const std::map<std::string, std::string>& m) {
  std::ostringstream ss;
  bool first = true;
  for (const auto& [name, ip] : m) {
    if (!first) {
      ss << ',';
    }
    first = false;
    ss << name << ':' << ip;
  }
  return ss.str();
}

void ValidateUniqueNonNegativeIds(const std::string& key,
                                  const std::vector<int>& values) {
  std::set<int> seen;
  for (int value : values) {
    if (value < 0) {
      Die(key, "IDs must be non-negative: " + std::to_string(value));
    }
    if (!seen.insert(value).second) {
      Die(key, "duplicate ID: " + std::to_string(value));
    }
  }
}

}  // namespace

namespace my_config {

std::string FormatCpuCoreMask(const std::vector<int>& cores) {
  uint64_t words[2]{};
  for (int core : cores) {
    if (core < 0 || core >= 128) {
      throw std::out_of_range("CPU core must be in [0, 127]");
    }
    words[core / 64] |= uint64_t{1} << (core % 64);
  }
  std::ostringstream mask;
  mask << "0x" << std::hex;
  if (words[1] != 0) {
    mask << words[1];
    mask.width(16);
    mask.fill('0');
  }
  mask << words[0];
  return mask.str();
}

XzConfig g_xz_config;

[[noreturn]] void XzConfigMissing(const char* key) {
  Die(key,
      "missing: pass -p from cluster.sh / hardware.sh (no compile default)");
}

void RequireReadableFilePathOrDie(const char* key, const std::string& path) {
  if (IsUnsetFilePath(path)) {
    Die(key, "missing: pass a readable file path");
  }
  struct stat st{};
  if (stat(path.c_str(), &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0) {
    Die(key, "not a readable non-empty file: " + path);
  }
}

int LastOctetAfterPrefix(const std::string& ipv4, const std::string& prefix) {
  if (prefix.empty() || !ipv4.starts_with(prefix)) {
    return -1;
  }
  try {
    size_t idx = 0;
    const std::string rest = ipv4.substr(prefix.size());
    int v = std::stoi(rest, &idx);
    if (idx != rest.size()) {
      return -1;
    }
    return v;
  } catch (...) {
    return -1;
  }
}

void XzConfig::ResetToPlaceholders() {
  // Ports are kCompiled* in my_config.h. Everything else is unset until -p.
  storage_node_names_for_each_copy_.clear();
  storage_node_ip_map_.clear();
  main_node_ip_.clear();
  blobfs_proxy_ip_.clear();
  zookeeper_server_host_.clear();
  db_path_.clear();
  cluster_ip_prefix_.clear();
  ib_device_name_list_.clear();
  numa_socket_ = -1;
  kReplicationBatchSize_ = 0;
  large_binary_file_size_threshold_ = -1;
  client_cnt_ = -1;
  proxy_count_ = 0;
  copy_cnt_ = -1;
  which_copy_ = -1;
  which_client_ = -1;
  blobfs_partition_count_ = -1;
  blobfs_layout_publish_ = false;
  replica_executor_node_ids_.clear();
  replica_slot_owner_node_ids_.clear();
  owned_replica_slots_.clear();
  db_rpc_server_thread_cnt_ = 15;
  foreground_spdk_io_cores_.clear();
  replica_spdk_io_cores_.clear();
  replica_copy_max_inflight_ = 16;
  replica_mem_max_inflight_rpcs_ = 256;
  replica_mem_max_inflight_bytes_ = 64ULL * 1024 * 1024;
  key_space_example_file_ = kUnsetFilePath;
  key_space_example_.clear();
}

bool XzConfig::LoadKeyFile(const std::string& path) {
  std::vector<std::string> keys;
  if (!ReadKeySample(path, keys)) return false;
  key_space_example_file_ = path;
  key_space_example_ = std::move(keys);
  return true;
}

void XzConfig::LoadKeyFileOrDie(const std::string& path) {
  if (!LoadKeyFile(path)) {
    Die("kKeySpaceExampleFile", "cannot read " + path);
  }
}

XzConfig::XzConfig() { ResetToPlaceholders(); }

void XzConfig::Apply(const std::string& key, const std::string& value) {
  static constexpr std::pair<const char*, std::string XzConfig::*> strings[] = {
      {"kMainNodeIp", &XzConfig::main_node_ip_},
      {"kZookeeperServerHost", &XzConfig::zookeeper_server_host_},
      {"kDbPath", &XzConfig::db_path_},
      {"kClusterIpPrefix", &XzConfig::cluster_ip_prefix_},
  };
  static constexpr std::pair<const char*, int XzConfig::*> ints[] = {
      {"kNumaSocket", &XzConfig::numa_socket_},
      {"kClientCnt", &XzConfig::client_cnt_},
      {"kCopyCnt", &XzConfig::copy_cnt_},
      {"kWhichCopy", &XzConfig::which_copy_},
      {"kWhichClient", &XzConfig::which_client_},
      {"kBlobfsProxyNodeId", &XzConfig::blobfs_proxy_node_id_},
  };
  static constexpr std::pair<const char*, int XzConfig::*> positive_ints[] = {
      {"kBlobfsProxyCount", &XzConfig::proxy_count_},
      {"kBlobfsPartitionCount", &XzConfig::blobfs_partition_count_},
      {"kDbRpcServerThreadCnt", &XzConfig::db_rpc_server_thread_cnt_},
      {"kReshardWindowNodeCnt", &XzConfig::reshard_window_node_cnt_},
      {"kReplicaCopyMaxInflight", &XzConfig::replica_copy_max_inflight_},
      {"kReplicaMemMaxInflightRpcs", &XzConfig::replica_mem_max_inflight_rpcs_},
  };
  static constexpr std::pair<const char*, std::vector<int> XzConfig::*>
      int_lists[] = {
          {"kClientNodeRpcPortList", &XzConfig::kClientNodeRpcPortList_},
          {"kReplicaExecutorNodeIds", &XzConfig::replica_executor_node_ids_},
          {"kReplicaSlotOwnerNodeIds", &XzConfig::replica_slot_owner_node_ids_},
          {"kOwnedReplicaSlots", &XzConfig::owned_replica_slots_},
          {"kForegroundSpdkIoCores", &XzConfig::foreground_spdk_io_cores_},
          {"kReplicaSpdkIoCores", &XzConfig::replica_spdk_io_cores_},
  };
  const auto assign = [&](const auto& fields, auto parse) {
    for (const auto& [name, field] : fields) {
      if (key == name) {
        this->*field = parse(key, value);
        return true;
      }
    }
    return false;
  };
  if (assign(
          strings,
          [](const auto&, const auto& text) -> const auto& { return text; }) ||
      assign(ints, ParseOrDie<int>) ||
      assign(positive_ints, ParsePositiveIntOrDie) ||
      assign(int_lists, ParseIntListOrDie)) {
    return;
  }
  if (key == "kStorageNodeNamesForEachCopy") {
    storage_node_names_for_each_copy_.clear();
    for (const auto& group : Split(value, ';')) {
      if (group.empty()) {
        continue;
      }
      storage_node_names_for_each_copy_.push_back(SplitNonEmpty(group, ','));
    }
  } else if (key == "kStorageNodeIpMap") {
    storage_node_ip_map_.clear();
    for (const auto& item : SplitNonEmpty(value, ',')) {
      const auto pos = item.find(':');
      if (pos == std::string::npos || pos == 0 || pos + 1 == item.size()) {
        Die(key, "expected name:ip in " + item);
      }
      storage_node_ip_map_[item.substr(0, pos)] = item.substr(pos + 1);
    }
  } else if (key == "kBlobfsProxyIp") {
    if (value.empty() || value == "0.0.0.0") {
      Die(key, "must be the proxy node's experiment-net IP, not empty/0.0.0.0");
    }
    blobfs_proxy_ip_ = value;
  } else if (key == "kIbDeviceNameList") {
    ib_device_name_list_ = SplitNonEmpty(value, ',');
  } else if (key == "kBlobfsProxyPort" || key == "kDbRpcServerPort" ||
             key == "kWaitConnectPort" || key == "kXzOtherSockPort") {
    Die(key, "compiled in, not configurable");
  } else if (key == "kClientNodeRpcIpList") {
    kClientNodeRpcIpList_ = SplitNonEmpty(value, ',');
  } else if (key == "kReplicationBatchSize") {
    kReplicationBatchSize_ = ParseOrDie<uint64_t>(key, value);
  } else if (key == "kReshardImbalanceRatio") {
    const double ratio = ParseOrDie<double>(key, value);
    if (!std::isfinite(ratio) || ratio <= 1) Die(key, "must be finite and > 1");
    reshard_imbalance_ratio_ = ratio;
  } else if (key == "kLargeBinaryFileSizeThreshold") {
    const double v = ParseOrDie<double>(key, value);
    if (v <= 0.0 || v > 1.0) {
      Die(key, "must be in (0, 1]: " + value);
    }
    large_binary_file_size_threshold_ = v;
  } else if (key == "kKeySpaceExampleFile") {
    LoadKeyFileOrDie(value);
  } else if (key == "kComputeNodeIds" || key == "kComputeNodeIpList") {
    auto entries = Split(value, ',');
    if (value.empty() || value.back() == ',' ||
        std::find(entries.begin(), entries.end(), "") != entries.end()) {
      Die(key, "empty list entry");
    }
    if (key == "kComputeNodeIds") {
      compute_node_ids_.clear();
      for (const auto& entry : entries) {
        uint32_t id;
        const auto end = entry.data() + entry.size();
        const auto parsed = std::from_chars(entry.data(), end, id);
        if (parsed.ec != std::errc{} || parsed.ptr != end) {
          Die(key, "invalid node ID: " + entry);
        }
        compute_node_ids_.push_back(id);
      }
    } else {
      compute_node_ip_list_ = std::move(entries);
    }
  } else if (key == "kBlobfsLayoutPublish") {
    const int v = ParseOrDie<int>(key, value);
    if (v != 0 && v != 1) {
      Die(key, "must be 0 or 1: " + value);
    }
    blobfs_layout_publish_ = v == 1;
  } else if (key == "kReplicaMemMaxInflightBytes") {
    if (value.empty() || value.front() == '-') {
      Die(key, "must be a positive integer: " + value);
    }
    replica_mem_max_inflight_bytes_ = ParseOrDie<uint64_t>(key, value);
    if (replica_mem_max_inflight_bytes_ == 0) {
      Die(key, "must be a positive integer: " + value);
    }
  } else {
    Die(key, "unknown XzConfig key");
  }
}

void XzConfig::ReplaceStorageNodeIps(
    const std::vector<std::pair<std::string, std::string>>& updates) {
  const std::lock_guard lock(storage_node_ip_update_mu_);
  const auto& current = GetStorageNodeIpMap();
  bool changed = false;
  for (const auto& [name, ip] : updates) {
    const auto it = current.find(name);
    if (it == current.end() || ip.empty()) {
      Die("kStorageNodeIpMap",
          "ReplaceStorageNodeIps unknown name or empty IP");
    }
    changed |= it->second != ip;
  }
  if (!changed) return;
  auto updated = current;
  for (const auto& [name, ip] : updates) updated.at(name) = ip;
  storage_node_ip_snapshots_.push_front(std::move(updated));
  storage_node_ip_snapshot_.store(&storage_node_ip_snapshots_.front(),
                                  std::memory_order_release);
}

void XzConfig::CheckStorageNamesInMap(const std::string& die_key) const {
  for (const auto& group : storage_node_names_for_each_copy_) {
    for (const auto& name : group) {
      if (!storage_node_ip_map_.contains(name)) {
        Die(die_key, "bdev " + name + " not in kStorageNodeIpMap");
      }
    }
  }
}

void XzConfig::CheckNetworkParse() const {
  if (cluster_ip_prefix_.empty() || cluster_ip_prefix_.back() != '.') {
    Die("kClusterIpPrefix",
        cluster_ip_prefix_.empty()
            ? "missing: pass -p from cluster.sh (no compile default)"
            : "must be a dotted prefix ending with '.': " + cluster_ip_prefix_);
  }
  if (ib_device_name_list_.empty()) {
    XzConfigMissing("kIbDeviceNameList");
  }
  if (numa_socket_ < 0) {
    XzConfigMissing("kNumaSocket");
  }
}

void XzConfig::LogLoaded() const {
  thread_safe_print::ThreadSafePrintLine(
      "XzConfig:", " prefix=", cluster_ip_prefix_, " main=", main_node_ip_,
      " blobfs_proxy=", blobfs_proxy_ip_, " zk=", zookeeper_server_host_,
      " groups=", FormatGroups(storage_node_names_for_each_copy_),
      " ip_map=", FormatIpMap(storage_node_ip_map_),
      " ib=", JoinComma(ib_device_name_list_), " numa=", numa_socket_,
      " large_bin_frac=", large_binary_file_size_threshold_,
      " blobfs_p=", blobfs_partition_count_,
      " blobfs_layout_publish=", blobfs_layout_publish_,
      " replica_executors=", JoinComma(replica_executor_node_ids_),
      " replica_slot_owners=", JoinComma(replica_slot_owner_node_ids_),
      " owned_replica_slots=", JoinComma(owned_replica_slots_),
      " db_rpc_threads=", db_rpc_server_thread_cnt_,
      " foreground_spdk_cores=", JoinComma(foreground_spdk_io_cores_),
      " replica_spdk_cores=", JoinComma(replica_spdk_io_cores_),
      " replica_copy_inflight=", replica_copy_max_inflight_,
      " replica_mem_inflight_rpcs=", replica_mem_max_inflight_rpcs_,
      " replica_mem_inflight_bytes=", replica_mem_max_inflight_bytes_,
      " key_file=", key_space_example_file_,
      " key_count=", static_cast<int>(key_space_example_.size()));
}

void XzConfig::ValidateOrDie(Role role) const {
  CheckNetworkParse();

  ValidateUniqueNonNegativeIds("kReplicaExecutorNodeIds",
                               replica_executor_node_ids_);
  for (int owner : replica_slot_owner_node_ids_) {
    if (owner < 0) {
      Die("kReplicaSlotOwnerNodeIds",
          "IDs must be non-negative: " + std::to_string(owner));
    }
  }
  ValidateUniqueNonNegativeIds("kOwnedReplicaSlots", owned_replica_slots_);
  ValidateUniqueNonNegativeIds("kForegroundSpdkIoCores",
                               foreground_spdk_io_cores_);
  ValidateUniqueNonNegativeIds("kReplicaSpdkIoCores", replica_spdk_io_cores_);
  for (int slot : owned_replica_slots_) {
    if (copy_cnt_ >= 0 && (slot < 1 || slot > copy_cnt_)) {
      Die("kOwnedReplicaSlots",
          "slot outside [1, kCopyCnt]: " + std::to_string(slot));
    }
  }
  if (copy_cnt_ > 0 && !replica_slot_owner_node_ids_.empty() &&
      replica_slot_owner_node_ids_.size() != static_cast<size_t>(copy_cnt_)) {
    Die("kReplicaSlotOwnerNodeIds", "size must equal kCopyCnt when provided");
  }
  if (!replica_executor_node_ids_.empty()) {
    for (int owner : replica_slot_owner_node_ids_) {
      if (std::find(replica_executor_node_ids_.begin(),
                    replica_executor_node_ids_.end(),
                    owner) == replica_executor_node_ids_.end()) {
        Die("kReplicaSlotOwnerNodeIds",
            "node ID is not in kReplicaExecutorNodeIds: " +
                std::to_string(owner));
      }
    }
  }

  if (role == Role::kNvmfTarget) {
    if (!storage_node_names_for_each_copy_.empty() ||
        !storage_node_ip_map_.empty()) {
      CheckStorageNamesInMap("kStorageNodeIpMap");
    }
    LogLoaded();
    return;
  }

  if (client_cnt_ < 0) {
    XzConfigMissing("kClientCnt");
  }
  if (proxy_count_ &&
      (proxy_count_ <= client_cnt_ ||
       static_cast<size_t>(proxy_count_) > compute_node_ids_.size()))
    Die("kBlobfsProxyCount", "invalid proxy count");
  if (compute_node_ids_.size() < static_cast<size_t>(client_cnt_) + 1) {
    Die("kComputeNodeIds", "expected at least kClientCnt + 1 entries");
  }
  if (std::set<uint32_t>(compute_node_ids_.begin(), compute_node_ids_.end())
          .size() != compute_node_ids_.size()) {
    Die("kComputeNodeIds", "duplicate node ID");
  }
  if (compute_node_ip_list_.size() != compute_node_ids_.size()) {
    Die("kComputeNodeIpList", "expected one IP per compute node");
  }
  if (blobfs_partition_count_ <= 0) {
    XzConfigMissing("kBlobfsPartitionCount");
  }
  if (blobfs_partition_count_ <= client_cnt_) {
    Die("kBlobfsPartitionCount", "must be >= kClientCnt + 1");
  }
  if (copy_cnt_ < 0) {
    XzConfigMissing("kCopyCnt");
  }
  if (kReplicationBatchSize_ == 0) {
    XzConfigMissing("kReplicationBatchSize");
  }
  if (large_binary_file_size_threshold_ < 0) {
    XzConfigMissing("kLargeBinaryFileSizeThreshold");
  }
  if (main_node_ip_.empty()) {
    XzConfigMissing("kMainNodeIp");
  }
  if (zookeeper_server_host_.empty()) {
    XzConfigMissing("kZookeeperServerHost");
  }
  if (db_path_.empty()) {
    XzConfigMissing("kDbPath");
  }
  const int expected_groups = copy_cnt_ + 1;
  if (static_cast<int>(storage_node_names_for_each_copy_.size()) !=
      expected_groups) {
    Die("kStorageNodeNamesForEachCopy",
        "group count " +
            std::to_string(storage_node_names_for_each_copy_.size()) +
            " != kCopyCnt+1 (" + std::to_string(expected_groups) + ")");
  }
  CheckStorageNamesInMap("kStorageNodeIpMap");

  RequireReadableFilePathOrDie("kKeySpaceExampleFile", key_space_example_file_);
  if (key_space_example_.size() < static_cast<size_t>(client_cnt_ + 1)) {
    Die("kKeySpaceExampleFile",
        "key count " + std::to_string(key_space_example_.size()) +
            " < kClientCnt+1 (" + std::to_string(client_cnt_ + 1) + ")");
  }
  for (size_t i = 1; i < key_space_example_.size(); ++i) {
    if (key_space_example_[i] < key_space_example_[i - 1]) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "XzConfig warning: kKeySpaceExampleFile is not sorted at index",
          std::to_string(i));
      break;
    }
  }
  if (which_copy_ != -1 && (which_copy_ < 0 || which_copy_ > copy_cnt_)) {
    Die("kWhichCopy", "expected 0 <= kWhichCopy <= kCopyCnt");
  }
  LogLoaded();
}

}  // namespace my_config
