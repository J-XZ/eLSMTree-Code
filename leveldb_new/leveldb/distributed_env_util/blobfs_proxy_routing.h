#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

class AddReplicaArg;

namespace spdk_env {

std::string_view CanonicalBlobfsBasename(std::string_view file_name);
std::string BlobfsMetaNvmfTrsvcid(std::string_view data_trsvcid);
uint32_t InitialPartitionForFile(std::string_view file_name,
                                 uint32_t partition_count);
std::string BlobfsPoolReadyZkPath(uint64_t slot, uint32_t partition);
std::string BlobfsPartitionRootZkPath(uint64_t copy, uint32_t partition);
std::string BlobfsFileZkPath(uint64_t copy, std::string_view file_name,
                             uint32_t partition_count);

struct ProxyMember {
  uint32_t node_id;
  std::string instance_id;
  std::string entry_name;
};

std::string FormatProxyMemberName(uint32_t node_id,
                                  std::string_view instance_id);
bool ParseProxyMemberName(std::string_view entry, ProxyMember* out);
std::string BuildProxyHostNqn(const ProxyMember& member);
std::string BuildComputeHostNqn(uint32_t node_id, uint64_t boot_inc);
std::string ComputeFenceZkPath(uint32_t node_id, uint64_t boot_inc);
bool ParseComputeFenceZkPath(std::string_view path, uint32_t* node_id,
                             uint64_t* boot_inc);
std::string RewriteSpdkJsonWithHostNqn(const std::string& source_json,
                                       const std::string& hostnqn);

struct LastMountRecord {
  std::string member_name;
  std::string hostnqn;
  std::vector<uint64_t> slot_gens;
};

std::string FormatLastMountRecord(const LastMountRecord& record);
bool ParseLastMountRecord(std::string_view text, LastMountRecord* record);

struct SlotMemberReplace {
  std::string bdev_name;
  std::string old_ip;
  std::string new_ip;
  std::string nqn;
  std::string trsvcid;

  bool operator==(const SlotMemberReplace&) const = default;
};

struct SlotReplaceRecord {
  uint64_t slot = 0;
  uint64_t generation = 0;
  std::string state;
  std::vector<SlotMemberReplace> members;
};

std::string SlotReplaceZkPath(uint64_t slot);
std::string FormatSlotReplaceRecord(const SlotReplaceRecord& record);
bool ParseSlotReplaceRecord(std::string_view text, SlotReplaceRecord* record);
std::optional<uint64_t> SelectSlotReplacementGeneration(
    const SlotReplaceRecord& previous,
    const std::vector<SlotMemberReplace>& members);
std::vector<SlotMemberReplace> SlotReplacementMembers(const AddReplicaArg& arg);
bool SlotReplacementMatchesNames(const std::vector<SlotMemberReplace>& members,
                                 const std::vector<std::string>& names);
bool SlotReplacementIpsMatchPrefix(
    const std::vector<SlotMemberReplace>& members, std::string_view ip_prefix);
bool NormalizeSlotReplacementMembers(
    size_t slot, std::vector<SlotMemberReplace>* members,
    const std::vector<std::vector<std::string>>& names,
    const std::map<std::string, std::string>& ips, std::string_view ip_prefix);
std::vector<std::pair<std::string, std::string>> SlotReplacementIpUpdates(
    const std::vector<SlotMemberReplace>& members);
bool PoolReadyMatchesGeneration(std::string_view marker, uint64_t generation);
bool SlotPartitionNeedsRebuild(const SlotReplaceRecord& record,
                               std::string_view marker);

enum class StorageDrainStatus { kOk, kRetryable, kError };

struct StorageDrainResult {
  StorageDrainStatus status;
  uint64_t target_gen = 0;
  std::string error;
};

class StorageDrainRequests {
 public:
  using Key = std::pair<std::string, std::string>;

  class Request {
   public:
    StorageDrainResult WaitUntil(
        std::chrono::steady_clock::time_point deadline);

   private:
    friend class StorageDrainRequests;
    std::mutex mu_;
    std::condition_variable cv_;
    bool done_ = false;
    StorageDrainResult result_{StorageDrainStatus::kError, 0, "timeout"};
  };

  std::pair<std::shared_ptr<Request>, bool> Join(const Key& key);
  void Complete(const Key& key, StorageDrainResult result);

 private:
  std::mutex mu_;
  std::map<Key, std::shared_ptr<Request>> pending_;
};

inline constexpr auto kStorageDrainIoTimeout = std::chrono::seconds(5);

enum class StorageControlError { kNone, kEndpoint, kSocket, kConnect, kIo };

bool IsPrivateIPv4(const std::string& ip);
bool ExchangeStorageControlLine(const std::string& ip, int port,
                                std::string_view line,
                                std::chrono::milliseconds timeout,
                                std::string* reply, StorageControlError* error);

void NotifyStorageRetireClient(const std::vector<std::string>& storage_ips,
                               int port, const std::string& compute_ip);

bool ParseComputeRetireRequest(std::string_view args, uint32_t* node_id,
                               uint64_t* boot_inc, std::string* compute_ip);
bool RetireComputeOnStorageTarget(const std::string& target_ip, int port,
                                  uint32_t node_id, uint64_t boot_inc,
                                  const std::string& compute_ip,
                                  uint64_t* target_gen, std::string* error);
inline constexpr std::string_view kComputeFenceRpcMetadata =
    "elsm-compute-fence";
inline constexpr std::string_view kComputeReconcileRpcMetadata =
    "elsm-reconcile-compute";

std::vector<std::string> CollectLocalStorageCtrlrNames(
    const std::map<std::string, std::string>& storage_ip_map,
    std::string_view local_ip);
bool IsAllowedRemoteFailCtrlrName(
    std::string_view name, const std::vector<std::string>& local_ctrlr_names);
bool IsStorageDrainHostNqn(std::string_view hostnqn);
bool ReadStorageDrainLine(int fd,
                          std::chrono::steady_clock::time_point deadline,
                          std::string* line);
bool WriteStorageDrainLine(int fd,
                           std::chrono::steady_clock::time_point deadline,
                           std::string_view line);

class StorageHostDrainClient {
 public:
  StorageDrainStatus DrainHost(const std::string& target_ip, int port,
                               const std::string& hostnqn, uint64_t* target_gen,
                               std::string* error);

 private:
  StorageDrainRequests requests_;
};

const std::string* ComputeFencePeer(
    const std::map<uint32_t, std::string>& peers, uint32_t node_id,
    uint64_t boot_inc);
std::map<uint32_t, std::string> BuildProxyIpMap(
    const std::vector<uint32_t>& ids, const std::vector<std::string>& ips);
std::vector<ProxyMember> ParseProxyMembers(
    const std::vector<std::string>& entries,
    const std::map<uint32_t, std::string>& proxy_ips);
std::vector<uint32_t> ComputePartitionRoutes(
    uint32_t partition_count,
    const std::vector<uint32_t>& ordered_compute_node_ids,
    const std::vector<ProxyMember>& live_members);

}  // namespace spdk_env
