#include "util/fault_injection.h"
#include <openssl/sha.h>
#include "distributed_env_util/distributed_env_server.h"

#include <charconv>
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/blobfs_proxy_reconcile.h"
#include "distributed_env_util/calculate_byte_static.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_app.h"
#include "distributed_env_util/large_binary_file_manager.h"
#include "distributed_env_util/nvme_fail_io.h"
#include "distributed_env_util/rpc_setup.h"
#include "distributed_env_util/send_request_to_core.h"
#include "distributed_env_util/storage_node_manager.h"
#include "distributed_env_util/zookeeper_client.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "spdk/bdev.h"
#include "spdk/blob_bdev.h"
#include "spdk/blobfs.h"
#include "spdk/event.h"
#include "thread_safe_printx.h"
#include "xzxz.grpc.pb.h"
#include "xzxz_grpc_server.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>
#include <unistd.h>

extern "C" void spdk_fs_checkpoint_async(struct spdk_filesystem* fs,
                                         spdk_fs_op_complete cb_fn,
                                         void* cb_arg);

using thread_safe_print::FaTs;
using thread_safe_print::ThreadSafePrintLineToStdErr;

namespace spdk_env {
namespace {

using namespace std::chrono_literals;

bool IsPoolFile(std::string_view name) {
  return name.size() > kLargeBinaryFileName.size() &&
         name.starts_with(kLargeBinaryFileName) &&
         name.find_first_not_of("0123456789", kLargeBinaryFileName.size()) ==
             name.npos;
}

bool IsOrdinaryFile(std::string_view name) {
  return !name.empty() && name != "." && name != ".." &&
         name.find(char{0}) == name.npos && name.size() <= SPDK_FILE_NAME_MAX &&
         name != "CURRENT" && !name.ends_with(".dbtmp") && !IsPoolFile(name);
}

bool IsUrgentMetaFile_(std::string_view file_name) {
  return file_name.ends_with(".log") || file_name.starts_with("MANIFEST-");
}

std::optional<std::string> ComputeFenceFromRpc(
    const grpc::ServerContext& context) {
  const auto& metadata = context.client_metadata();
  const auto entry = metadata.find(grpc::string_ref(
      kComputeFenceRpcMetadata.data(), kComputeFenceRpcMetadata.size()));
  if (entry == metadata.end()) return std::nullopt;
  return std::string(entry->second.data(), entry->second.size());
}

[[noreturn]] void AbortProxy(const std::string& message) {
  ThreadSafePrintLineToStdErr("blobfs_proxy: ", message);
  _exit(1);
}

void RequireZk(const leveldb::Status& status, const std::string& operation) {
  if (!status.ok()) AbortProxy(operation + ": " + status.ToString());
}

class CreateSpaceReservation {
 public:
  CreateSpaceReservation() = default;
  CreateSpaceReservation(CreateSpaceReservation&& other) noexcept
      : left_(std::exchange(other.left_, nullptr)),
        reserved_(other.reserved_) {}
  CreateSpaceReservation(const CreateSpaceReservation&) = delete;
  CreateSpaceReservation& operator=(const CreateSpaceReservation&) = delete;

  ~CreateSpaceReservation() { Refund(); }

  void Refund() {
    if (auto* left = std::exchange(left_, nullptr)) {
      left->fetch_add(reserved_, std::memory_order_relaxed);
    }
  }

  bool TryReserve(std::atomic<int64_t>& left, int64_t bytes) {
    auto current = left.load(std::memory_order_relaxed);
    while (current >= bytes) {
      if (left.compare_exchange_weak(current, current - bytes,
                                     std::memory_order_relaxed)) {
        left_ = &left;
        reserved_ = bytes;
        return true;
      }
    }
    return false;
  }

  void Commit(std::atomic<int64_t>& left, int64_t actual_size) {
    if (actual_size != reserved_) {
      left.fetch_add(reserved_ - actual_size, std::memory_order_relaxed);
    }
    left_ = nullptr;
  }

 private:
  std::atomic<int64_t>* left_ = nullptr;
  int64_t reserved_ = 0;
};

}  // namespace

bool BlobfsFileEnvServer::DeleteZkPathsBatched(
    const std::vector<std::string>& paths) {
  for (size_t off = 0; off < paths.size(); off += kZkScanBatch) {
    std::lock_guard budget(scan_budget_);
    const size_t n = std::min(kZkScanBatch, paths.size() - off);
    std::vector<ZookeeperClient::PendingRequest> pending(n);
    std::vector<leveldb::Status> statuses(n);
    for (size_t i = 0; i < n; ++i) {
      statuses[i] = zk_client_->DeleteNodeAsync(paths[off + i], &pending[i],
                                                ZkRequestPriority::kBackground);
    }
    bool ok = true;
    for (size_t i = 0; i < n; ++i) {
      const auto status = pending[i]
                              ? ZookeeperClient::WaitForRequest(pending[i])
                              : statuses[i];
      if (!status.ok() && !status.IsNotFound()) {
        ThreadSafePrintLineToStdErr("add_replica delete zk failed ",
                                    status.ToString());
        ok = false;
      }
    }
    if (!ok) return false;
  }
  return true;
}

void BlobfsFileEnvServer::FetchZkMetas(
    const std::vector<std::string>& paths,
    std::vector<BlobfsDistributedFileMeta>* metas,
    std::vector<leveldb::Status>* statuses) {
  metas->clear();
  metas->resize(paths.size());
  statuses->assign(paths.size(), leveldb::Status());
  for (size_t off = 0; off < paths.size(); off += kZkScanBatch) {
    std::lock_guard budget(scan_budget_);
    const size_t n = std::min(kZkScanBatch, paths.size() - off);
    std::vector<ZookeeperClient::PendingRequest> pending(n);
    for (size_t i = 0; i < n; ++i) {
      (*statuses)[off + i] = zk_client_->GetDataOfNodeAsync(
          paths[off + i], &pending[i], ZkRequestPriority::kBackground);
    }
    for (size_t i = 0; i < n; ++i) {
      if (pending[i]) {
        (*statuses)[off + i] =
            ZookeeperClient::WaitForRequest(pending[i], &(*metas)[off + i]);
        pending[i].reset();
      }
    }
  }
}

BlobfsFileEnvServer::SlotGate::SharedGuard::~SharedGuard() {
  if (gate_) gate_->ReleaseShared(shard_);
}

BlobfsFileEnvServer::SlotGate::SharedGuard::SharedGuard(
    SharedGuard&& other) noexcept
    : gate_(std::exchange(other.gate_, nullptr)), shard_(other.shard_) {}

BlobfsFileEnvServer::SlotGate::SharedGuard&
BlobfsFileEnvServer::SlotGate::SharedGuard::operator=(
    SharedGuard&& other) noexcept {
  if (this != &other) {
    if (gate_) gate_->ReleaseShared(shard_);
    gate_ = std::exchange(other.gate_, nullptr);
    shard_ = other.shard_;
  }
  return *this;
}

BlobfsFileEnvServer::SlotGate::ExclusiveGuard::~ExclusiveGuard() {
  gate_->ReleaseExclusive();
}

BlobfsFileEnvServer::SlotGate::SharedGuard
BlobfsFileEnvServer::SlotGate::AcquireShared() {
  static std::atomic<size_t> next_shard{0};
  static thread_local const auto shard =
      next_shard.fetch_add(1, std::memory_order_relaxed) & (64 - 1);
  for (;;) {
    shards_[shard].active.fetch_add(1);
    if (!exclusive_requested_.load()) return SharedGuard(this, shard);
    ReleaseShared(shard);
    exclusive_requested_.wait(true);
  }
}

void BlobfsFileEnvServer::SlotGate::ReleaseShared(size_t shard) {
  auto& active = shards_[shard].active;
  if (active.fetch_sub(1) == 1 && exclusive_requested_.load()) {
    active.notify_one();
  }
}

BlobfsFileEnvServer::SlotGate::ExclusiveGuard
BlobfsFileEnvServer::SlotGate::AcquireExclusive() {
  {
    std::unique_lock lock(exclusive_mutex_);
    exclusive_cv_.wait(lock, [this] { return !exclusive_requested_.load(); });
    exclusive_requested_.store(true);
  }

  for (auto& shard : shards_) {
    for (auto active = shard.active.load(); active != 0;
         active = shard.active.load()) {
      shard.active.wait(active);
    }
  }
  return ExclusiveGuard(this);
}

void BlobfsFileEnvServer::SlotGate::ReleaseExclusive() {
  std::lock_guard lock(exclusive_mutex_);
  exclusive_requested_.store(false);
  exclusive_requested_.notify_all();
  exclusive_cv_.notify_one();
}

BlobfsFileEnvServer::FileKeys::Shard& BlobfsFileEnvServer::FileKeys::ShardFor(
    const std::string& name) {
  return shards_[std::hash<std::string>{}(name) % shards_.size()];
}

const BlobfsFileEnvServer::FileKeys::Key* BlobfsFileEnvServer::FileKeys::Enter(
    Key key) {
  auto& shard = ShardFor(key.second);
  for (;;) {
    std::shared_ptr<std::atomic<bool>> active;
    {
      std::lock_guard lock(shard.mutex);
      const auto found = shard.active.find(key);
      if (found == shard.active.end()) {
        auto inserted = shard.active.emplace(
            std::move(key), std::make_shared<std::atomic<bool>>(true));
        return &inserted.first->first;
      }
      active = found->second;
    }
    active->wait(true);
  }
}

void BlobfsFileEnvServer::FileKeys::Leave(const Key& key) {
  auto& shard = ShardFor(key.second);
  std::shared_ptr<std::atomic<bool>> active;
  {
    std::lock_guard lock(shard.mutex);
    active = std::move(shard.active.extract(key).mapped());
  }
  active->store(false);
  active->notify_all();
}

BlobfsFileEnvServer::FileKeys::Guard::Guard(FileKeys& keys, uint64_t copy,
                                            const std::string& name)
    : keys_(&keys), key_(keys.Enter({copy, name})) {}

BlobfsFileEnvServer::FileKeys::Guard::Guard(Guard&& other) noexcept
    : keys_(std::exchange(other.keys_, nullptr)), key_(other.key_) {}

BlobfsFileEnvServer::FileKeys::Guard&
BlobfsFileEnvServer::FileKeys::Guard::operator=(Guard&& other) noexcept {
  if (this != &other) {
    Release();
    keys_ = std::exchange(other.keys_, nullptr);
    key_ = other.key_;
  }
  return *this;
}

BlobfsFileEnvServer::FileKeys::Guard::~Guard() { Release(); }

void BlobfsFileEnvServer::FileKeys::Guard::Release() {
  if (!keys_) return;
  keys_->Leave(*key_);
}

BlobfsFileEnvServer::BlobfsFileEnvServer(
    int grpc_port,
    const std::vector<std::vector<std::string>>&
        storage_node_names_for_each_copy,
    uint32_t blobfs_partition_count, bool blobfs_layout_publish,
    uint32_t self_node_id, const std::string& instance_id,
    const std::string& hostnqn, DistributedEnvApp* app_manager)
    : copy_cnt_(storage_node_names_for_each_copy.size()),
      blobfs_partition_count_(blobfs_partition_count),
      blobfs_layout_publish_(blobfs_layout_publish),
      self_member_{self_node_id, instance_id,
                   FormatProxyMemberName(self_node_id, instance_id)},
      member_path_(kBlobfsProxyMembersZkNode + "/" + self_member_.entry_name),
      hostnqn_(hostnqn),
      rebound_slot_gen_(copy_cnt_, 0),
      slot_gates_(copy_cnt_),
      pool_ready_versions_(copy_cnt_,
                           std::vector<int32_t>(blobfs_partition_count_, -1)),
      failed_storage_slots_(copy_cnt_),
      session_epoch_(app_manager->GetZkClient()->SessionEpoch()),
      partition_states_(blobfs_partition_count),
      occupied_(copy_cnt_ * blobfs_partition_count_),
      grpc_server_port_(grpc_port),
      storage_nodes_names_for_each_copy_(storage_node_names_for_each_copy),
      app_manager_(app_manager),
      zk_client_(app_manager->GetZkClient()) {
  const auto& config = my_config::g_xz_config;
  const auto& ids = config.GetComputeNodeIds();
  block_alloc_ = std::make_unique<BlockAllocEnvServer>(
      std::make_shared<RealBlockAllocZkBackend>(zk_client_),
      std::vector<uint64_t>(copy_cnt_),
      std::set<uint32_t>(ids.begin(), ids.end()));
  block_alloc_->zk_client_ = zk_client_;
  block_alloc_->storage_node_names_for_each_copy_ =
      storage_nodes_names_for_each_copy_;
  block_alloc_->stopping_ = &stop_membership_;
  for (auto& state : partition_states_) state.store(kNotOwned);
  for (auto& failed : failed_storage_slots_) failed.store(false);
}

void BlobfsFileEnvServer::Start() {
  CheckSession_();
  nvmf_host_core_list_ = app_manager_->GetNvmfHostCpuCores();
  if (nvmf_host_core_list_.empty()) AbortProxy("no BlobFS reactor cores");
  std::vector<std::string> paths{kZkRootNode + kBlobfsProxySlotReplaceZkNode};
  for (uint64_t c = 0; c < copy_cnt_; ++c) {
    const auto slot = std::to_string(c);
    for (uint32_t p = 0; p < blobfs_partition_count_; ++p) {
      paths.push_back(kZkRootNode + BlobfsPartitionRootZkPath(c, p));
    }
    paths.push_back(kZkRootNode + kLargeBinaryFilesZkNode + slot);
    paths.push_back(kZkRootNode + kBlobfsProxyPoolReadyZkNode + "/" + slot);
  }
  RequireZk(zk_client_->EnsureParentPaths(paths), "create file roots");

  spdk_fs_set_cache_size(512);
  EnsureBlobfsLayout_();
  BuildBlobfsManagers_();
  StartFileRpc_(my_config::g_xz_config.GetBlobfsProxyIp() + ":" +
                std::to_string(grpc_server_port_));
  CheckSession_();
  RequireZk(zk_client_->CreateEphemeralSync(member_path_, ""),
            "register member");
  RefreshMembership_(true);
  AcquireAssignedPartitions_();
  startup_phase_ = false;
  CheckSession_();
  membership_thread_ = std::thread([this] { WatchMembership_(); });
}

void BlobfsFileEnvServer::StepDownBlockAlloc() {
  if (block_alloc_) block_alloc_->StepDownToStandby();
}

bool BlobfsFileEnvServer::RecoverBlockAlloc_(const std::string& address) {
  uint64_t epoch;
  auto status = block_alloc_->RecoverFromPersistentStore(address, &epoch);
  if (!status.ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr("allocator recovery: ",
                                                   status.ToString());
    return false;
  }
  const auto& config = my_config::g_xz_config;
  const auto main = my_config::LastOctetAfterPrefix(
                        config.GetMainNodeIp(), config.GetClusterIpPrefix()) -
                    1;
  const auto& owners = config.GetReplicaSlotOwnerNodeIds();
  for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
    auto& pool = block_alloc_->pools_[slot];
    {
      std::shared_lock lock(pool.mu);
      if (pool.rebuilding) continue;
    }
    if (!block_alloc_->AuthorizeCommittedRetirement(slot, main).ok() ||
        (slot && slot <= owners.size() &&
         !block_alloc_->AuthorizeCommittedRetirement(slot, owners[slot - 1])
              .ok()))
      return false;
  }
  std::string data;
  if (!zk_client_->GetNodeDataSync(kBlobfsProxyBlockAllocOwnerZkNode, &data)
           .ok() ||
      data != address || stop_membership_ ||
      zk_client_->SessionEpoch() != session_epoch_)
    return false;
  status =
      zk_client_->GetNodeDataSync(kBlobfsProxyBlockAllocReadyZkNode, &data);
  if (!status.ok() && !status.IsNotFound()) return false;
  return zk_client_
      ->FencedMultiSyncWithVersion(
          kBlobfsProxyBlockAllocEpochZkNode,
          block_alloc_->owner_epoch_zk_version_,
          {{status.ok() ? ZkMultiOp::kSet : ZkMultiOp::kCreate,
            kBlobfsProxyBlockAllocReadyZkNode, -1,
            std::to_string(epoch) + "|" + address}})
      .ok();
}

void BlobfsFileEnvServer::StartBlockAllocElection() {
  block_alloc_thread_ = std::thread([this] {
    pthread_setname_np(pthread_self(), "block_alloc_ha");
    static ZkChildrenWatch watch;
    const auto address = my_config::g_xz_config.GetBlobfsProxyIp() + ":" +
                         std::to_string(grpc_server_port_);
    const auto& path = kBlobfsProxyBlockAllocOwnerZkNode;
    bool acquired = false;
    bool armed = false;
    while (!stop_membership_ && zk_client_->SessionEpoch() == session_epoch_) {
      bool owner = false;
      if (watch.fired.exchange(false)) armed = false;
      if (zk_client_->SessionState() == ZkSessionState::kConnected) {
        if (!armed) {
          std::vector<std::string> children;
          armed = zk_client_
                      ->GetChildrenWithWatch(kBlobfsProxyRootZkNode, &children,
                                             &watch)
                      .ok();
        }
        std::string current;
        auto status = zk_client_->GetNodeDataSync(path, &current);
        if (status.IsNotFound()) {
          StepDownBlockAlloc();
          const auto created = zk_client_->CreateEphemeralSync(path, address);
          owner = created.ok();
          acquired = owner || (created.IsIOError() &&
                               !FileRpcStatusIsNodeExists(created.ToString()));
        } else if (status.ok()) {
          if (current != address) acquired = false;
          owner = acquired;
        }
        if (owner &&
            block_alloc_->role_ != BlockAllocEnvServer::Role::kActive &&
            !RecoverBlockAlloc_(address))
          StepDownBlockAlloc();
      }
      if (!owner) StepDownBlockAlloc();
      std::unique_lock lock(watch.mu);
      watch.cv.wait_for(lock, 200ms,
                        [&] { return watch.fired.load() || stop_membership_; });
    }
    StepDownBlockAlloc();
  });
}

void BlobfsFileEnvServer::CloseLocalWriteAdmission() {
  admission_closed_.store(true, std::memory_order_release);
  for (auto& state : partition_states_) {
    state.store(kNotOwned, std::memory_order_release);
  }
}

void BlobfsFileEnvServer::CheckSession_() const {
  if (admission_closed_.load(std::memory_order_acquire) ||
      zk_client_->SessionEpoch() != session_epoch_ ||
      zk_client_->SessionState() != ZkSessionState::kConnected) {
    AbortProxy("session changed during partition acquisition");
  }
}

const char* BlobfsFileEnvServer::PartitionError_(uint32_t partition) const {
  if (admission_closed_.load(std::memory_order_acquire)) {
    return kBlobfsProxyNotOwnerStatus;
  }
  switch (partition_states_[partition].load(std::memory_order_acquire)) {
    case kWritable:
      return nullptr;
    case kLoading:
      return kBlobfsProxyLoadingStatus;
    default:
      return kBlobfsProxyNotOwnerStatus;
  }
}

void BlobfsFileEnvServer::RefreshMembership_(bool startup) {
  const auto& cfg = my_config::g_xz_config;
  const auto ordered_ids = cfg.GetProxyNodeIds();
  const auto ips = BuildProxyIpMap(ordered_ids, cfg.GetComputeNodeIpList());
  auto& watch = zk_client_->ChildrenWatch();
  const auto deadline = std::chrono::steady_clock::now() + 60s;
  do {
    CheckSession_();
    watch.fired.exchange(false, std::memory_order_acq_rel);
    std::vector<std::string> children;
    RequireZk(zk_client_->GetChildrenWithWatch(kBlobfsProxyMembersZkNode,
                                               &children, &watch),
              "watch members");
    auto live = ParseProxyMembers(children, ips);
    if (startup && live.size() != ordered_ids.size()) {
      std::unique_lock<std::mutex> lock(watch.mu);
      while (!watch.cv.wait_for(lock, 100ms, [&] {
        return watch.fired.load(std::memory_order_acquire);
      }) && std::chrono::steady_clock::now() < deadline) {
        CheckSession_();
      }
      continue;
    }
    if (startup) {
      for (const auto& member : live) {
        initial_member_entries_.emplace(member.node_id, member.entry_name);
      }
    } else {
      live.erase(std::remove_if(live.begin(), live.end(),
                                [&](const auto& m) {
                                  return initial_member_entries_.at(
                                             m.node_id) != m.entry_name;
                                }),
                 live.end());
    }
    const auto own =
        std::find_if(live.begin(), live.end(), [&](const auto& member) {
          return member.entry_name == self_member_.entry_name;
        });
    if (own == live.end()) AbortProxy("own membership entry is absent");

    auto routes = std::make_shared<const std::vector<uint32_t>>(
        ComputePartitionRoutes(blobfs_partition_count_, ordered_ids, live));
    std::atomic_store(&routes_, std::move(routes));
    return;
  } while (std::chrono::steady_clock::now() < deadline);
  AbortProxy("startup membership barrier timed out");
}

void BlobfsFileEnvServer::WatchMembership_() {
  auto& watch = zk_client_->ChildrenWatch();
  while (!stop_membership_.load(std::memory_order_acquire)) {
    if (!watch.fired.load(std::memory_order_acquire)) {
      std::unique_lock<std::mutex> lock(watch.mu);
      watch.cv.wait_for(lock, 100ms);
      continue;
    }
    if (zk_client_->SessionState() != ZkSessionState::kConnected) {
      std::unique_lock<std::mutex> lock(watch.mu);
      watch.cv.wait_for(lock, 100ms);
      continue;
    }
    do {
      RefreshMembership_(false);
    } while (watch.fired.load(std::memory_order_acquire));
    AcquireAssignedPartitions_();
  }
}

void BlobfsFileEnvServer::AcquireAssignedPartitions_() {
  auto& watch = zk_client_->ChildrenWatch();
  for (;;) {
    while (watch.fired.load(std::memory_order_acquire))
      RefreshMembership_(false);
    const auto routes = std::atomic_load(&routes_);
    std::vector<uint32_t> batch;
    for (uint32_t p = 0; p < routes->size(); ++p) {
      if ((*routes)[p] == self_member_.node_id &&
          partition_states_[p].load(std::memory_order_acquire) == kNotOwned) {
        batch.push_back(p);
      }
    }
    if (batch.empty()) break;
    AcquirePartitionBatch_(batch);
  }

  std::string owned;
  for (uint32_t p = 0; p < blobfs_partition_count_; ++p) {
    if (partition_states_[p].load(std::memory_order_acquire) != kWritable)
      continue;
    if (!owned.empty()) owned += ",";
    owned += std::to_string(p);
  }
  thread_safe_print::ThreadSafePrintLine(
      "blobfs_proxy node=", self_member_.node_id, " owned_partitions=", owned,
      " loaded_subvolumes=", loaded_subvolumes_);
}

bool BlobfsFileEnvServer::ClaimPartition_(uint32_t partition) {
  partition_states_[partition].store(kLoading, std::memory_order_release);
  const std::string suffix = "/" + std::to_string(partition);
  const std::string owner_path = kBlobfsProxyOwnersZkNode + suffix;
  const auto deadline = std::chrono::steady_clock::now() + 60s;
  auto& watch = zk_client_->ChildrenWatch();
  for (;;) {
    CheckSession_();
    while (watch.fired.load(std::memory_order_acquire))
      RefreshMembership_(false);
    if ((*std::atomic_load(&routes_))[partition] != self_member_.node_id) {
      partition_states_[partition].store(kNotOwned, std::memory_order_release);
      return false;
    }
    const auto claimed =
        zk_client_->CreateEphemeralSync(owner_path, self_member_.entry_name);
    if (claimed.ok()) return true;
    if (!FileRpcStatusIsNodeExists(claimed.ToString()) ||
        std::chrono::steady_clock::now() >= deadline) {
      RequireZk(claimed, "claim " + owner_path);
    }
    std::unique_lock<std::mutex> lock(watch.mu);
    watch.cv.wait_for(lock, 50ms);
  }
}

void BlobfsFileEnvServer::RecordPartitionMount_(uint32_t partition) {
  const std::string suffix = "/" + std::to_string(partition);
  const auto owner_path = kBlobfsProxyOwnersZkNode + suffix;
  const std::string last_mount = kBlobfsProxyLastMountZkNode + suffix;
  std::string previous;
  int32_t version = -1;
  const auto read =
      zk_client_->GetNodeDataSyncWithStat(last_mount, &previous, &version);
  LastMountRecord record{self_member_.entry_name, hostnqn_,
                         std::vector<uint64_t>(copy_cnt_, 0)};
  if (!read.IsNotFound()) {
    RequireZk(read, "read " + last_mount);
    LastMountRecord previous_mount;
    if (!ParseLastMountRecord(previous, &previous_mount) ||
        previous_mount.slot_gens.size() != copy_cnt_) {
      AbortProxy("invalid last mount record: " + last_mount);
    }
    record.slot_gens = std::move(previous_mount.slot_gens);
    if (previous_mount.hostnqn != hostnqn_) {
      DrainPreviousHost_(partition, owner_path, previous_mount.hostnqn);
    }
  }
  VerifyPartitionOwner_(owner_path);
  RequireZk(zk_client_->MultiSync(
                {{ZkMultiOp::kCheck, member_path_, -1, {}},
                 {ZkMultiOp::kCheck, owner_path, -1, {}},
                 {read.IsNotFound() ? ZkMultiOp::kCreate : ZkMultiOp::kSet,
                  last_mount, version, FormatLastMountRecord(record)}}),
            "publish " + last_mount);
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=proxy_last_mount_updated realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) +
      " partition=" + std::to_string(partition) +
      " member=" + self_member_.entry_name + " hostnqn=" + hostnqn_);
  CheckSession_();
}

leveldb::Status BlobfsFileEnvServer::ReadSlotReplace_(
    uint64_t slot, SlotReplaceRecord* record) {
  const auto path = SlotReplaceZkPath(slot);
  std::string data;
  const auto status = zk_client_->GetNodeDataSync(path, &data);
  if (!status.ok()) return status;
  if (!ParseSlotReplaceRecord(data, record) || record->slot != slot) {
    return leveldb::Status::Corruption("invalid slot replacement", path);
  }
  return leveldb::Status::OK();
}

void BlobfsFileEnvServer::AcquirePartitionBatch_(
    const std::vector<uint32_t>& partitions) {
  std::lock_guard recovery_lock(partition_recovery_mu_);
  std::vector<uint32_t> claimed;
  for (const auto partition : partitions) {
    if (ClaimPartition_(partition)) claimed.push_back(partition);
  }
  if (claimed.empty()) return;

  std::vector<SlotReplaceRecord> replacements(copy_cnt_);
  for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
    const auto status = ReadSlotReplace_(slot, &replacements[slot]);
    if (status.IsNotFound()) continue;
    RequireZk(status, "read replacement for slot " + std::to_string(slot));
    if (replacements[slot].state == "rebuilding")
      block_alloc_->SetSlotRebuilding(slot, true);
    auto slot_lock = slot_gates_[slot].AcquireExclusive();
    if (rebound_slot_gen_[slot] < replacements[slot].generation) {
      for (uint32_t p = 0; p < blobfs_partition_count_; ++p) {
        if (partition_states_[p].load(std::memory_order_acquire) != kNotOwned &&
            !FenceSlotPartitionBeforeRebind_(slot, p, replacements[slot])) {
          AbortProxy("cannot fence replacement slot " + std::to_string(slot));
        }
      }
    }
    if (!EnsureSlotRebound_(slot, replacements[slot])) {
      AbortProxy("cannot rebind replacement slot " + std::to_string(slot));
    }
  }

  std::vector<std::vector<bool>> rebuilding(blobfs_partition_count_);
  std::vector<std::vector<bool>> ready(blobfs_partition_count_);
  for (const auto partition : claimed) {
    RecordPartitionMount_(partition);
    rebuilding[partition].resize(copy_cnt_);
    ready[partition].resize(copy_cnt_);
    std::vector<uint64_t> slots;
    bool allow_unavailable = copy_cnt_ > 1;
    for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
      const auto path = BlobfsPoolReadyZkPath(slot, partition);
      std::string marker;
      int32_t version = -1;
      const auto status =
          zk_client_->GetNodeDataSyncWithStat(path, &marker, &version);
      if (!status.IsNotFound()) RequireZk(status, "read " + path);
      const auto& replacement = replacements[slot];
      ready[partition][slot] =
          status.ok() &&
          PoolReadyMatchesGeneration(marker, replacement.generation);
      if (ready[partition][slot])
        pool_ready_versions_[slot][partition] = version;
      const bool needs_rebuild = SlotPartitionNeedsRebuild(replacement, marker);
      if (needs_rebuild) {
        rebuilding[partition][slot] = true;
        continue;
      }
      if (!ready[partition][slot] &&
          (replacement.generation != 0 || !status.IsNotFound())) {
        AbortProxy("unexpected pool ready generation: " + path);
      }
      allow_unavailable |= replacement.state == "rebuilding";
      slots.push_back(slot);
    }
    thread_safe_print::ThreadSafePrintLine(
        "FA_TS tag=proxy_partition_load realtime_ns=" +
        std::to_string(thread_safe_print::FaRealtimeNs()) + " partition=" +
        std::to_string(partition) + " member=" + self_member_.entry_name);
    loaded_subvolumes_ += InitBlobFs_(partition, slots, allow_unavailable);
    if (!CheckpointLoadedBlobfsSync_(partition, slots)) {
      AbortProxy("cannot checkpoint partition " + std::to_string(partition));
    }
  }

  auto orphans = ReconcilePartitionBatch_(claimed, rebuilding);
  for (const auto partition : claimed) {
    const auto owner_path =
        kBlobfsProxyOwnersZkNode + "/" + std::to_string(partition);
    for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
      if (rebuilding[partition][slot]) continue;
      if (!ProvisionLargeBinaryFilesForSlot_(slot, partition,
                                             ready[partition][slot])) {
        AbortProxy("large binary pool provision failed for " +
                   BlobfsPoolReadyZkPath(slot, partition));
      }
      if (!ready[partition][slot]) {
        const auto path = BlobfsPoolReadyZkPath(slot, partition);
        RequireZk(zk_client_->CreateNodeSyncWithStat(
                      path, "0", &pool_ready_versions_[slot][partition]),
                  "publish " + path);
      }
    }
    for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
      if (!rebuilding[partition][slot]) continue;
      auto slot_lock = slot_gates_[slot].AcquireExclusive();
      if (!RebuildSlotPartition_(slot, partition, replacements[slot])) {
        AbortProxy("cannot resume replacement for " +
                   BlobfsPoolReadyZkPath(slot, partition));
      }
    }
    VerifyPartitionOwner_(owner_path);
    partition_states_[partition].store(kWritable, std::memory_order_release);
    thread_safe_print::ThreadSafePrintLine(
        "FA_TS tag=proxy_partition_writable realtime_ns=" +
        std::to_string(thread_safe_print::FaRealtimeNs()) + " partition=" +
        std::to_string(partition) + " member=" + self_member_.entry_name);
  }
  if (!orphans.empty()) {
    orphan_workers_.emplace_back([this, work = std::move(orphans)] {
      for (const auto& [partition, writers] : work) {
        for (auto [node, boot] : writers) {
          if (stop_membership_.load()) return;
          const auto path = ComputeFenceZkPath(node, boot);
          const auto status = ReconcileDeadComputeObjects_(path, partition);
          if (!status.ok()) {
            ThreadSafePrintLineToStdErr(
                "BlobFS orphan deletion failed partition=", partition,
                " writer=", path, " error=", status.ToString());
          }
        }
      }
    });
  }
}

void BlobfsFileEnvServer::VerifyPartitionOwner_(
    const std::string& owner_path) const {
  CheckSession_();
  std::string held;
  RequireZk(zk_client_->GetNodeDataSync(owner_path, &held),
            "verify " + owner_path);
  if (held != self_member_.entry_name)
    AbortProxy("ownership lost for " + owner_path);
  CheckSession_();
}

void BlobfsFileEnvServer::DrainPreviousHost_(
    uint32_t partition, const std::string& owner_path,
    const std::string& previous_hostnqn) {
  const auto& config = my_config::g_xz_config;
  const auto& storage_ips = config.GetStorageNodeIpMap();
  std::set<std::string> targets;
  for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
    if (failed_storage_slots_[slot].load(std::memory_order_acquire)) continue;
    for (const auto& parent : blobfs_present_parents_for_each_copy_[slot]) {
      const auto found = storage_ips.find(parent);
      if (found == storage_ips.end() ||
          my_config::LastOctetAfterPrefix(found->second,
                                          config.GetClusterIpPrefix()) < 0) {
        AbortProxy("no experiment drain endpoint for " + parent);
      }
      targets.insert(found->second);
    }
  }
  const size_t target_count = targets.size();
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=proxy_drain_start realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) + " partition=" +
      std::to_string(partition) + " prev_hostnqn=" + previous_hostnqn +
      " targets=" + std::to_string(target_count));

  constexpr int kDrainAttempts = 3;
  for (int attempt = 1; !targets.empty(); ++attempt) {
    VerifyPartitionOwner_(owner_path);
    std::map<std::string, std::future<StorageDrainResult>> drains;
    for (const auto& ip : targets) {
      drains.emplace(
          ip, std::async(
                  std::launch::async, [this, &previous_hostnqn, ip, &config] {
                    StorageDrainResult result;
                    result.status = storage_drain_client_.DrainHost(
                        ip, config.GetStorageDrainPort(), previous_hostnqn,
                        &result.target_gen, &result.error);
                    return result;
                  }));
    }
    for (auto& [ip, drain] : drains) {
      const auto result = drain.get();
      if (result.status == StorageDrainStatus::kOk) {
        targets.erase(ip);
        thread_safe_print::ThreadSafePrintLine(
            "STORAGE_HOST_DRAIN_ACK partition=" + std::to_string(partition) +
            " prev_hostnqn=" + previous_hostnqn + " target=" + ip +
            " target_gen=" + std::to_string(result.target_gen));
      } else if (result.status == StorageDrainStatus::kError ||
                 attempt == kDrainAttempts) {
        AbortProxy("drain " + previous_hostnqn + " on " + ip + ": " +
                   result.error);
      }
    }
    if (!targets.empty()) std::this_thread::sleep_for(100ms);
  }
  VerifyPartitionOwner_(owner_path);
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=proxy_drain_done realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) + " partition=" +
      std::to_string(partition) + " prev_hostnqn=" + previous_hostnqn +
      " targets=" + std::to_string(target_count) + " ok=1");
}

BlobfsFileEnvServer::ComputeObjectGate&
BlobfsFileEnvServer::GetComputeObjectGate_(const std::string& path) {
  std::lock_guard lock(compute_object_gates_mu_);
  return compute_object_gates_.try_emplace(path).first->second;
}

leveldb::Status BlobfsFileEnvServer::ReadComputeObjectBinding_(
    const std::string& path, bool drained) {
  uint32_t node_id;
  uint64_t boot_inc;
  const auto& config = my_config::g_xz_config;
  const auto& ids = config.GetComputeNodeIds();
  if (!ParseComputeFenceZkPath(path, &node_id, &boot_inc)) {
    return leveldb::Status::InvalidArgument("invalid compute fence path");
  }
  const auto node = std::find(ids.begin(), ids.end(), node_id);
  if (node == ids.end())
    return leveldb::Status::InvalidArgument("unknown compute node");
  const auto& ip = config.GetComputeNodeIpList()[node - ids.begin()];
  std::string data;
  int32_t version = -1;
  const auto status =
      zk_client_->GetNodeDataSyncWithStat(path, &data, &version);
  if (!status.ok()) return status;
  const auto expected = BuildComputeHostNqn(node_id, boot_inc) + " " + ip +
                        " " + std::to_string(boot_inc) +
                        (drained ? " drained" : "");
  if (data != expected || version != (drained ? 2 : 0)) {
    return leveldb::Status::Aborted("unexpected compute fence state", path);
  }
  return leveldb::Status::OK();
}

std::optional<BlobfsFileEnvServer::SlotGate::SharedGuard>
BlobfsFileEnvServer::AdmitDeferredObject_(const std::string& path,
                                          BlobfsWriterId* identity) {
  uint32_t node_id;
  uint64_t boot_inc;
  if (!ParseComputeFenceZkPath(path, &node_id, &boot_inc)) return std::nullopt;
  auto& boot = GetComputeObjectGate_(path);
  auto guard = boot.gate.AcquireShared();
  if (boot.closed) return std::nullopt;
  if (!boot.verified.load(std::memory_order_acquire)) {
    if (!ReadComputeObjectBinding_(path, false).ok()) return std::nullopt;
    boot.verified.store(true, std::memory_order_release);
  }
  if (identity) *identity = {node_id, boot_inc};
  return guard;
}

std::optional<BlobfsFileEnvServer::DeferredCreate>
BlobfsFileEnvServer::AdmitDeferredCreate_(const std::string& caller_path,
                                          const CreateFilePbArg& request) {
  if (caller_path.empty() ||
      request.has_writer_node_id() != request.has_writer_boot_inc()) {
    return std::nullopt;
  }
  const auto writer_path = request.has_writer_node_id()
                               ? ComputeFenceZkPath(request.writer_node_id(),
                                                    request.writer_boot_inc())
                               : std::string{};
  const bool distinct = !writer_path.empty() && writer_path != caller_path;
  const bool writer_first = distinct && writer_path < caller_path;
  BlobfsWriterId writer;
  auto first =
      AdmitDeferredObject_(writer_first ? writer_path : caller_path, &writer);
  if (!first) return std::nullopt;
  DeferredCreate create{writer, std::move(*first), std::nullopt};
  if (distinct) {
    create.second_guard =
        AdmitDeferredObject_(writer_first ? caller_path : writer_path,
                             writer_first ? nullptr : &create.writer);
    if (!create.second_guard) return std::nullopt;
  }
  return create;
}

bool BlobfsFileEnvServer::AdmitMutation_(
    const grpc::ServerContext& context, std::string* fence,
    std::optional<SlotGate::SharedGuard>* guard) {
  auto path = ComputeFenceFromRpc(context);
  if (!path) return true;
  *fence = std::move(*path);
  *guard = AdmitDeferredObject_(*fence, nullptr);
  return guard->has_value();
}

leveldb::Status BlobfsFileEnvServer::QuiesceDeadComputeObjects_(
    const std::string& path) {
  const auto status = ReadComputeObjectBinding_(path, true);
  if (!status.ok()) return status;
  auto& boot = GetComputeObjectGate_(path);
  auto guard = boot.gate.AcquireExclusive();
  boot.closed = true;
  return leveldb::Status::OK();
}

size_t BlobfsFileEnvServer::CountUnpublishedSsts_(
    WriterBoot writer, const std::string& storage,
    const std::vector<StorageNodeFsMetaManager::ListedBlobfsFile>& files,
    const std::map<std::string, std::string>& published) {
  return std::count_if(files.begin(), files.end(), [&](const auto& file) {
    if (!file.writer || file.writer->node_id != writer.first ||
        file.writer->boot_inc != writer.second ||
        !(file.name.ends_with(".ldb") || file.name.ends_with(".sst")))
      return false;
    auto it = published.find(file.name);
    return it == published.end() || it->second != storage;
  });
}

leveldb::Status BlobfsFileEnvServer::ReconcileDeadComputeObjects_(
    const std::string& path, uint32_t partition) {
  uint32_t node;
  uint64_t boot;
  if (!ParseComputeFenceZkPath(path, &node, &boot)) {
    return leveldb::Status::InvalidArgument("invalid compute fence path");
  }
  auto status = QuiesceDeadComputeObjects_(path);
  if (!status.ok()) return status;
  for (uint64_t copy = 0; copy < copy_cnt_; ++copy) {
    auto slot = slot_gates_[copy].AcquireShared();
    if (const auto* error = PartitionError_(partition))
      return leveldb::Status::Aborted(error);
    if (failed_storage_slots_[copy].load(std::memory_order_acquire)) continue;
    const auto& managers = managers_by_partition_[copy][partition];
    std::map<std::string, StorageNodeFsMetaManager*> candidates;
    for (auto* manager : managers) {
      if (!manager->fs_ptr_)
        return leveldb::Status::IOError("BlobFS subvolume unavailable");
      for (auto& file : manager->ListFilesWithSizeSync_()) {
        if (file.writer && file.writer->node_id == node &&
            file.writer->boot_inc == boot) {
          if (!IsOrdinaryFile(file.name) ||
              InitialPartitionForFile(file.name, blobfs_partition_count_) !=
                  partition ||
              !candidates.emplace(file.name, manager).second) {
            return leveldb::Status::Corruption("invalid dead writer file",
                                               file.name);
          }
        }
      }
    }
    if (candidates.empty()) continue;
    PartitionDirectorySnapshot snapshot;
    status = ScanPartitionDirectory_(copy, partition, &snapshot);
    if (!status.ok()) return status;
    if (!snapshot.undecodable_names.empty()) {
      return leveldb::Status::Corruption("cannot verify BlobFS references");
    }
    for (const auto& file : snapshot.files) candidates.erase(file.name);
    if (candidates.empty()) continue;
    std::vector<FileKeys::Guard> keys;
    keys.reserve(candidates.size());
    for (const auto& [name, manager] : candidates)
      keys.emplace_back(file_keys_, copy, name);
    std::vector<std::string> published;
    status = zk_client_->GetChildrenOfNodeSync(
        BlobfsPartitionRootZkPath(copy, partition), published,
        ZkRequestPriority::kBackground);
    if (!status.ok()) return status;
    for (const auto& name : published) candidates.erase(name);
    SlotReplaceRecord record;
    status = ReadSlotReplace_(copy, &record);
    if (!status.ok() && !status.IsNotFound()) return status;
    if (status.IsNotFound()
            ? rebound_slot_gen_[copy] != 0
            : record.state != "ready" ||
                  record.generation != rebound_slot_gen_[copy]) {
      return leveldb::Status::Aborted("dead writer storage generation changed");
    }
    auto& files = Files_(copy, partition);
    for (const auto& [name, manager] : candidates) {
      if (files.Find(name) != manager) continue;
      if (const auto* error = PartitionError_(partition))
        return leveldb::Status::Aborted(error);
      if (failed_storage_slots_[copy].load(std::memory_order_acquire))
        return leveldb::Status::Aborted("dead writer storage unavailable");
      std::lock_guard lock(FileOpMutex_(copy, manager->SpdkBdevName()));
      std::optional<BlobfsWriterId> writer;
      std::vector<uint64_t> clusters;
      uint64_t size = 0;
      if (manager->GetFileClustersSync_(name, &clusters, &size, &writer) != 0)
        return leveldb::Status::IOError("cannot verify dead writer", name);
      if (!writer || writer->node_id != node || writer->boot_inc != boot)
        continue;
      if (!files.Reclaim(name, manager, size, LeftSize_(copy, manager),
                         [](auto* disk, const auto& file) {
                           return disk->DeleteFileSync_(file);
                         })) {
        return leveldb::Status::IOError("cannot delete dead writer file", name);
      }
    }
  }
  return leveldb::Status::OK();
}

BlobfsFileEnvServer::ExistingCreate BlobfsFileEnvServer::CheckExistingCreate_(
    const std::optional<BlobfsWriterId>& owner, const BlobfsWriterId* writer,
    bool retry, uint64_t requested, uint64_t physical,
    const BlobfsDistributedFileMeta* published, bool drained) {
  if (published) {
    if (!writer && !owner && retry && physical == requested &&
        published->GetCurrentUsedSize() == 0 &&
        published->GetWhichClient() == UNKNOWN_WHICH_CLIENT) {
      return ExistingCreate::kReuse;
    }
    return ExistingCreate::kExists;
  }
  if (!owner) {
    return !writer && retry && physical == requested
               ? ExistingCreate::kPublish
               : ExistingCreate::kConflict;
  }
  if (writer && writer->node_id == owner->node_id &&
      writer->boot_inc == owner->boot_inc) {
    return physical == requested ? ExistingCreate::kReuse
                                 : ExistingCreate::kConflict;
  }
  return drained ? ExistingCreate::kRecreate : ExistingCreate::kConflict;
}

void BlobfsFileEnvServer::RecordCreate_(uint32_t partition,
                                        const std::string& file_name) {
  const auto served =
      served_creates_.fetch_add(1, std::memory_order_relaxed) + 1;
  if (served == 1 || served % 50000 == 0) {
    thread_safe_print::ThreadSafePrintLine(
        "blobfs_proxy create node=", self_member_.node_id,
        " partition=", partition, " served=", served, " file=", file_name);
  }
}

void BlobfsFileEnvServer::SetCreateError_(CreateFilePbReply& response, int rc) {
  if (rc == -ENOSPC) {
    response.set_status(kBlobfsCreateNoSpaceStatus);
  } else if (rc == -ETIMEDOUT) {
    response.set_status("file RPC deadline elapsed");
  } else {
    response.set_status("CreateFileSync_ failed");
  }
}

BlobfsFileEnvServer::DeleteTarget BlobfsFileEnvServer::CachedDeleteTarget_(
    const DeleteFilePbArg& request, uint32_t partition) {
  if (request.defer_zk() || !request.has_expected_zk_version() ||
      request.expected_zk_version() < 0 ||
      request.storage_node_name().empty() || request.file_size() == 0) {
    return {};
  }
  BlobfsDistributedFileMeta placement;
  placement.SetStorageNodeName(request.storage_node_name());
  auto* manager = ResolveManager_(request.which_copy(), placement, partition);
  if (!manager || manager->PartitionIndex() != partition || !manager->fs_ptr_) {
    return {};
  }
  if (Files_(request.which_copy(), partition)
          .Find(std::string(CanonicalBlobfsBasename(request.file_name()))) !=
      manager)
    return {};
  return {manager, request.file_size(), false};
}

leveldb::Status BlobfsFileEnvServer::CommitDelete_(ZookeeperClient* zk,
                                                   const std::string& fence,
                                                   const std::string& path,
                                                   int32_t version) {
  if (fence.empty()) return zk->DeleteNodeSyncWithVersion(path, version);
  return zk->FencedMultiSync(fence, {{ZkMultiOp::kDelete, path, version, {}}});
}

leveldb::Status BlobfsFileEnvServer::PrepareDelete_(
    const DeleteFilePbArg& request, uint32_t partition,
    const std::string& zk_path, DeleteTarget* target,
    const std::string& fence) {
  const auto copy = request.which_copy();
  const auto read = [&](std::string* data, int32_t* version) {
    return zk_client_->GetNodeDataSyncWithStat(zk_path, data, version);
  };
  const auto delete_zk = [&](int32_t version) {
    return CommitDelete_(zk_client_, fence, zk_path, version);
  };
  if (request.defer_zk()) {
    return DeleteDeferredFile_(
        request, read, delete_zk,
        [&](const BlobfsDistributedFileMeta* published, auto remove_zk) {
          BlobfsDistributedFileMeta placement;
          placement.SetStorageNodeName(request.storage_node_name());
          auto* manager = published
                              ? ResolveManager_(copy, *published)
                              : ResolveManager_(copy, placement, partition);
          if (!manager || manager->PartitionIndex() != partition ||
              !manager->fs_ptr_) {
            return leveldb::Status::IOError("BlobFS subvolume is unavailable");
          }
          auto* occupied = Files_(copy, partition)
                               .Find(std::string(CanonicalBlobfsBasename(
                                   request.file_name())));
          if (!occupied && !published) return leveldb::Status::OK();
          if (occupied != manager)
            return leveldb::Status::Corruption("deferred placement changed");
          const auto status = remove_zk();
          if (status.ok()) {
            const auto size =
                published ? published->GetFileSize() : request.file_size();
            *target = {manager, size, true};
          }
          return status;
        });
  }

  return DeletePublishedFile_(
      request.expected_zk_version(), target, read, delete_zk,
      [&](const BlobfsDistributedFileMeta& meta) {
        auto* manager = ResolveManager_(copy, meta);
        return manager && manager->PartitionIndex() == partition &&
                       manager->fs_ptr_
                   ? manager
                   : nullptr;
      });
}

template <class Start>
void BlobfsFileEnvServer::SubmitDelete_(uint64_t copy, std::string name,
                                        DeleteTarget target, Start start) {
  auto& files = Files_(copy, target.manager->PartitionIndex());
  auto* file_op = &FileOpMutex_(copy, target.manager->SpdkBdevName());
  file_op->SubmitAsync(
      [file_op, &files, name = std::move(name), target,
       start = std::move(start)]() mutable {
        target.manager->DeleteFileAsync_(
            name, target.stat_first,
#ifdef ELSM_FAULT_INJECTION
            true,
#endif
            [file_op, &files, name, expected_size = target.size,
             complete = start()](int rc, uint64_t size) mutable {
              if (rc == 0) files.Set(name, nullptr);
              if (rc == 0)
                file_op->left_size += size != 0 ? size : expected_size;
              file_op->FinishOne();
              complete(rc == -ENOENT ? 0 : rc);
            });
      },
      false);
}

template <typename Reply>
bool BlobfsFileEnvServer::SetPartitionError_(uint32_t partition,
                                             Reply& response) const {
  if (const char* error = PartitionError_(partition)) {
    response.set_status(error);
    return true;
  }
  return false;
}

static std::string DeleteFileError(int rc) {
  return leveldb::Status::IOError("DeleteFileSync_ failed", std::to_string(rc))
      .ToString();
}

grpc::Server* BlobfsFileEnvServer::StartFileRpc_(const std::string& address) {
  AUTO_DEFINE_CALL_HANDLER(EmptyTest, {});

  AUTO_DEFINE_CALL_HANDLER(SetStorageFrozen, {
    if (request_.frozen() && request_.fail_io_slot() >= 0) {
      static_cast<BlobfsFileEnvServer*>(context_)->FailSlotIoWithoutDetach(
          static_cast<uint64_t>(request_.fail_io_slot()));
    }
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(AddReplica, {
    auto* server = static_cast<BlobfsFileEnvServer*>(context_);
    if (!server->EnqueueFileRpc_(
            std::move(completion), [this, server](FileRpcCompletion&) {
              if (std::chrono::system_clock::now() >= ctx_.deadline()) {
                response_.set_error("file RPC deadline elapsed");
                return;
              }
              if (request_.stage() != 0 || request_.slot() < 0 ||
                  static_cast<uint64_t>(request_.slot()) >= server->copy_cnt_) {
                response_.set_error("invalid fileenv AddReplica slot or stage");
                return;
              }
              const uint64_t slot = request_.slot();
              std::lock_guard recovery_lock(server->partition_recovery_mu_);
              SlotReplaceRecord record;
              const auto status = server->ReadSlotReplace_(slot, &record);
              if (!status.ok()) {
                response_.set_error(status.ToString());
                return;
              }
              if (record.members != SlotReplacementMembers(request_)) {
                response_.set_error("slot replacement members changed");
                return;
              }
              if (record.state == "ready") return;
              server->block_alloc_->SetSlotRebuilding(slot, true);

              auto slot_lock = server->slot_gates_[slot].AcquireExclusive();
              for (uint32_t p = 0; p < server->blobfs_partition_count_; ++p) {
                if (server->partition_states_[p].load(
                        std::memory_order_acquire) == kWritable &&
                    !server->FenceSlotPartitionBeforeRebind_(slot, p, record)) {
                  response_.set_error("slot fence failed for partition " +
                                      std::to_string(p));
                  return;
                }
              }
              FaTs("fileenv_add_replica_enter", " slot=", slot);
              if (!server->EnsureSlotRebound_(slot, record)) {
                response_.set_error("slot rebind failed");
                return;
              }
              for (uint32_t p = 0; p < server->blobfs_partition_count_; ++p) {
                if (server->partition_states_[p].load(
                        std::memory_order_acquire) == kWritable &&
                    !server->RebuildSlotPartition_(slot, p, record)) {
                  response_.set_error("slot rebuild failed for partition " +
                                      std::to_string(p));
                  return;
                }
              }
              FaTs("fileenv_add_replica_done", " slot=", slot);
            })) {
      response_.set_error(kBlobfsProxyLoadingStatus);
      completion();
    }
  });

#define BLOBFS_FILE_RPC(ACTION, IS_URGENT, ...)                             \
  AUTO_DEFINE_DEFERRED_CALL_HANDLER(ACTION, {                               \
    auto* server = static_cast<BlobfsFileEnvServer*>(context_);             \
    const bool urgent = (IS_URGENT);                                        \
    if (!server->EnqueueFileRpc_(                                           \
            std::move(completion),                                          \
            [=, this]([[maybe_unused]] FileRpcCompletion& finish) mutable { \
              if (std::chrono::system_clock::now() >= ctx_.deadline()) {    \
                response_.set_status("file RPC deadline elapsed");          \
                return;                                                     \
              }                                                             \
              __VA_ARGS__                                                   \
            },                                                              \
            urgent)) {                                                      \
      response_.set_status(kBlobfsProxyLoadingStatus);                      \
      completion();                                                         \
    }                                                                       \
  })

  BLOBFS_FILE_RPC(
      CreateFilePb,
      IsUrgentMetaFile_(CanonicalBlobfsBasename(request_.file_name())), {
        std::string file_name(CanonicalBlobfsBasename(request_.file_name()));
        if (!IsOrdinaryFile(file_name)) {
          response_.set_status("invalid BlobFS file name");
          return;
        }
        const uint64_t which_copy = request_.which_copy();
        if (which_copy >= server->copy_cnt_) {
          response_.set_status("CreateFilePb which_copy out of range");
          return;
        }
        std::optional<DeferredCreate> create;
        if (request_.defer_zk()) {
          create = server->AdmitDeferredCreate_(
              ComputeFenceFromRpc(ctx_).value_or(""), request_);
          if (!create) {
            response_.set_status("deferred create compute boot is unavailable");
            return;
          }
        }
        auto slot_lock = server->slot_gates_[which_copy].AcquireShared();
        FileKeys::Guard file_key(server->file_keys_, which_copy, file_name);
        const uint32_t partition =
            InitialPartitionForFile(file_name, server->blobfs_partition_count_);
        if (server->SetPartitionError_(partition, response_)) return;
        int32_t pool_version = -1;
        if (request_.defer_zk()) {
          pool_version = server->pool_ready_versions_[which_copy][partition];
          if (pool_version < 0) {
            response_.set_status(kBlobfsProxyLoadingStatus);
            return;
          }
        }
        const auto& managers =
            server->managers_by_partition_[which_copy][partition];
        if (managers.empty()) {
          response_.set_status("CreateFilePb no mounted subvolume");
          return;
        }

        const uint64_t requested_size =
            request_.file_size_bytes() != 0
                ? request_.file_size_bytes()
                : BlobfsInitialFileSizeBytes(request_.file_size_mb());
        if (requested_size > INT64_MAX ||
            (request_.file_size_bytes() == 0 &&
             request_.file_size_mb() > INT64_MAX / kBytesPerMB)) {
          response_.set_status(kBlobfsCreateNoSpaceStatus);
          return;
        }
        const auto size_bytes = static_cast<int64_t>(requested_size);
        auto& files = server->Files_(which_copy, partition);
        auto* occupied = files.Find(file_name);
        BlobfsDistributedFileMeta file;
        bool publish_existing = false;
        std::string zk_path;
        if (occupied || !create) {
          zk_path = BlobfsFileZkPath(which_copy, file_name,
                                     server->blobfs_partition_count_);
        }
        if (occupied) {
          if (!occupied->fs_ptr_) {
            response_.set_status("CreateFilePb occupied subvolume unavailable");
            return;
          }
          uint64_t size = 0;
          std::vector<uint64_t> clusters;
          std::optional<BlobfsWriterId> owner;
          const auto rc = occupied->GetFileClustersSync_(file_name, &clusters,
                                                         &size, &owner);
          if (rc != 0 && rc != -ENOENT) {
            response_.set_status("CreateFilePb occupied file unavailable");
            return;
          }
          bool drained = false;
          if (owner && (!create || create->writer.node_id != owner->node_id ||
                        create->writer.boot_inc != owner->boot_inc)) {
            drained =
                server
                    ->ReadComputeObjectBinding_(
                        ComputeFenceZkPath(owner->node_id, owner->boot_inc),
                        true)
                    .ok();
          }
          std::string encoded;
          int32_t version = -1;
          const auto read = server->zk_client_->GetNodeDataSyncWithStat(
              zk_path, &encoded, &version);
          if (!read.ok() && !read.IsNotFound()) {
            response_.set_status(read.ToString());
            return;
          }
          if (read.ok() &&
              (version < 0 ||
               !file.DecodeFrom(encoded.data(), encoded.size()) ||
               server->ResolveManager_(which_copy, file) != occupied ||
               size != file.GetFileSize() ||
               clusters != file.GetClusterList())) {
            response_.set_status(
                "CreateFilePb inconsistent published allocation");
            return;
          }
          if (rc == 0) {
            const auto action = CheckExistingCreate_(
                owner, create ? &create->writer : nullptr, request_.retry(),
                requested_size, size, read.ok() ? &file : nullptr, drained);
            if (action == ExistingCreate::kExists ||
                action == ExistingCreate::kConflict) {
              response_.set_status(action == ExistingCreate::kExists
                                       ? "node exists"
                                       : "BlobFS file is occupied");
              return;
            }
            if (action == ExistingCreate::kRecreate) {
              std::lock_guard lock(
                  server->FileOpMutex_(which_copy, occupied->SpdkBdevName()));
              if (!files.Reclaim(file_name, occupied, size,
                                 server->LeftSize_(which_copy, occupied),
                                 [](auto* manager, const auto& name) {
                                   return manager->DeleteFileSync_(name);
                                 })) {
                response_.set_status("CreateFilePb residual deletion failed");
                return;
              }
              occupied = nullptr;
            } else {
              if (!read.ok()) {
                file.SetStorageNodeName(occupied->name_);
                file.SetFileSize(size);
                file.SetClusterList(clusters);
              }
              if (action == ExistingCreate::kReuse) {
                const auto data = file.EncodeMeta();
                response_.set_encoded_meta(data.data(), data.size());
                response_.set_zk_version(read.ok() ? version : -1);
                response_.set_pool_ready_version(pool_version);
                return;
              }
              publish_existing = true;
            }
          }
        }
        thread_local size_t create_offset = 0;
        const size_t start = create_offset++ % managers.size();
        StorageNodeFsMetaManager* manager = nullptr;
        FileOpMutex* file_op = nullptr;
        CreateSpaceReservation reservation;
        while (!publish_existing) {
          int64_t best_left = INT64_MIN;
          uint32_t best_pending = UINT32_MAX;
          manager = nullptr;
          for (size_t i = 0; i < managers.size(); ++i) {
            auto* candidate = managers[(start + i) % managers.size()];
            if (!candidate->fs_ptr_ || (occupied && occupied != candidate))
              continue;

            auto& op =
                server->FileOpMutex_(which_copy, candidate->SpdkBdevName());
            const auto left = op.left_size.load(std::memory_order_relaxed);
            const auto pending = op.pending_ops.load(std::memory_order_relaxed);
            const bool fits = left >= size_bytes;
            const bool best_fits = best_left >= size_bytes;
            if (!manager ||
                (fits && (!best_fits || pending < best_pending ||
                          (pending == best_pending && left > best_left))) ||
                (!fits && !best_fits && left > best_left)) {
              manager = candidate;
              file_op = &op;
              best_left = left;
              best_pending = pending;
            }
          }
          if (!manager) {
            response_.set_status("CreateFilePb no mounted subvolume");
            return;
          }
          if (reservation.TryReserve(file_op->left_size, size_bytes) ||
              best_left < size_bytes) {
            break;
          }
        }

        if (request_.defer_zk()) {
          const auto deadline = ctx_.deadline();
          file_op->SubmitAsync(
              [this, server, manager, file_op, size_bytes, partition,
               pool_version, deadline, file_name = std::move(file_name),
               reservation = std::move(reservation),
               guards = FileRpcGuards{std::move(finish), std::move(slot_lock),
                                      std::move(file_key)},
               create = std::move(*create)]() mutable {
                const auto writer = create.writer;
                auto created = [this, server, manager, file_op, partition,
                                pool_version, file_name,
                                reservation = std::move(reservation),
                                guards = std::move(guards),
                                create = std::move(create)](
                                   int rc,
                                   BlobfsDistributedFileMeta&& file) mutable {
                  if (rc == 0) {
                    ELSM_FAULT_POINT("blobfs_create_after_blobfs_before_zk",
                                     partition, request_.which_copy(),
                                     file_name);
                    server->Files_(request_.which_copy(), partition)
                        .Set(file_name, manager);
                    reservation.Commit(file_op->left_size, file.GetFileSize());
                  } else {
                    reservation.Refund();
                  }
                  file_op->FinishOne();
                  server->PostFileRpcCompletion_(
                      [this, server, partition, pool_version, rc,
                       file_name = std::move(file_name), file = std::move(file),
                       guards = std::move(guards)]() mutable {
                        if (rc == 0) {
                          server->RecordCreate_(partition, file_name);
                          const auto data = file.EncodeMeta();
                          response_.set_encoded_meta(data.data(), data.size());
                          response_.set_zk_version(-1);
                          response_.set_pool_ready_version(pool_version);
                        } else {
                          SetCreateError_(response_, rc);
                        }
                      });
                };
                if (std::chrono::system_clock::now() >= deadline) {
                  created(-ETIMEDOUT, {});
                } else {
                  ELSM_FAULT_POINT(
                      "blobfs_create_before_log", partition,
                      request_.which_copy(),
                      CanonicalBlobfsBasename(request_.file_name()));
                  manager->CreateFileAsync_(std::move(file_name), size_bytes,
                                            writer, std::move(created));
                }
              },
              true);
          return;
        }

        if (!publish_existing) {
          if (urgent) {
            file_op->LockUrgent();
          } else {
            file_op->lock();
          }
          std::lock_guard lock(*file_op, std::adopt_lock);
          ELSM_FAULT_POINT("blobfs_create_before_log", partition, which_copy,
                           file_name);
          const int rc = manager->CreateFileSync_(file_name, file, size_bytes,
                                                  std::nullopt);
          if (rc != 0) {
            SetCreateError_(response_, rc);
            return;
          }
          ELSM_FAULT_POINT("blobfs_create_after_blobfs_before_zk", partition,
                           which_copy, file_name);
          files.Set(file_name, manager);
          reservation.Commit(file_op->left_size, file.GetFileSize());
        }
        server->RecordCreate_(partition, file_name);
        const auto data = file.EncodeMeta();
        response_.set_pool_ready_version(-1);
        int32_t version = -1;
        const auto zst = server->zk_client_->CreateNodeSyncWithStat(
            zk_path, std::string(data.data(), data.size()), &version);
        if (!zst.ok()) {
          response_.set_status(zst.ToString());
          return;
        }
        ELSM_FAULT_POINT("blobfs_create_after_zk_before_reply", partition,
                         which_copy, file_name);
        response_.set_encoded_meta(data.data(), data.size());
        response_.set_zk_version(version);
      });

  BLOBFS_FILE_RPC(DeleteFilePb, false, {
    std::string fence;
    std::optional<SlotGate::SharedGuard> compute_guard;
    if (!server->AdmitMutation_(ctx_, &fence, &compute_guard)) {
      response_.set_status("compute instance fenced");
      return;
    }
    const auto which_copy = request_.which_copy();
    const std::string file_name(CanonicalBlobfsBasename(request_.file_name()));
    if (which_copy >= server->copy_cnt_ || !IsOrdinaryFile(file_name)) {
      response_.set_status("DeleteFilePb invalid request");
      return;
    }

    auto slot_lock = server->slot_gates_[which_copy].AcquireShared();
    FileKeys::Guard file_key(server->file_keys_, which_copy, file_name);
    const auto partition =
        InitialPartitionForFile(file_name, server->blobfs_partition_count_);
    if (server->SetPartitionError_(partition, response_)) return;
    const auto zk_path = BlobfsFileZkPath(which_copy, file_name,
                                          server->blobfs_partition_count_);
    auto target = server->CachedDeleteTarget_(request_, partition);
    ELSM_FAULT_POINT("blobfs_delete_before_zk_log", partition, which_copy,
                     file_name);
    const auto status =
        server->PrepareDelete_(request_, partition, zk_path, &target, fence);
    if (!status.ok()) {
      response_.set_status(status.ToString());
      return;
    }
    if (!target.manager) return;

    ELSM_FAULT_POINT("blobfs_delete_after_zk_before_blobfs", partition,
                     which_copy, file_name);
    server->SubmitDelete_(
        which_copy, file_name, target,
        [this, server,
         guards = FileRpcGuards{std::move(finish), std::move(slot_lock),
                                std::move(file_key),
                                std::move(compute_guard)}]() mutable {
          return [this, server, guards = std::move(guards)](int rc) mutable {
            server->PostFileRpcCompletion_(
                [this, rc, guards = std::move(guards)]() mutable {
                  if (rc != 0) {
                    response_.set_status(DeleteFileError(rc));
                  }
                });
          };
        });
  });

  BLOBFS_FILE_RPC(DeleteFilesBatchPb, false, {
    std::string fence;
    std::optional<SlotGate::SharedGuard> compute_guard;
    if (!server->AdmitMutation_(ctx_, &fence, &compute_guard)) {
      response_.set_status("compute instance fenced");
      return;
    }
    const auto count = request_.items_size();
    const auto& metadata = ctx_.client_metadata();
    const auto reconcile =
        metadata.find(grpc::string_ref(kComputeReconcileRpcMetadata.data(),
                                       kComputeReconcileRpcMetadata.size()));
    if (reconcile != metadata.end()) {
      std::string_view command(reconcile->second.data(),
                               reconcile->second.size());
      const auto split = command.find(' ');
      uint32_t partition = 0;
      if (count != 0) {
        response_.set_status("invalid compute reconcile request");
        return;
      }
      if (split == command.npos) {
        const auto status =
            server->QuiesceDeadComputeObjects_(std::string(command));
        if (!status.ok()) response_.set_status(status.ToString());
        return;
      }
      const auto end = command.data() + command.size();
      const auto parsed =
          std::from_chars(command.data() + split + 1, end, partition);
      if (parsed.ec != std::errc{} || parsed.ptr != end ||
          partition >= server->blobfs_partition_count_) {
        response_.set_status("invalid compute reconcile partition");
        return;
      }
      if (server->SetPartitionError_(partition, response_)) return;
      const std::string path(command.substr(0, split));
      const auto status = server->ReconcileDeadComputeObjects_(path, partition);
      if (!status.ok()) response_.set_status(status.ToString());
      return;
    }
    if (count == 0) {
      response_.set_status("DeleteFilesBatchPb empty batch");
      return;
    }
    std::vector<DeleteBatchItem> items;
    items.reserve(count);
    for (int i = 0; i < count; ++i) {
      const auto& request = request_.items(i);
      std::string name(CanonicalBlobfsBasename(request.file_name()));
      const auto copy = request.which_copy();
      if (copy >= server->copy_cnt_ || !IsOrdinaryFile(name)) {
        response_.set_status("DeleteFilesBatchPb invalid item");
        return;
      }
      const auto partition =
          InitialPartitionForFile(name, server->blobfs_partition_count_);
      auto path = BlobfsFileZkPath(copy, name, server->blobfs_partition_count_);
      items.push_back({static_cast<size_t>(i),
                       copy,
                       std::move(name),
                       partition,
                       std::move(path),
                       {}});
    }
    std::sort(items.begin(), items.end(),
              [](const DeleteBatchItem& lhs, const DeleteBatchItem& rhs) {
                return std::tie(lhs.copy, lhs.name) <
                       std::tie(rhs.copy, rhs.name);
              });

    std::vector<SlotGate::SharedGuard> slots;
    std::vector<FileKeys::Guard> keys;
    keys.reserve(count);
    for (size_t i = 0; i < items.size(); ++i) {
      if (i == 0 || items[i - 1].copy != items[i].copy) {
        slots.push_back(server->slot_gates_[items[i].copy].AcquireShared());
      } else if (items[i - 1].name == items[i].name) {
        response_.set_status("DeleteFilesBatchPb duplicate item");
        return;
      }
    }
    for (const auto& item : items) {
      keys.emplace_back(server->file_keys_, item.copy, item.name);
      if (server->SetPartitionError_(item.partition, response_)) return;
    }

    std::vector<ZkMultiOp> ops;
    ops.reserve(count);
    for (auto& item : items) {
      const auto& request = request_.items(item.index);
      item.target = server->CachedDeleteTarget_(request, item.partition);
      if (!item.target.manager) break;
      ops.push_back(
          {ZkMultiOp::kDelete, item.path, request.expected_zk_version(), {}});
    }

    std::vector<std::string> statuses(count);
    ELSM_FAULT_POINT("blobfs_delete_before_zk_log", items.front().partition,
                     items.front().copy, items.front().name);
    const auto status =
        DeleteBatchWithVersions_<ZookeeperClient::PendingRequest>(
            request_, items, ops, statuses,
            [&](const std::vector<ZkMultiOp>& deletes) {
              return server->zk_client_->FencedMultiSync(fence, deletes);
            },
            [&](const std::string& path,
                ZookeeperClient::PendingRequest* pending) {
              return server->zk_client_->GetDataOfNodeAsync(
                  path, pending, ZkRequestPriority::kForeground);
            },
            ZookeeperClient::WaitForRequest,
            [&](const DeleteBatchItem& item,
                const BlobfsDistributedFileMeta& meta) {
              auto* manager = server->ResolveManager_(item.copy, meta);
              return manager && manager->PartitionIndex() == item.partition &&
                             manager->fs_ptr_
                         ? manager
                         : nullptr;
            },
            [&](const DeleteFilePbArg& request, DeleteBatchItem& item) {
              return server->PrepareDelete_(request, item.partition, item.path,
                                            &item.target, fence);
            });
    if (!status.ok()) {
      response_.set_status(status.ToString());
      return;
    }

    struct BatchCompletion {
      FileRpcCompletion completion;
      std::vector<SlotGate::SharedGuard> slots;
      std::vector<FileKeys::Guard> keys;
      std::vector<std::string> statuses;
      std::vector<int> errors;
      std::atomic<size_t> remaining;
      std::optional<SlotGate::SharedGuard> compute;
    };
    auto* batch = new BatchCompletion{
        std::move(finish),       std::move(slots),        std::move(keys),
        std::move(statuses),     std::vector<int>(count), 1,
        std::move(compute_guard)};
    const auto complete = [this, server, batch] {
      if (batch->remaining.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
      server->PostFileRpcCompletion_([this, batch] {
        std::unique_ptr<BatchCompletion> done(batch);
        for (size_t i = 0; i < done->statuses.size(); ++i) {
          if (done->errors[i] != 0) {
            done->statuses[i] = DeleteFileError(done->errors[i]);
          }
          response_.add_statuses(std::move(done->statuses[i]));
        }
      });
    };
    for (auto& item : items) {
      if (!item.target.manager) continue;
      batch->remaining.fetch_add(1, std::memory_order_relaxed);
      ELSM_FAULT_POINT("blobfs_delete_after_zk_before_blobfs", item.partition,
                       item.copy, item.name);
      server->SubmitDelete_(item.copy, std::move(item.name), item.target,
                            [batch, index = item.index, complete] {
                              return [batch, index, complete](int rc) mutable {
                                batch->errors[index] = rc;
                                complete();
                              };
                            });
    }
    complete();
  });

  BLOBFS_FILE_RPC(ReserveFilePb, false, {
    const uint64_t which_copy = request_.which_copy();
    const std::string file_name(CanonicalBlobfsBasename(request_.file_name()));
    const uint64_t target_size = request_.target_size_bytes();
    if (which_copy >= server->copy_cnt_ || !IsOrdinaryFile(file_name) ||
        target_size == 0 || target_size > UINT64_MAX - (kBytesPerMB - 1) ||
        request_.storage_node_name().empty() ||
        request_.current_file_size() == 0) {
      response_.set_status("ReserveFilePb invalid identity or size");
      return;
    }
    std::optional<SlotGate::SharedGuard> compute_guard;
    if (request_.defer_zk()) {
      compute_guard = server->AdmitDeferredObject_(
          ComputeFenceFromRpc(ctx_).value_or(""), nullptr);
      if (!compute_guard) {
        response_.set_status("deferred reserve compute boot is unavailable");
        return;
      }
    }
    auto slot_lock = server->slot_gates_[which_copy].AcquireShared();
    FileKeys::Guard file_key(server->file_keys_, which_copy, file_name);
    const auto partition =
        InitialPartitionForFile(file_name, server->blobfs_partition_count_);
    if (server->SetPartitionError_(partition, response_)) return;
    const uint64_t target_bytes = AlignBlobfsReserveMoreBytes(target_size);
    const auto zk_path = BlobfsFileZkPath(which_copy, file_name,
                                          server->blobfs_partition_count_);
    auto* occupied = server->Files_(which_copy, partition).Find(file_name);
    if (!occupied || !occupied->fs_ptr_ ||
        occupied->name_ != request_.storage_node_name()) {
      response_.set_status("ReserveFilePb invalid placement");
      return;
    }
    if (request_.defer_zk()) {
      BlobfsDistributedFileMeta meta;
      meta.SetStorageNodeName(request_.storage_node_name());
      auto* manager = occupied;
      std::string existing;
      const auto published =
          server->zk_client_->GetNodeDataSync(zk_path, &existing);
      if (!published.IsNotFound() ||
          server->pool_ready_versions_[which_copy][partition] < 0) {
        response_.set_status("ReserveFilePb invalid deferred placement");
        return;
      }
      std::lock_guard lock(
          server->FileOpMutex_(which_copy, manager->SpdkBdevName()));
      uint64_t previous_size = 0;
      if (manager->ResizeFileSync_(file_name, target_bytes, meta,
                                   &previous_size) != 0) {
        response_.set_status("ResizeFileSync_ failed");
        return;
      }
      if (previous_size == 0) previous_size = request_.current_file_size();
      if (previous_size > meta.GetFileSize() ||
          previous_size < request_.current_file_size()) {
        AbortProxy("ReserveFilePb deferred allocation changed: " + file_name);
      }
      server->LeftSize_(which_copy, manager) -=
          meta.GetFileSize() - previous_size;
      const auto data = meta.EncodeMeta();
      response_.set_encoded_meta(data.data(), data.size());
      response_.set_zk_version(-1);
      return;
    }
    auto read_meta = [&](BlobfsDistributedFileMeta& meta, std::string& encoded,
                         int32_t& version, bool first_read) {
      const auto status = server->zk_client_->GetNodeDataSyncWithStat(
          zk_path, &encoded, &version);
      if (!status.ok()) {
        response_.set_status(!first_read && status.IsNotFound()
                                 ? "ReserveFilePb object replaced"
                                 : status.ToString());
        return false;
      }
      if (!meta.DecodeFrom(encoded.data(), encoded.size()) || version < 0) {
        response_.set_status(
            "ReserveFilePb invalid BlobFS metadata or version");
        return false;
      }
      if (server->ResolveManager_(which_copy, meta) != occupied ||
          meta.GetFileSize() < request_.current_file_size()) {
        response_.set_status("ReserveFilePb published allocation changed");
        return false;
      }
      meta.SetWhichCopy(which_copy);
      meta.SetActualPartition(partition);
      return true;
    };

    auto prepare = [&](BlobfsDistributedFileMeta& meta,
                       std::vector<uint64_t>* old_allocation) {
      auto* manager = occupied;
      const auto old_size = meta.GetFileSize();
      if (old_size >= target_bytes) return false;

      *old_allocation = meta.GetClusterList();
      const auto& old_clusters = *old_allocation;
      std::lock_guard lock(
          server->FileOpMutex_(which_copy, manager->SpdkBdevName()));
      uint64_t previous_physical_size = 0;
      if (manager->ResizeFileSync_(file_name, target_bytes, meta,
                                   &previous_physical_size) != 0) {
        response_.set_status("ResizeFileSync_ failed");
        return false;
      }
      const auto& clusters = meta.GetClusterList();
      if (previous_physical_size < old_size ||
          old_clusters.size() > clusters.size() ||
          !std::equal(old_clusters.begin(), old_clusters.end(),
                      clusters.begin())) {
        AbortProxy("ReserveFilePb changed existing BlobFS allocation: " +
                   zk_path);
      }
      server->LeftSize_(which_copy, manager) -=
          meta.GetFileSize() - previous_physical_size;
      return true;
    };
    ReserveFileWithCas_(
        response_, read_meta, prepare,
        [&](const auto& data, int32_t version, int32_t* new_version) {
          return server->zk_client_->SetNodeDataSyncWithVersion(
              zk_path, data, version, new_version);
        });
  });

#undef BLOBFS_FILE_RPC

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      AuthorizeCommittedRetirementPb,
      { arg->block_alloc_->AuthorizeRpc(request_, response_); },
      BlobfsFileEnvServer*);
  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      ResetSlotAllocatorPb,
      { arg->block_alloc_->ResetSlotAllocatorRpc(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      MallocBlocksPb, { arg->block_alloc_->MallocBlocks(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      ReportBlockUsedPb,
      { arg->block_alloc_->ReportBlockUsed(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      ReturnBlocksPb, { arg->block_alloc_->ReturnBlocks(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      RetireCommittedBlocksPb,
      { arg->block_alloc_->RetireCommittedBlocks(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      IsolateDeadProcessGrantsPb,
      { arg->block_alloc_->IsolateRpc(request_, response_); },
      BlobfsFileEnvServer*);
  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      ReclaimDeadProcessBlocksPb,
      { arg->block_alloc_->ReclaimRpc(request_, response_); },
      BlobfsFileEnvServer*);
  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      ReleaseGcVersionBlocksPb,
      { arg->block_alloc_->ReleaseGcVersionBlocksRpc(request_, response_); },
      BlobfsFileEnvServer*);

  AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
      GetBlockAllocSnapshotPb,
      { arg->block_alloc_->GetBlockAllocSnapshot(request_.slot(), response_); },
      BlobfsFileEnvServer*);

  using DB_ENV_SERVER_GRPC_SERVER_TYPE =
      XzxzServer<XzxzServiceTest::AsyncService, CallEmptyTest,
                 CallSetStorageFrozen, CallAddReplica, CallCreateFilePb,
                 CallDeleteFilePb, CallDeleteFilesBatchPb, CallReserveFilePb,
                 CallMallocBlocksPb, CallReportBlockUsedPb, CallReturnBlocksPb,
                 CallRetireCommittedBlocksPb,
                 CallAuthorizeCommittedRetirementPb, CallResetSlotAllocatorPb,
                 CallReleaseGcVersionBlocksPb, CallIsolateDeadProcessGrantsPb,
                 CallReclaimDeadProcessBlocksPb, CallGetBlockAllocSnapshotPb>;

  file_rpc_request_workers_ =
      std::make_unique<threadpool::ThreadPool>(32, nullptr, "blobfs_rpc");
  urgent_file_rpc_workers_ =
      std::make_unique<threadpool::ThreadPool>(4, nullptr, "blobfs_wal_rpc");
  file_rpc_workers_ =
      std::make_unique<threadpool::ThreadPool>(4, nullptr, "blobfs_finish");
  file_rpc_accepting_ = true;
  auto* db_env_server_grpc_server = new DB_ENV_SERVER_GRPC_SERVER_TYPE(this);
  stop_file_rpc_ = [db_env_server_grpc_server] {
    delete db_env_server_grpc_server;
  };

  return db_env_server_grpc_server->Run(address,
                                        leveldb::config::kEnvRpcServerThreadCnt,
                                        {}, "blobfs_file_gserver", true);
}

void BlobfsFileEnvServer::FileOpMutex::lock() { Lock_(high_queue_); }

void BlobfsFileEnvServer::FileOpMutex::LockUrgent() { Lock_(urgent_queue_); }

void BlobfsFileEnvServer::FileOpMutex::Lock_(std::deque<WaitItem>& queue) {
  std::unique_lock lock(mutex_);
  if (!active_) {
    pending_ops.fetch_add(1, std::memory_order_relaxed);
    active_ = true;
    return;
  }

  SyncWaiter waiter;
  queue.emplace_back(&waiter);
  pending_ops.fetch_add(1, std::memory_order_relaxed);
  waiter.cv.wait(lock, [&waiter] { return waiter.ready; });
}

void BlobfsFileEnvServer::FileOpMutex::unlock() { FinishOne(); }

void BlobfsFileEnvServer::FileOpMutex::SubmitAsync(
    absl::AnyInvocable<void()> start_op, bool high_priority) {
  {
    std::lock_guard lock(mutex_);
    if (active_) {
      (high_priority ? high_queue_ : low_queue_)
          .emplace_back(std::move(start_op));
      pending_ops.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    pending_ops.fetch_add(1, std::memory_order_relaxed);
    active_ = true;
  }
  start_op();
}

void BlobfsFileEnvServer::FileOpMutex::FinishOne() {
  absl::AnyInvocable<void()> next;
  {
    std::lock_guard lock(mutex_);
    pending_ops.fetch_sub(1, std::memory_order_relaxed);
    if (urgent_queue_.empty() && high_queue_.empty() && low_queue_.empty()) {
      active_ = false;
      consecutive_high_ = 0;
      return;
    }
    auto* queue = &urgent_queue_;
    if (urgent_queue_.empty()) {
      queue = &high_queue_;
      if (high_queue_.empty() ||
          (!low_queue_.empty() && consecutive_high_ >= kMaxConsecutiveHigh)) {
        queue = &low_queue_;
        consecutive_high_ = 0;
      } else {
        consecutive_high_ = low_queue_.empty() ? 0 : consecutive_high_ + 1;
      }
    }
    if (auto* sync = std::get_if<SyncWaiter*>(&queue->front())) {
      auto* waiter = *sync;
      queue->pop_front();
      waiter->ready = true;
      waiter->cv.notify_one();
      return;
    }
    next = std::move(std::get<absl::AnyInvocable<void()>>(queue->front()));
    queue->pop_front();
  }
  next();
}

BlobfsFileEnvServer::FileRpcCompletion::~FileRpcCompletion() {
  if (server_) {
    completion_();
    server_->ReleaseFileRpc_();
  }
}

void BlobfsFileEnvServer::ReleaseFileRpc_() {
  if (inflight_file_rpcs_.fetch_sub(1) == 1 && !file_rpc_accepting_.load()) {
    inflight_file_rpcs_.notify_one();
  }
}

BlobfsFileEnvServer::FileOpMutex& BlobfsFileEnvServer::FileOpMutex_(
    uint64_t copy, const std::string& spdk_bdev_name) {
  if (copy >= file_op_mu_.size()) {
    ThreadSafePrintLineToStdErr("FileOpMutex_ copy out of range", copy);
    std::abort();
  }
  auto it = file_op_mu_[copy].find(spdk_bdev_name);
  if (it == file_op_mu_[copy].end()) {
    ThreadSafePrintLineToStdErr("FileOpMutex_ unknown bdev", spdk_bdev_name,
                                " copy=", copy);
    std::abort();
  }
  return it->second;
}

BlobfsFileEnvServer::~BlobfsFileEnvServer() {
  CloseLocalWriteAdmission();
  file_rpc_accepting_.store(false);
  for (auto inflight = inflight_file_rpcs_.load(); inflight != 0;
       inflight = inflight_file_rpcs_.load()) {
    inflight_file_rpcs_.wait(inflight);
  }
  if (stop_file_rpc_) stop_file_rpc_();
  file_rpc_request_workers_.reset();
  urgent_file_rpc_workers_.reset();
  {
    std::lock_guard lock(file_rpc_post_mu_);
    file_rpc_workers_.reset();
  }
  stop_membership_.store(true, std::memory_order_release);
  if (block_alloc_thread_.joinable()) block_alloc_thread_.join();
  if (zk_client_) zk_client_->ChildrenWatch().cv.notify_one();
  if (membership_thread_.joinable()) membership_thread_.join();
  orphan_workers_.clear();
  for (auto c = 0; c < copy_cnt_; ++c) {
    auto slot_lock = slot_gates_[c].AcquireExclusive();
    for (auto& storage_node : storage_node_fs_meta_manager_for_each_copy_[c]) {
      if (storage_node.fs_ptr_ == nullptr) {
        continue;
      }
      auto meta_core_for_current_storage_node = storage_node.meta_core_;
      my_signal::MySignal fs_unload_signal;
      struct FsUnloadArg {
        struct spdk_filesystem* fs;
        my_signal::MySignal* fs_unload_signal;
      } fs_unload_arg{
          storage_node.fs_ptr_,
          &fs_unload_signal,
      };
      SendRequestToCore(
          meta_core_for_current_storage_node,
          [](void* arg) {
            auto* args = reinterpret_cast<FsUnloadArg*>(arg);
            spdk_fs_unload(
                args->fs,
                [](void* cb_arg, int bs_errno) {
                  auto* signal = reinterpret_cast<my_signal::MySignal*>(cb_arg);
                  assert(bs_errno == 0);
                  signal->Notify();
                },
                args->fs_unload_signal);
          },
          &fs_unload_arg);
      fs_unload_signal.Wait();
    }
  }
};

bool BlobfsFileEnvServer::CheckpointLoadedBlobfsSync_(
    uint32_t partition, const std::vector<uint64_t>& slots) {
  for (uint64_t c : slots) {
    for (auto& mgr : storage_node_fs_meta_manager_for_each_copy_[c]) {
      if (mgr.PartitionIndex() != partition || mgr.fs_ptr_ == nullptr ||
          mgr.meta_core_ < 0) {
        continue;
      }
      int last_rc = -EAGAIN;
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(10);
      for (;;) {
        last_rc =
            RunOnCoreAsyncResult(mgr.meta_core_, [&](FileSyncResult& done) {
              spdk_fs_checkpoint_async(
                  mgr.fs_ptr_, FileSyncResult::CompleteFromCallback, &done);
            });
        if (last_rc == 0) {
          break;
        }
        if (last_rc != -EBUSY) {
          ThreadSafePrintLineToStdErr(
              "checkpoint before writable failed rc=", last_rc,
              " storage=", mgr.name_, " copy=", c);
          break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
          ThreadSafePrintLineToStdErr(
              "checkpoint before writable EBUSY timeout storage=", mgr.name_,
              " copy=", c);
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      if (last_rc != 0) return false;
    }
  }
  return true;
}

namespace {

[[noreturn]] void AbortBlobfsLayout(const std::string& message) {
  thread_safe_print::ThreadSafePrintLineToStdErr("blobfs layout: ", message);
  std::abort();
}

std::string BlobfsLayoutSummary(const BlobfsLayout& layout) {
  size_t members = 0;
  for (const auto& pool : layout.pools) {
    members += pool.members.size();
  }
  return "P=" + std::to_string(layout.partition_count) +
         " cluster_bytes=" + std::to_string(layout.cluster_bytes) +
         " pools=" + std::to_string(layout.pools.size()) +
         " members=" + std::to_string(members);
}

std::map<std::string, BlobfsParentGeometry> QueryBlobfsParentGeometry(
    int core, const std::vector<std::vector<std::string>>& groups) {
  std::vector<std::string> names;
  for (const auto& pool : groups) {
    names.insert(names.end(), pool.begin(), pool.end());
  }
  std::vector<char> found(names.size());
  std::vector<BlobfsParentGeometry> geometry(names.size());
  RunOnCoreSync(core, [&] {
    for (size_t i = 0; i < names.size(); ++i) {
      if (auto* bdev = spdk_bdev_get_by_name(names[i].c_str())) {
        found[i] = 1;
        geometry[i].block_len = spdk_bdev_get_block_size(bdev);
        geometry[i].block_count = spdk_bdev_get_num_blocks(bdev);
      }
    }
  });

  std::map<std::string, BlobfsParentGeometry> present;
  for (size_t i = 0; i < names.size(); ++i) {
    if (found[i]) present[names[i]] = geometry[i];
  }
  return present;
}

bool PrepareBlobfsOnAppThread(
    int core, const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present,
    bool require_all_parents, std::vector<BlobfsSubvolume>* subvolumes,
    std::string* error) {
  bool ok = false;
  RunOnCoreSync(core, [&] {
    ok = PrepareBlobfsSubvolumes(layout, present, require_all_parents,
                                 subvolumes, error);
  });
  return ok;
}

bool DetectBlobfsOnAppThread(int core,
                             const std::vector<BlobfsSubvolume>& subvolumes,
                             std::string* error) {
  return RunOnCoreAsyncResult(core, [&](FileSyncResult& done) {
           DetectBlobfsSubvolumes(
               subvolumes, [error, &done](int rc, const std::string& reason) {
                 if (error != nullptr) *error = reason;
                 done.Complete(rc);
               });
         }) == 0;
}

void LogBlobfsSubvolumeView(const std::vector<BlobfsSubvolume>& subvolumes) {
  for (const auto& subvolume : subvolumes) {
    thread_safe_print::ThreadSafePrintLine(
        "blobfs subvolume view parent=", subvolume.parent,
        " index=", subvolume.index, " offset_blocks=", subvolume.offset_blocks,
        " blocks=", subvolume.num_blocks, " bdev=", subvolume.bdev);
  }
}

}  // namespace

void BlobfsFileEnvServer::BuildBlobfsManagers_() {
  storage_node_fs_meta_manager_for_each_copy_.clear();
  storage_node_fs_meta_manager_for_each_copy_.resize(copy_cnt_);
  storage_node_fs_meta_manager_by_name_for_each_copy_.clear();
  storage_node_fs_meta_manager_by_name_for_each_copy_.resize(copy_cnt_);
  file_op_mu_.clear();
  file_op_mu_.resize(copy_cnt_);
  managers_by_partition_.assign(
      copy_cnt_, std::vector<std::vector<StorageNodeFsMetaManager*>>(
                     blobfs_partition_count_));
  blobfs_present_parents_for_each_copy_.clear();
  blobfs_present_parents_for_each_copy_.resize(copy_cnt_);

  for (uint64_t c = 0; c < copy_cnt_; ++c) {
    auto& managers = storage_node_fs_meta_manager_for_each_copy_[c];
    auto& by_name = storage_node_fs_meta_manager_by_name_for_each_copy_[c];
    auto& locks = file_op_mu_[c];

    if (!blobfs_layout_ready_ || c >= blobfs_layout_.pools.size()) {
      AbortBlobfsLayout("managers built before layout is ready");
    }
    managers.reserve(blobfs_layout_.pools[c].members.size() *
                     blobfs_partition_count_);

    for (const auto& parent : storage_nodes_names_for_each_copy_[c]) {
      const BlobfsLayoutMember* member = nullptr;
      for (const auto& candidate : blobfs_layout_.pools[c].members) {
        if (candidate.bdev == parent) {
          member = &candidate;
          break;
        }
      }
      if (member == nullptr) {
        AbortBlobfsLayout("configured parent missing from layout: " + parent);
      }
      std::vector<BlobfsSubvolume> subvolumes;
      std::string error;
      if (!ListBlobfsMemberSubvolumes(*member, blobfs_partition_count_,
                                      &subvolumes, &error)) {
        AbortBlobfsLayout(error);
      }
      if (blobfs_present_geometry_.count(parent) != 0) {
        blobfs_present_parents_for_each_copy_[c].insert(parent);
      }
      for (const auto& subvolume : subvolumes) {
        managers.emplace_back();
        managers.back().name_ = parent;
#ifdef ELSM_FAULT_INJECTION
        managers.back().fault_slot_ = c;
#endif
        if (!managers.back().SetBlobfsSubvolume(subvolume)) {
          AbortBlobfsLayout("SetBlobfsSubvolume failed for " + subvolume.bdev);
        }
        by_name[parent].push_back(&managers.back());
        managers_by_partition_[c][subvolume.index].push_back(&managers.back());
        locks.try_emplace(subvolume.bdev);
      }
    }
  }
}

void BlobfsFileEnvServer::EnsureBlobfsLayout_() {
  std::string layout_error;
  std::string text;
  auto read_status =
      zk_client_->GetNodeDataSyncWithStat(kBlobfsProxyLayoutZkNode, &text);
  const auto deadline = std::chrono::steady_clock::now() + 60s;
  while (!blobfs_layout_publish_ && read_status.IsNotFound() &&
         std::chrono::steady_clock::now() < deadline) {
    CheckSession_();
    std::this_thread::sleep_for(100ms);
    read_status =
        zk_client_->GetNodeDataSyncWithStat(kBlobfsProxyLayoutZkNode, &text);
  }
  if (nvmf_host_core_list_.empty()) {
    AbortBlobfsLayout("no reactor core for bdev geometry query");
  }
  const int core = nvmf_host_core_list_[0];
  blobfs_present_geometry_ =
      QueryBlobfsParentGeometry(core, storage_nodes_names_for_each_copy_);

  const auto decode_layout = [&](const std::string& encoded,
                                 const char* prefix) {
    BlobfsLayout layout;
    if (!DecodeBlobfsLayoutV2(encoded, &layout, &layout_error)) {
      AbortBlobfsLayout(std::string(prefix) + "decode failed: " + layout_error);
    }
    if (!BlobfsLayoutMatchesConfigV2(layout, blobfs_partition_count_,
                                     storage_nodes_names_for_each_copy_,
                                     &layout_error)) {
      AbortBlobfsLayout(std::string(prefix) +
                        "config mismatch: " + layout_error);
    }
    if (!BlobfsLayoutMatchesGeometryV2(layout, blobfs_present_geometry_,
                                       &layout_error)) {
      AbortBlobfsLayout(std::string(prefix) +
                        "geometry mismatch: " + layout_error);
    }
    return layout;
  };
  if (read_status.ok()) {
    const auto layout = decode_layout(text, "");
    std::vector<BlobfsSubvolume> subvolumes;
    if (!PrepareBlobfsOnAppThread(core, layout, blobfs_present_geometry_, false,
                                  &subvolumes, &layout_error)) {
      AbortBlobfsLayout("prepare failed: " + layout_error);
    }
    blobfs_layout_ = layout;
    blobfs_subvolumes_ = std::move(subvolumes);
    blobfs_layout_ready_ = true;
    thread_safe_print::ThreadSafePrintLine(
        "blobfs layout verified: ", BlobfsLayoutSummary(layout),
        " present_parents=", blobfs_present_geometry_.size(),
        " subvolumes=", blobfs_subvolumes_.size());
    LogBlobfsSubvolumeView(blobfs_subvolumes_);
    return;
  }
  if (!read_status.IsNotFound()) {
    AbortBlobfsLayout("read failed: " + read_status.ToString());
  }
  if (!blobfs_layout_publish_) {
    AbortBlobfsLayout(
        "record missing and this process is not authorized to publish; run "
        "the standard init");
  }
  size_t configured_count = 0;
  for (const auto& pool : storage_nodes_names_for_each_copy_) {
    configured_count += pool.size();
  }
  if (blobfs_present_geometry_.size() != configured_count) {
    AbortBlobfsLayout(
        "first publish requires every configured parent bdev, present=" +
        std::to_string(blobfs_present_geometry_.size()) +
        " configured=" + std::to_string(configured_count));
  }

  BlobfsLayout built;
  if (!BuildBlobfsLayoutV2(blobfs_partition_count_,
                           storage_nodes_names_for_each_copy_,
                           blobfs_present_geometry_, &built, &layout_error)) {
    AbortBlobfsLayout("build failed: " + layout_error);
  }
  std::vector<BlobfsSubvolume> subvolumes;
  if (!PrepareBlobfsOnAppThread(core, built, blobfs_present_geometry_, true,
                                &subvolumes, &layout_error)) {
    AbortBlobfsLayout("prepare failed: " + layout_error);
  }
  if (!DetectBlobfsOnAppThread(core, subvolumes, &layout_error)) {
    AbortBlobfsLayout("detect failed: " + layout_error);
  }
  std::string encoded;
  if (!EncodeBlobfsLayoutV2(built, &encoded, &layout_error)) {
    AbortBlobfsLayout("encode failed: " + layout_error);
  }
  const leveldb::Status create_status =
      zk_client_->CreateNodeSync(kBlobfsProxyLayoutZkNode, encoded.data(),
                                 static_cast<int>(encoded.size()));
  if (create_status.ok()) {
    blobfs_layout_ = built;
    blobfs_subvolumes_ = std::move(subvolumes);
    blobfs_layout_ready_ = true;
    thread_safe_print::ThreadSafePrintLine(
        "blobfs layout published: ", BlobfsLayoutSummary(built),
        " subvolumes=", blobfs_subvolumes_.size());
    LogBlobfsSubvolumeView(blobfs_subvolumes_);
    return;
  }

  if (!FileRpcStatusIsNodeExists(create_status.ToString())) {
    AbortBlobfsLayout("publish failed: " + create_status.ToString());
  }
  std::string reread;
  const leveldb::Status reread_status =
      zk_client_->GetNodeDataSyncWithStat(kBlobfsProxyLayoutZkNode, &reread);
  if (!reread_status.ok()) {
    AbortBlobfsLayout("read existing layout failed: " +
                      reread_status.ToString());
  }
  const auto published = decode_layout(reread, "published record ");
  blobfs_layout_ = published;
  blobfs_subvolumes_ = std::move(subvolumes);
  blobfs_layout_ready_ = true;
  thread_safe_print::ThreadSafePrintLine(
      "blobfs layout verified after publish: ", BlobfsLayoutSummary(published),
      " subvolumes=", blobfs_subvolumes_.size());
}

void BlobfsFileEnvServer::UnloadBlobfsManager_(
    StorageNodeFsMetaManager* manager) {
  if (manager->fs_ptr_ == nullptr && manager->bs_dev_ptr_ == nullptr) return;
  my_signal::MySignal done;
  struct Args {
    StorageNodeFsMetaManager* manager;
    my_signal::MySignal* done;
  } args{manager, &done};
  SendRequestToCore(
      manager->meta_core_,
      [](void* raw) {
        auto* args = static_cast<Args*>(raw);
        auto* mgr = args->manager;
        if (mgr->fs_ptr_) {
          spdk_fs_unload(
              mgr->fs_ptr_,
              [](void* raw, int rc) {
                auto* args = static_cast<Args*>(raw);
                if (rc == -ENOMEM || rc == -EBUSY) {
                  AbortProxy("cannot unload BlobFS: " + args->manager->name_);
                }
                args->done->Notify();
              },
              args);
          return;
        }
        mgr->bs_dev_ptr_->destroy(mgr->bs_dev_ptr_);
        args->done->Notify();
      },
      &args);
  done.Wait();
  manager->fs_ptr_ = nullptr;
  manager->bs_dev_ptr_ = nullptr;
}

struct BlobfsFileEnvServer::BlobfsLoad {
  uint64_t slot;
  StorageNodeFsMetaManager* manager;
  my_signal::MySignal* done;
  uint64_t capacity = 0;
  int error = 0;
};

void BlobfsFileEnvServer::StartBlobfsLoad_(BlobfsLoad* load) {
  SendRequestToCore(
      load->manager->meta_core_,
      [](void* raw) {
        auto* load = static_cast<BlobfsLoad*>(raw);
        auto* manager = load->manager;
        load->error = spdk_bdev_create_bs_dev_ext(
            manager->SpdkBdevName().c_str(),
            [](enum spdk_bdev_event_type, struct spdk_bdev*, void*) {}, nullptr,
            &manager->bs_dev_ptr_);
        if (load->error != 0) {
          load->done->Notify();
          return;
        }
        load->capacity =
            manager->bs_dev_ptr_->blockcnt * manager->bs_dev_ptr_->blocklen;
        FaTs("fs_load_issue", " copy=", load->slot,
             " storage=", manager->SpdkBdevName(),
             " core=", manager->meta_core_);
        spdk_fs_load(
            manager->bs_dev_ptr_,
            [](fs_request_fn request_fn, void* fn_arg) {
              auto* event = spdk_event_allocate(
                  spdk_env_get_current_core(), FsCallFn,
                  reinterpret_cast<void*>(request_fn), fn_arg);
              spdk_event_call(event);
            },
            [](void* raw, struct spdk_filesystem* fs, int rc) {
              auto* load = static_cast<BlobfsLoad*>(raw);
              load->error = rc;
              load->manager->fs_ptr_ = fs;
              if (!fs) load->manager->bs_dev_ptr_ = nullptr;
              FaTs("fs_load_done", " copy=", load->slot,
                   " storage=", load->manager->SpdkBdevName(), " fserrno=", rc);
              load->done->Notify();
            },
            load);
      },
      load);
}

size_t BlobfsFileEnvServer::InitBlobFs_(uint32_t partition,
                                        const std::vector<uint64_t>& slots,
                                        bool allow_unavailable) {
  std::vector<BlobfsLoad> loads;
  for (const auto slot : slots) {
    for (auto& manager : storage_node_fs_meta_manager_for_each_copy_[slot]) {
      if (manager.PartitionIndex() != partition || manager.fs_ptr_) continue;
      if (failed_storage_slots_[slot].load(std::memory_order_acquire) ||
          !blobfs_present_parents_for_each_copy_[slot].count(manager.name_)) {
        ThreadSafePrintLineToStdErr("subvolume unavailable copy=", slot,
                                    " bdev=", manager.SpdkBdevName());
        if (!allow_unavailable)
          AbortProxy("missing BlobFS parent: " + manager.name_);
        continue;
      }
      manager.meta_core_ = nvmf_host_core_list_[(partition + loads.size()) %
                                                nvmf_host_core_list_.size()];
      loads.push_back({slot, &manager, nullptr});
    }
  }

  {
    my_signal::MySignalGuard all_loads;
    for (auto& load : loads) {
      load.done = all_loads.GetSignal()->RegisterSubSignal();
      StartBlobfsLoad_(&load);
    }
    all_loads.GetSignal()->Notify();
  }

  size_t loaded = 0;
  for (auto& load : loads) {
    auto* manager = load.manager;
    if (load.error != 0) {
      ThreadSafePrintLineToStdErr(
          "spdk_fs_load sequential retry copy=", load.slot,
          " bdev=", manager->SpdkBdevName(), " rc=", load.error);
      UnloadBlobfsManager_(manager);
      my_signal::MySignal retry;
      load.done = &retry;
      StartBlobfsLoad_(&load);
      retry.Wait();
    }
    auto& left = LeftSize_(load.slot, manager);
    if (load.error != 0 || !manager->fs_ptr_) {
      UnloadBlobfsManager_(manager);
      left.store(0, std::memory_order_relaxed);
      ThreadSafePrintLineToStdErr("subvolume unavailable copy=", load.slot,
                                  " bdev=", manager->SpdkBdevName(),
                                  " rc=", load.error);
      if (!allow_unavailable)
        AbortProxy("cannot load " + manager->SpdkBdevName());
      continue;
    }
    if (load.capacity > INT64_MAX)
      AbortProxy("BlobFS capacity exceeds INT64_MAX");
    left.store(load.capacity, std::memory_order_relaxed);
    ++loaded;
  }
  return loaded;
}

std::atomic<int64_t>& BlobfsFileEnvServer::LeftSize_(
    uint64_t copy, const StorageNodeFsMetaManager* mgr) {
  return FileOpMutex_(copy, mgr->SpdkBdevName()).left_size;
}

StorageNodeFsMetaManager* BlobfsFileEnvServer::ResolveManager_(
    uint64_t copy, const BlobfsDistributedFileMeta& meta, uint32_t partition) {
  const auto& by_name =
      storage_node_fs_meta_manager_by_name_for_each_copy_[copy];
  const auto found = by_name.find(meta.GetStorageNodeName());
  if (found == by_name.end() || partition >= found->second.size())
    return nullptr;
  return found->second[partition];
}

StorageNodeFsMetaManager* BlobfsFileEnvServer::ResolveManager_(
    uint64_t copy, const BlobfsDistributedFileMeta& meta) {
  if (copy >= storage_node_fs_meta_manager_by_name_for_each_copy_.size()) {
    return nullptr;
  }
  const auto& storage = meta.GetStorageNodeName();
  auto it =
      storage_node_fs_meta_manager_by_name_for_each_copy_[copy].find(storage);
  if (it == storage_node_fs_meta_manager_by_name_for_each_copy_[copy].end()) {
    return nullptr;
  }
  const auto& managers = it->second;
  if (!blobfs_layout_ready_ || copy >= blobfs_layout_.pools.size()) {
    return nullptr;
  }
  const BlobfsLayoutMember* member = nullptr;
  for (const auto& candidate : blobfs_layout_.pools[copy].members) {
    if (candidate.bdev == storage) {
      member = &candidate;
      break;
    }
  }
  if (member == nullptr) {
    return nullptr;
  }
  const auto& clusters = meta.GetClusterList();
  if (clusters.empty()) {
    return nullptr;
  }
  uint32_t index = 0;
  if (!BlobfsPartitionFromParentLba(*member, blobfs_partition_count_,
                                    clusters[0], &index) ||
      index >= managers.size()) {
    return nullptr;
  }
  auto* manager = managers[index];
  if (manager == nullptr || manager->PartitionIndex() != index) {
    return nullptr;
  }
  for (const auto cluster : clusters) {
    uint32_t cluster_partition = 0;
    if (!BlobfsPartitionFromParentLba(*member, blobfs_partition_count_, cluster,
                                      &cluster_partition) ||
        cluster_partition != index) {
      return nullptr;
    }
  }
  return manager;
}

namespace {

uint64_t LargeBinaryPoolBudget(const BlobfsLayoutMember& member,
                               uint64_t cluster_bytes) {
  const auto threshold =
      my_config::g_xz_config.GetLargeBinaryFileSizeThreshold();
  const uint64_t volume_bytes = member.part_blocks * member.block_len;
  return static_cast<uint64_t>(threshold * (volume_bytes / cluster_bytes)) *
         cluster_bytes;
}

uint64_t LargeBinaryPoolFileCount(uint64_t budget) {
  return budget / kMaxSizeOfPreLargeBinaryFile +
         (budget % kMaxSizeOfPreLargeBinaryFile != 0);
}

}  // namespace

bool BlobfsFileEnvServer::ProvisionLargeBinaryFilesForSlot_(uint64_t slot,
                                                            uint32_t partition,
                                                            bool ready) {
  const auto prefix = kLargeBinaryFilesZkNode + std::to_string(slot) + "/";
  std::vector<std::string> children;
  if (!zk_client_
           ->GetChildrenOfNodeSync(
               kLargeBinaryFilesZkNode + std::to_string(slot), children,
               ZkRequestPriority::kBackground)
           .ok()) {
    return false;
  }
  std::map<std::string, std::set<uint64_t>> published;
  for (const auto& child : children) {
    const auto parsed = ParseLargeBinaryPath(prefix + child);
    if (!parsed || !published[parsed->bdev].insert(parsed->index).second)
      return false;
  }
  uint64_t indexed_children = 0;
  for (const auto& member : blobfs_layout_.pools[slot].members) {
    auto* manager =
        storage_node_fs_meta_manager_by_name_for_each_copy_[slot].at(
            member.bdev)[partition];
    const uint64_t budget =
        LargeBinaryPoolBudget(member, blobfs_layout_.cluster_bytes);
    const uint64_t count = LargeBinaryPoolFileCount(budget);
    const auto& indices = published[member.bdev];
    if (!indices.empty() &&
        (!count || *indices.rbegin() / count >= blobfs_partition_count_)) {
      return false;
    }
    indexed_children += indices.size();
    if (!manager->fs_ptr_ && !ready) return false;

    std::vector<std::string> names;
    std::vector<std::string> paths;
    for (uint64_t i = 0; i < count; ++i) {
      const auto name =
          kLargeBinaryFileName + std::to_string(partition * count + i);
      if (ready && !indices.contains(partition * count + i)) return false;
      names.push_back(name);
      paths.push_back(prefix + member.bdev + name);
    }
    if (!manager->fs_ptr_) continue;

    std::vector<std::string> existing_paths;
    std::vector<size_t> existing_indices;
    for (size_t i = 0; i < paths.size(); ++i) {
      if (indices.contains(partition * count + i)) {
        existing_paths.push_back(paths[i]);
        existing_indices.push_back(i);
      }
    }
    std::vector<BlobfsDistributedFileMeta> existing;
    std::vector<leveldb::Status> statuses;
    FetchZkMetas(existing_paths, &existing, &statuses);
    size_t known = 0;
    for (uint64_t i = 0; i < count; ++i) {
      const uint64_t size = std::min(budget - i * kMaxSizeOfPreLargeBinaryFile,
                                     kMaxSizeOfPreLargeBinaryFile);
      spdk_file_stat stat{};
      manager->GetFileStatSync_(names[i], stat);
      std::vector<uint64_t> clusters;
      if (known < existing_indices.size() && existing_indices[known] == i) {
        const auto& meta = existing[known];
        if (!statuses[known++].ok() || ResolveManager_(slot, meta) != manager ||
            meta.GetFileSize() != size || stat.blobid == 0 ||
            stat.size != size ||
            manager->GetFileClustersSync_(names[i], &clusters) != 0 ||
            clusters != meta.GetClusterList()) {
          return false;
        }
        continue;
      }
      BlobfsDistributedFileMeta meta;
      if (stat.blobid == 0) {
        if (manager->CreateFileSync_(names[i], meta, size, std::nullopt) != 0)
          return false;
      } else if (stat.size != size) {
        meta.SetStorageNodeName(member.bdev);
        if (manager->ResizeFileSync_(names[i], size, meta) != 0) return false;
      } else {
        if (manager->GetFileClustersSync_(names[i], &clusters) != 0)
          return false;
        meta.SetStorageNodeName(member.bdev);
        meta.SetFileSize(size);
        meta.SetClusterList(clusters);
      }
      if (!meta.HasCompleteBlobfsMeta()) return false;
      const auto encoded = meta.EncodeMeta();
      if (!zk_client_->CreateNodeSync(paths[i], encoded.data(), encoded.size())
               .ok()) {
        return false;
      }
    }
    auto& left = LeftSize_(slot, manager);
    const auto available = left.load(std::memory_order_relaxed);
    if (available < 0 || static_cast<uint64_t>(available) < budget)
      return false;
    left.fetch_sub(budget, std::memory_order_relaxed);
  }
  return indexed_children == children.size();
}

leveldb::Status BlobfsFileEnvServer::ScanPartitionDirectory_(
    uint64_t slot, uint32_t partition, PartitionDirectorySnapshot* snapshot,
    int32_t known_cversion) {
  return ScanPartitionDirectory(
      slot, partition, blobfs_partition_count_, known_cversion, snapshot,
      [this](const auto& root, auto* names, auto* cversion) {
        return zk_client_->GetChildrenWithStat(root, names, cversion,
                                               ZkRequestPriority::kBackground);
      },
      [this](const auto& paths, auto* metas, auto* statuses) {
        FetchZkMetas(paths, metas, statuses);
      },
      [this, slot](const auto& meta) -> std::optional<uint32_t> {
        const auto* manager = ResolveManager_(slot, meta);
        if (manager) return manager->PartitionIndex();
        return std::nullopt;
      });
}

BlobfsFileEnvServer::OrphanWriters
BlobfsFileEnvServer::ReconcilePartitionBatch_(
    const std::vector<uint32_t>& partitions,
    const std::vector<std::vector<bool>>& rebuilding) {
  std::vector<std::string> db_members;
  const auto members_status = zk_client_->ListMembers(&db_members);
  if (!members_status.IsNotFound())
    RequireZk(members_status, "list DB members");
  const bool allow_quiesced_gc = startup_phase_ && db_members.empty();

  struct ReconcileStats {
    std::set<WriterBoot> reclaim;
    size_t deferred = 0;
    size_t reclaimed = 0;
    size_t undecodable = 0;
    bool paused = false;
  };
  std::vector<std::vector<ReconcileStats>> per_copy(
      copy_cnt_, std::vector<ReconcileStats>(partitions.size()));
  std::vector<std::thread> scans;
  scans.reserve(copy_cnt_);
  for (uint64_t c = 0; c < copy_cnt_; ++c) {
    scans.emplace_back([&, c] {
      auto slot_lock = slot_gates_[c].AcquireExclusive();
      std::set<WriterBoot> checked, drained;
      for (size_t p = 0; p < partitions.size(); ++p) {
        const auto partition = partitions[p];
        if (rebuilding[partition][c]) continue;
        const auto root = BlobfsPartitionRootZkPath(c, partition);
        PartitionDirectorySnapshot snapshot;
        RequireZk(ScanPartitionDirectory_(c, partition, &snapshot),
                  "scan " + root);
        auto& stats = per_copy[c][p];
        stats.undecodable = snapshot.undecodable_names.size();
        auto& zk_files = snapshot.files;
        auto& physical = Files_(c, partition).names;
        physical.clear();
        std::erase_if(zk_files, [&](const auto& file) {
          auto* manager =
              storage_node_fs_meta_manager_by_name_for_each_copy_[c].at(
                  file.storage)[partition];
          if (manager->fs_ptr_) return false;
          physical.emplace(file.name, manager);
          return true;
        });
        std::sort(zk_files.begin(), zk_files.end(),
                  [](const auto& a, const auto& b) { return a.name < b.name; });
        auto lookup = [&](const std::string& name) -> const ReconcileFile* {
          auto it = std::lower_bound(zk_files.begin(), zk_files.end(), name,
                                     [](const auto& file, const auto& key) {
                                       return file.name < key;
                                     });
          return it != zk_files.end() && it->name == name ? &*it : nullptr;
        };
        std::vector<ReconcileFile> blob_files;
        for (auto& manager : storage_node_fs_meta_manager_for_each_copy_[c]) {
          if (manager.PartitionIndex() != partition || !manager.fs_ptr_)
            continue;
          std::vector<std::string> deleting;
          const auto listed = manager.ListFilesWithSizeSync_(&deleting);
          for (const auto& name : deleting) {
            if (IsOrdinaryFile(name) &&
                !physical.emplace(name, &manager).second) {
              AbortProxy("duplicate pending deletion: " + root + "/" + name);
            }
          }
          for (const auto& file : listed) {
            if (IsPoolFile(file.name)) continue;
            if (!IsOrdinaryFile(file.name) ||
                InitialPartitionForFile(file.name, blobfs_partition_count_) !=
                    partition ||
                !physical.emplace(file.name, &manager).second) {
              AbortProxy("duplicate or misplaced BlobFS object: " + root + "/" +
                         file.name);
            }
            ReconcileFile rec{file.name, manager.name_, {}, file.size};
            if (const auto* found = lookup(file.name)) {
              const auto& meta = *found;
              if (meta.storage != manager.name_) {
                AbortProxy("BlobFS object is on the wrong storage: " +
                           file.name);
              }
              if (meta.size == file.size) {
                rec.clusters = meta.clusters;
              } else if (manager.GetFileClustersSync_(file.name,
                                                      &rec.clusters) != 0) {
                AbortProxy("cannot read clusters: " + root + "/" + file.name);
              }
            } else if (file.writer && !allow_quiesced_gc &&
                       !stats.undecodable) {
              rec.writer = {file.writer->node_id, file.writer->boot_inc};
              if (checked.insert(rec.writer).second &&
                  ReadComputeObjectBinding_(
                      ComputeFenceZkPath(rec.writer.first, rec.writer.second),
                      true)
                      .ok()) {
                drained.insert(rec.writer);
              }
            }
            blob_files.push_back(std::move(rec));
          }
        }

        for (const auto& name : snapshot.undecodable_names) {
          if (!physical.contains(name))
            AbortProxy("missing file for invalid metadata: " + name);
        }
        auto plan = ReconcileBlobfsB(zk_files, blob_files, drained,
                                     allow_quiesced_gc, stats.undecodable != 0);
        if (plan.fail_closed)
          AbortProxy("reconcile " + root + ": " + plan.reason);
        for (const auto& file : plan.zk_set) {
          const auto path = root + "/" + file.name;
          const auto deadline = std::chrono::steady_clock::now() + 5s;
          for (;;) {
            std::string encoded;
            int32_t version = -1;
            const auto read = zk_client_->GetNodeDataSyncWithStat(
                path, &encoded, &version, ZkRequestPriority::kBackground);
            if (!allow_quiesced_gc && read.IsNotFound()) break;
            RequireZk(read, "read latest " + path);

            BlobfsDistributedFileMeta meta;
            auto* manager = meta.DecodeFrom(encoded.data(), encoded.size())
                                ? ResolveManager_(c, meta)
                                : nullptr;
            if (!manager) {
              ++stats.undecodable;
              ReconcileSnapshotOrphanFilter({}, true, &plan);
              break;
            }
            const auto action =
                DecideBlobfsRepair({file.name, meta.GetStorageNodeName(),
                                    meta.GetClusterList(), meta.GetFileSize()},
                                   file);
            if (action == ReconcileRepair::kConflict ||
                manager != physical.at(file.name)) {
              AbortProxy("file metadata changed during reconciliation: " +
                         path);
            }
            if (action == ReconcileRepair::kKeep) break;

            meta.SetFileSize(file.size);
            meta.SetClusterList(file.clusters);
            const auto status = zk_client_->SetNodeDataSyncWithVersion(
                path, meta.EncodeMeta(), version, nullptr);
            if (status.ok()) break;
            if (!status.IsAborted() ||
                std::chrono::steady_clock::now() >= deadline) {
              RequireZk(status, "repair " + path);
            }
            CheckSession_();
          }
        }

        if (allow_quiesced_gc && !plan.orphan_gc_paused &&
            !plan.blobfs_delete.empty()) {
          PartitionDirectorySnapshot latest;
          RequireZk(
              ScanPartitionDirectory_(c, partition, &latest, snapshot.cversion),
              "recheck " + root);
          if (latest.cversion != snapshot.cversion) {
            stats.undecodable = latest.undecodable_names.size();
            std::set<std::string> referenced;
            for (const auto& file : latest.files) referenced.insert(file.name);
            ReconcileSnapshotOrphanFilter(referenced, stats.undecodable != 0,
                                          &plan);
          }
        }
        for (const auto& basename : plan.blobfs_delete) {
          CheckSession_();
          const int rc = physical.at(basename)->DeleteFileSync_(basename);
          if (rc != 0 && rc != -ENOENT) {
            AbortProxy("cannot reclaim BlobFS object: " + basename +
                       " status=" + std::to_string(rc));
          }
          physical.erase(basename);
        }
        stats.reclaim = std::move(plan.online_reclaim);
        stats.paused = plan.orphan_gc_paused;
        stats.reclaimed = plan.blobfs_delete.size();
        for (const auto& file : blob_files) {
          const auto it = physical.find(file.name);
          if (it == physical.end()) continue;
          if (!lookup(file.name)) ++stats.deferred;
          auto& left = LeftSize_(c, it->second);
          const auto available = left.load(std::memory_order_relaxed);
          if (available < 0 || static_cast<uint64_t>(available) < file.size) {
            AbortProxy("reconciled capacity underflow: " + root + "/" +
                       file.name);
          }
          left.fetch_sub(file.size, std::memory_order_relaxed);
        }
#ifdef ELSM_FAULT_INJECTION
        if (allow_quiesced_gc) {
          PartitionDirectorySnapshot final_snapshot;
          RequireZk(ScanPartitionDirectory_(c, partition, &final_snapshot),
                    "audit " + root);
          std::map<std::string, const ReconcileFile*> expected;
          for (const auto& file : final_snapshot.files)
            expected.emplace(file.name, &file);
          for (const auto& member : blobfs_layout_.pools[c].members) {
            auto* manager =
                storage_node_fs_meta_manager_by_name_for_each_copy_[c].at(
                    member.bdev)[partition];
            if (!manager->fs_ptr_)
              AbortProxy("missing audit device " + member.bdev);
            auto* dev = manager->bs_dev_ptr_;
            int64_t free_bytes = dev->blockcnt * dev->blocklen;
            const auto count = LargeBinaryPoolFileCount(
                LargeBinaryPoolBudget(member, blobfs_layout_.cluster_bytes));
            for (const auto& file : manager->ListFilesWithSizeSync_()) {
              if (IsPoolFile(file.name)) {
                uint64_t index;
                const auto* end = file.name.data() + file.name.size();
                const auto parsed =
                    std::from_chars(file.name.data() + 1, end, index);
                if (!count || parsed.ec != std::errc{} || parsed.ptr != end ||
                    index / count != partition ||
                    file.name != "L" + std::to_string(index)) {
                  AbortProxy("unexpected pool file " + file.name);
                }
                continue;
              }
              const auto it = expected.find(file.name);
              std::vector<uint64_t> clusters;
              if (it == expected.end() || it->second->storage != member.bdev ||
                  it->second->size != file.size ||
                  manager->GetFileClustersSync_(file.name, &clusters) != 0 ||
                  clusters != it->second->clusters) {
                AbortProxy("unexpected BlobFS object " + root + "/" +
                           file.name);
              }
              free_bytes -= file.size;
              expected.erase(it);
            }
            if (free_bytes !=
                LeftSize_(c, manager).load(std::memory_order_relaxed)) {
              AbortProxy("incorrect remaining capacity " + root);
            }
          }
          if (!expected.empty() || !final_snapshot.undecodable_names.empty()) {
            AbortProxy("incomplete BlobFS directory " + root);
          }
          thread_safe_print::ThreadSafePrintLine("blobfs_audit_ok " + root);
        }
#endif
      }
    });
  }
  for (auto& scan : scans) scan.join();
  OrphanWriters orphans;
  for (size_t p = 0; p < partitions.size(); ++p) {
    ReconcileStats total;
    for (const auto& copy : per_copy) {
      if (!copy[p].reclaim.empty())
        orphans[partitions[p]].insert(copy[p].reclaim.begin(),
                                      copy[p].reclaim.end());
      total.deferred += copy[p].deferred;
      total.reclaimed += copy[p].reclaimed;
      total.undecodable += copy[p].undecodable;
      total.paused |= copy[p].paused;
    }
    thread_safe_print::ThreadSafePrintLine(
        "blobfs_reconcile partition=", partitions[p],
        " quiesced_gc=", allow_quiesced_gc,
        " deferred_preserved=", total.deferred,
        " gc_reclaimed=", total.reclaimed, " orphan_gc_paused=", total.paused,
        " undecodable=", total.undecodable);
  }
  return orphans;
}

namespace {

void SortUniqueBlocks(std::vector<uint64_t>* blocks) {
  std::sort(blocks->begin(), blocks->end());
  blocks->erase(std::unique(blocks->begin(), blocks->end()), blocks->end());
}

uint64_t NewGrantCapability() {
  thread_local std::random_device random;
  return (static_cast<uint64_t>(random()) << 32) | random();
}

}  // namespace

BlockAllocEnvServer::BlockAllocEnvServer(uint64_t copy_count)
    : copy_cnt_(copy_count), pools_(copy_count) {}

bool BlockAllocEnvServer::IsComputeProcess(
    leveldb::ProcessIdentity identity) const {
  return identity.boot_inc != 0 &&
         compute_nodes_.contains(identity.physical_node_id);
}

void BlockAllocEnvServer::Pool::ForgetBlocks(
    const std::vector<uint64_t>& sorted_blocks) {
  for (auto it = sorted_blocks.begin(); it != sorted_blocks.end();) {
    const uint64_t start = *it++;
    uint64_t count = 1;
    while (it != sorted_blocks.end() && *it == start + count) {
      ++it;
      ++count;
    }
    ForgetBlockGrantRange(grants, start, count);
  }
}

void BlockAllocEnvServer::Pool::ReleaseBlocks(
    const std::vector<uint64_t>& sorted_blocks) {
  ForgetBlocks(sorted_blocks);
  allocator.ThreadsafeSetBlocksUsed(sorted_blocks, false);
}

BlockAllocEnvServer::BlockAllocEnvServer(
    std::shared_ptr<BlockAllocZkBackend> backend,
    const std::vector<uint64_t>& counts, std::set<uint32_t> nodes,
    size_t count_threshold, size_t bytes_threshold)
    : BlockAllocEnvServer(counts.size()) {
  compute_nodes_ = std::move(nodes);
  store_.zk = std::move(backend);
  store_.wal_count_threshold = count_threshold;
  store_.wal_bytes_threshold = bytes_threshold;
  if (store_.zk) role_ = Role::kStandby;
  for (size_t i = 0; i < counts.size(); ++i)
    pools_[i].allocator = LargeBinaryFileAllocatorServer(counts[i]);
}

void BlockAllocEnvServer::StepDownToStandby() { role_ = Role::kStandby; }

void BlockAllocEnvServer::SetSlotRebuilding(uint64_t slot, bool rebuilding) {
  if (slot >= copy_cnt_) return;
  std::unique_lock lock(pools_[slot].mu);
  pools_[slot].rebuilding = rebuilding;
}

const char* BlockAllocEnvServer::Unavailable(const Pool& pool) const {
  switch (role_.load()) {
    case Role::kStandby:
      return kBlockAllocNotActiveStatus;
    case Role::kRecovering:
      return kBlockAllocRecoveringStatus;
    case Role::kActive:
      return pool.rebuilding ? kBlockAllocRebuildingStatus : nullptr;
  }
  return kBlockAllocNotActiveStatus;
}

void BlockAllocEnvServer::Pool::Clear(const BlockAllocMetaPb& layout) {
  meta = layout;
  generation = meta.generation();
  incarnation = meta.incarnation();
  allocator = LargeBinaryFileAllocatorServer(meta.block_count());
  grants.clear();
  isolated_processes.clear();
  committed_retirees.clear();
  watermarks.clear();
  cache.clear();
  applied_vt_seq = in_progress_vt_seq = next_batch_index = 0;
  next_grant_id = 1;
  wal_count = wal_bytes = 0;
  recovered = false;
}

void BlockAllocEnvServer::Pool::Remember(const Wal& w) {
  if (!w.has_caller()) return;
  const auto& c = w.caller();
  Caller key{c.caller_node_id(), c.caller_boot_id()};
  auto& ack = watermarks[key];
  if (ack < c.ack_req_id()) {
    ack = c.ack_req_id();
    auto first = cache.lower_bound({key, 0, Wal::MALLOC});
    cache.erase(first, cache.upper_bound({key, ack, Wal::REPORT_USED}));
  }
  auto& entry = cache[{key, c.client_req_id(), w.op()}];
  entry.set_op(w.op());
  *entry.mutable_caller() = c;
  entry.set_digest(w.digest());
  entry.set_reply(w.reply());
}

void BlockAllocEnvServer::Pool::Apply(const Wal& w,
                                      const std::vector<uint64_t>& blocks) {
  switch (w.op()) {
    case Wal::RESET_SLOT:
      Clear(w.reset());
      rebuilding = false;
      return;
    case Wal::ISOLATE:
      isolated_processes.emplace(w.dead().physical_node_id(),
                                 w.dead().boot_inc());
      break;
    case Wal::AUTHORIZE_RETIRE:
      committed_retirees.insert(w.node());
      break;
    case Wal::REPORT_USED:
    case Wal::MALLOC:
      allocator.ThreadsafeSetBlocksUsed(blocks, true);
      break;
    case Wal::GC_RELEASE:
      if (w.final_batch()) applied_vt_seq = w.vt_seq();
      in_progress_vt_seq = w.final_batch() ? 0 : w.vt_seq();
      next_batch_index = w.final_batch() ? 0 : w.batch_index() + 1;
      ReleaseBlocks(blocks);
      break;
    case Wal::RECLAIM:
    case Wal::RETURN:
    case Wal::RETIRE:
      if (w.has_grant())
        ForgetBlocks(blocks);
      else
        ReleaseBlocks(blocks);
      break;
    default:
      std::terminate();
  }
  if (w.has_grant()) {
    RecordBlockGrantExtents(grants, blocks, DecodeBlockGrant(w.grant()));
    next_grant_id = w.grant().id() + 1;
  }
  Remember(w);
}

void BlockAllocEnvServer::Pool::Snapshot(
    uint64_t slot, GetBlockAllocSnapshotPbReply* state) const {
  state->set_slot(slot);
  state->set_generation(generation);
  state->set_incarnation(incarnation);
  state->set_block_count(allocator.block_cnt);
  state->set_applied_vt_seq(applied_vt_seq);
  state->set_in_progress_vt_seq(in_progress_vt_seq);
  state->set_next_batch_index(next_batch_index);
  state->set_next_grant_id(next_grant_id);
  std::vector<uint64_t> runs;
  allocator.ExportAllocatedRle(&runs);
  state->mutable_allocated_rle_blocks()->Assign(runs.begin(), runs.end());
  std::map<uint64_t, BlockAllocGrantSnapshotPb*> by_id;
  for (const auto& [start, extent] : grants) {
    auto& item = by_id[extent.grant.id];
    if (!item) {
      item = state->add_grants();
      item->set_grant_id(extent.grant.id);
      item->set_capability(extent.grant.capability);
      EncodeProcessIdentity(extent.grant.owner, item->mutable_owner());
    }
    item->add_rle_blocks(start);
    item->add_rle_blocks(extent.count);
  }
  for (const auto& [node, boot] : isolated_processes)
    EncodeProcessIdentity({node, boot}, state->add_isolated_processes());
  for (auto node : committed_retirees) state->add_committed_retirees(node);
}

void BlockAllocEnvServer::GetBlockAllocSnapshot(
    uint64_t slot, GetBlockAllocSnapshotPbReply& reply) {
  reply.Clear();
  if (slot >= copy_cnt_) return reply.set_status("invalid allocator slot");
  auto& pool = pools_[slot];
  std::shared_lock lock(pool.mu);
  if (auto error = Unavailable(pool)) return reply.set_status(error);
  pool.Snapshot(slot, &reply);
  reply.set_owner_epoch(owner_epoch_);
}

std::string BlockAllocEnvServer::Pool::Checkpoint(uint64_t slot) const {
  BlockAllocCheckpointPb ck;
  Snapshot(slot, ck.mutable_state());
  *ck.mutable_meta() = meta;
  for (const auto& [key, value] : cache) *ck.add_cached() = value;
  for (const auto& [caller, ack] : watermarks) {
    auto* item = ck.add_watermarks();
    item->set_caller_node_id(caller.first);
    item->set_caller_boot_id(caller.second);
    item->set_ack_req_id(ack);
  }
  return ck.SerializeAsString();
}

bool BlockAllocEnvServer::Pool::Restore(
    uint64_t slot, const std::string& snapshot,
    const std::vector<std::string>& records) {
  const auto layout = meta;
  if (!snapshot.empty()) {
    BlockAllocCheckpointPb ck;
    if (!ck.ParseFromString(snapshot)) return false;
    const auto& s = ck.state();
    if (s.slot() != slot || s.generation() != generation ||
        s.incarnation() != incarnation ||
        s.block_count() != allocator.block_cnt || !s.next_grant_id() ||
        ck.meta().head() + records.size() != meta.head() ||
        !allocator.LoadAllocatedRle(
            {s.allocated_rle_blocks().begin(), s.allocated_rle_blocks().end()}))
      return false;
    applied_vt_seq = s.applied_vt_seq();
    in_progress_vt_seq = s.in_progress_vt_seq();
    next_batch_index = s.next_batch_index();
    next_grant_id = s.next_grant_id();
    for (const auto& g : s.grants()) {
      if (!g.grant_id() || g.grant_id() >= next_grant_id ||
          g.rle_blocks_size() % 2)
        return false;
      BlockGrant grant{DecodeProcessIdentity(g.owner()), g.grant_id(),
                       g.capability(), generation};
      for (int i = 0; i < g.rle_blocks_size(); i += 2) {
        auto start = g.rle_blocks(i);
        auto count = g.rle_blocks(i + 1);
        if (!count || start >= allocator.block_cnt ||
            count > allocator.block_cnt - start ||
            !grants.emplace(start, BlockReturnExtent{start, count, grant})
                 .second)
          return false;
      }
    }
    for (const auto& id : s.isolated_processes())
      isolated_processes.emplace(id.physical_node_id(), id.boot_inc());
    committed_retirees.insert(s.committed_retirees().begin(),
                              s.committed_retirees().end());
    for (const auto& c : ck.watermarks())
      watermarks[{c.caller_node_id(), c.caller_boot_id()}] = c.ack_req_id();
    for (const auto& item : ck.cached()) Remember(item);
  }
  for (const auto& bytes : records) {
    Wal w;
    if (!w.ParseFromString(bytes) || !Wal::Op_IsValid(w.op()) ||
        w.runs_size() % 2 || w.incarnation() != incarnation ||
        (w.has_grant() && w.grant().id() != next_grant_id))
      return false;
    std::vector<uint64_t> blocks;
    for (int i = 0; i < w.runs_size(); i += 2) {
      auto b = w.runs(i);
      const auto count = w.runs(i + 1);
      if (!count || b >= allocator.block_cnt ||
          count > allocator.block_cnt - b ||
          (!blocks.empty() && blocks.back() >= b))
        return false;
      for (uint64_t n = 0; n < count; ++n) blocks.push_back(b + n);
    }
    Apply(w, blocks);
    ++wal_count;
    wal_bytes += bytes.size();
  }
  meta = layout;
  recovered = meta.has_persistent_state();
  return true;
}

leveldb::Status BlockAllocEnvServer::RecoverFromPersistentStore(
    const std::string& payload, uint64_t* epoch) {
  using leveldb::Status;
  std::lock_guard recovery(recovery_mu_);
  if (!store_.zk || !epoch)
    return Status::InvalidArgument("missing backend or epoch");
  role_ = Role::kRecovering;
  auto recover = [&]() -> Status {
    for (auto& pool : pools_) {
      std::unique_lock drain(pool.mu);
    }
    auto status = AcquireOwnerEpoch(*store_.zk, payload, &owner_epoch_,
                                    &owner_epoch_zk_version_);
    if (!status.ok()) return status;
    for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
      BlockAllocMetaPb meta;
      std::string snapshot;
      std::vector<std::string> records;
      status = store_.LoadSlotState(slot, &meta, &snapshot, &records);
      auto& pool = pools_[slot];
      if (status.IsNotFound()) {
        const auto count =
            zk_client_ ? LoadSlotBlockCount(slot) : pool.allocator.block_cnt;
        if (!count) return Status::InvalidArgument("missing slot size");
        meta.set_generation(1);
        meta.set_incarnation(1);
        meta.set_block_count(count);
        status = store_.PersistSlotMeta(slot, meta, owner_epoch_zk_version_);
      }
      if (!status.ok()) return status;
      std::unique_lock lock(pool.mu);
      pool.Clear(meta);
      if (!pool.Restore(slot, snapshot, records))
        return Status::Corruption("bad pool state");
      if (zk_client_) {
        std::string data;
        SlotReplaceRecord record;
        status = zk_client_->GetNodeDataSync(SlotReplaceZkPath(slot), &data);
        if (!status.ok() && !status.IsNotFound()) return status;
        if (status.ok() &&
            (!ParseSlotReplaceRecord(data, &record) || record.slot != slot))
          return Status::Corruption("invalid allocator slot replacement");
        pool.rebuilding = record.state == "rebuilding" ||
                          record.generation > meta.reset_storage_generation();
      }
    }
    if (zk_client_) {
      std::string owner;
      status = zk_client_->GetNodeDataSync(kBlobfsProxyBlockAllocOwnerZkNode,
                                           &owner);
      if (!status.ok() || owner != payload || stopping_->load() ||
          zk_client_->SessionState() != ZkSessionState::kConnected)
        return Status::Aborted(kBlockAllocNotActiveStatus);
    }
    return store_.zk->FencedMultiSyncWithVersion(
        kBlobfsProxyBlockAllocEpochZkNode, owner_epoch_zk_version_, {});
  };
  auto status = recover();
  Role expected = Role::kRecovering;
  if (!status.ok())
    StepDownToStandby();
  else if (!role_.compare_exchange_strong(expected, Role::kActive))
    return Status::Aborted(kBlockAllocNotActiveStatus);
  else
    *epoch = owner_epoch_;
  return status;
}

template <class Request, class Reply, class Prepare>
void BlockAllocEnvServer::Mutate(uint64_t slot, Wal::Op op,
                                 const Request& request, Reply& reply,
                                 Prepare prepare) {
  reply.Clear();
  if (slot >= copy_cnt_) return reply.set_status("invalid allocator pool");
  auto& pool = pools_[slot];
  std::unique_lock lock(pool.mu);
  if (auto error = Unavailable(pool);
      error && !(op == Wal::RESET_SLOT && error == kBlockAllocRebuildingStatus))
    return reply.set_status(error);
  Wal w;
  w.set_op(op);
  w.set_incarnation(pool.incarnation);
  if constexpr (requires { request.pool_incarnation(); }) {
    if ((request.pool_incarnation() || op == Wal::GC_RELEASE ||
         op == Wal::ISOLATE || op == Wal::RECLAIM) &&
        request.pool_incarnation() != pool.incarnation)
      return reply.set_status("allocator pool incarnation mismatch");
  }
  if constexpr (requires { request.req_meta(); }) {
    if (request.has_req_meta()) {
      const auto& c = request.req_meta();
      Caller caller{c.caller_node_id(), c.caller_boot_id()};
      if (!c.client_req_id() || !c.caller_boot_id() ||
          !compute_nodes_.contains(caller.first))
        return reply.set_status("invalid allocator caller");
      auto mark = pool.watermarks.find(caller);
      if constexpr (requires { request.storage_generation(); }) {
        if (request.expected_incarnation() != pool.incarnation)
          mark = pool.watermarks.end();
      }
      if (c.client_req_id() <= c.ack_req_id() ||
          (mark != pool.watermarks.end() && c.client_req_id() <= mark->second))
        return reply.set_status(kBlockAllocStaleReqStatus);
      auto normalized = request;
      normalized.mutable_req_meta()->clear_ack_req_id();
      auto bytes = normalized.SerializeAsString();
      unsigned char digest[SHA256_DIGEST_LENGTH];
      SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(),
             digest);
      w.set_digest(digest, sizeof(digest));
      *w.mutable_caller() = c;
      auto it = pool.cache.find({caller, c.client_req_id(), op});
      if (it != pool.cache.end()) {
        if (it->second.digest() != w.digest())
          return reply.set_status(
              leveldb::Status::InvalidArgument("request digest mismatch")
                  .ToString());
        if (op != Wal::ISOLATE) {
          if (!reply.ParseFromString(it->second.reply()))
            reply.set_status("invalid cached reply");
          return;
        }
      }
    }
  }
  std::vector<uint64_t> blocks;
  bool skip = false;
  if (const char* error = prepare(std::as_const(pool), w, blocks, skip))
    return reply.set_status(error);
  if (skip) return;
  if (w.has_grant() && pool.next_grant_id == UINT64_MAX) {
    reply.Clear();
    return reply.set_status("grant id exhausted");
  }
  if (w.has_caller()) w.set_reply(reply.SerializeAsString());
  auto meta = w.has_reset() ? w.reset() : pool.meta;
  std::string bytes;
  auto fail = [&](const leveldb::Status& s) {
    StepDownToStandby();
    reply.Clear();
    if (!s.IsAborted())
      ThreadSafePrintLineToStdErr("allocator persistence: ", s.ToString());
    reply.set_status(kBlockAllocNotActiveStatus);
  };
  if (store_.zk) {
    if (meta.head() == UINT64_MAX)
      return fail(leveldb::Status::Corruption("WAL exhausted"));
    meta.set_head(meta.head() + 1);
    meta.set_has_persistent_state(true);
    for (size_t i = 0; i < blocks.size();) {
      const auto start = i++;
      while (i < blocks.size() && blocks[i] == blocks[i - 1] + 1) ++i;
      w.add_runs(blocks[start]);
      w.add_runs(i - start);
    }
    bytes = w.SerializeAsString();
    auto s = store_.AppendWal(slot, meta, bytes, owner_epoch_zk_version_);
    if (!s.ok()) return fail(s);
  }
  pool.Apply(w, blocks);
  if (!store_.zk) return;
  pool.meta = std::move(meta);
  pool.wal_bytes += bytes.size();
  if (++pool.wal_count >= store_.wal_count_threshold ||
      pool.wal_bytes >= store_.wal_bytes_threshold) {
    auto s =
        store_.WriteCheckpoint(slot, pool.incarnation, pool.meta.head(),
                               pool.Checkpoint(slot), owner_epoch_zk_version_);
    if (!s.ok()) return fail(s);
    pool.wal_count = pool.wal_bytes = 0;
  }
}

void BlockAllocEnvServer::MallocBlocks(const MallocBlocksPbArg& r,
                                       MallocBlocksPbReply& reply) {
  const auto slot = r.which_copy();
  const auto owner = DecodeProcessIdentity(r.requester());
  if (r.query_generation_only()) {
    reply.Clear();
    if (slot >= copy_cnt_) return reply.set_status("invalid allocator pool");
    auto& p = pools_[slot];
    std::shared_lock lock(p.mu);
    if (auto error = Unavailable(p)) return reply.set_status(error);
    if (!IsComputeProcess(owner)) return reply.set_status("invalid requester");
    reply.set_allocator_generation(p.generation);
    reply.set_pool_incarnation(p.incarnation);
    return;
  }
  Mutate(slot, Wal::MALLOC, r, reply,
         [&](const Pool& p, Wal& w, auto& blocks, bool&) -> const char* {
           if (!IsComputeProcess(owner) ||
               p.isolated_processes.contains(
                   {owner.physical_node_id, owner.boot_inc}))
             return "invalid or isolated requester";
           if ((r.expected_generation() &&
                r.expected_generation() != p.generation) ||
               (r.expected_incarnation() &&
                r.expected_incarnation() != p.incarnation))
             return "allocator identity mismatch";
           reply.set_allocator_generation(p.generation);
           reply.set_pool_incarnation(p.incarnation);
           blocks = p.allocator.FindFreeBlocks(kBlockCntEachTimeAllocate);
           if (!blocks.empty()) {
             SortUniqueBlocks(&blocks);
             EncodeBlockGrant(
                 {owner, p.next_grant_id, NewGrantCapability(), p.generation},
                 w.mutable_grant());
             *reply.mutable_grant() = w.grant();
             reply.mutable_blocks()->Assign(blocks.begin(), blocks.end());
           }
           return nullptr;
         });
}

void BlockAllocEnvServer::ReportBlockUsed(const ReportBlockUsedPbArg& r,
                                          ReportBlockUsedPbReply& reply) {
  Mutate(r.which_copy(), Wal::REPORT_USED, r, reply,
         [&](const Pool& p, Wal&, auto& blocks, bool& skip) -> const char* {
           reply.set_allocator_generation(p.generation);
           auto reporter = DecodeProcessIdentity(r.reporter());
           if (r.allocator_generation() != p.generation)
             return "allocator generation mismatch";
           if (!IsComputeProcess(reporter) ||
               p.isolated_processes.contains(
                   {reporter.physical_node_id, reporter.boot_inc}))
             return "invalid block usage reporter";
           blocks.assign(r.blocks().begin(), r.blocks().end());
           SortUniqueBlocks(&blocks);
           if (!blocks.empty() && blocks.back() >= p.allocator.block_cnt)
             return "reported block outside allocator pool";
           skip = p.recovered;
           if (skip && !p.allocator.BlocksAreUsed(blocks))
             return "reported block is free";
           return nullptr;
         });
}

void BlockAllocEnvServer::ReturnBlocks(const ReturnBlocksPbArg& r,
                                       ReturnBlocksPbReply& reply) {
  Mutate(r.which_copy(), Wal::RETURN, r, reply,
         [&](const Pool& p, Wal& w, auto& blocks, bool&) -> const char* {
           auto owner = DecodeProcessIdentity(r.returner());
           if (!IsComputeProcess(owner) ||
               p.isolated_processes.contains(
                   {owner.physical_node_id, owner.boot_inc}))
             return "invalid or isolated returner";
           std::vector<BlockReturnExtent> extents;
           for (const auto& e : r.extents())
             extents.push_back(DecodeBlockReturnExtent(e));
           std::sort(
               extents.begin(), extents.end(),
               [](const auto& a, const auto& b) { return a.start < b.start; });
           for (const auto& e : extents) {
             auto it = p.grants.upper_bound(e.start);
             if (!e.count || it == p.grants.begin())
               return "invalid returned extent";
             const auto& actual = std::prev(it)->second;
             const auto limit = actual.start + actual.count;
             if (e.start >= limit || e.count > limit - e.start ||
                 e.grant != actual.grant)
               return "block return is outside the original grant";
             auto b = blocks.empty() ? e.start
                                     : std::max(e.start, blocks.back() + 1);
             for (; b < e.start + e.count; ++b) blocks.push_back(b);
           }
           if (r.recycle() && !blocks.empty()) {
             EncodeBlockGrant(
                 {owner, p.next_grant_id, NewGrantCapability(), p.generation},
                 w.mutable_grant());
             *reply.mutable_recycled_grant() = w.grant();
           }
           return nullptr;
         });
}

void BlockAllocEnvServer::RetireCommittedBlocks(
    const RetireCommittedBlocksPbArg& r, RetireCommittedBlocksPbReply& reply) {
  Mutate(r.which_copy(), Wal::RETIRE, r, reply,
         [&](const Pool& p, Wal& w, auto& blocks, bool&) -> const char* {
           auto owner = DecodeProcessIdentity(r.retiree());
           if (!IsComputeProcess(owner) ||
               p.isolated_processes.contains(
                   {owner.physical_node_id, owner.boot_inc}) ||
               !p.committed_retirees.contains(owner.physical_node_id))
             return "process has no committed retirement authority";
           if (r.allocator_generation() != p.generation)
             return "allocator generation mismatch";
           blocks.assign(r.blocks().begin(), r.blocks().end());
           SortUniqueBlocks(&blocks);
           if (!blocks.empty() && (blocks.back() >= p.allocator.block_cnt ||
                                   !p.allocator.BlocksAreUsed(blocks)))
             return "invalid committed block retirement";
           if (r.recycle() && !blocks.empty()) {
             EncodeBlockGrant(
                 {owner, p.next_grant_id, NewGrantCapability(), p.generation},
                 w.mutable_grant());
             *reply.mutable_recycled_grant() = w.grant();
           }
           return nullptr;
         });
}

void BlockAllocEnvServer::AuthorizeRpc(
    const AuthorizeCommittedRetirementPbArg& r,
    AuthorizeCommittedRetirementPbReply& reply) {
  Mutate(r.slot(), Wal::AUTHORIZE_RETIRE, r, reply,
         [&](const Pool& p, Wal& w, auto&, bool& skip) -> const char* {
           if (!compute_nodes_.contains(r.node_id()))
             return "invalid compute node";
           skip = p.committed_retirees.contains(r.node_id());
           w.set_node(r.node_id());
           return nullptr;
         });
}

void BlockAllocEnvServer::IsolateRpc(const IsolateDeadProcessGrantsPbArg& r,
                                     IsolateDeadProcessGrantsPbReply& reply) {
  Mutate(r.slot(), Wal::ISOLATE, r, reply,
         [&](const Pool& p, Wal& w, auto&, bool& skip) -> const char* {
           auto dead = DecodeProcessIdentity(r.dead_identity());
           if (!IsComputeProcess(dead)) return "invalid isolated process";
           skip = p.isolated_processes.contains(
               {dead.physical_node_id, dead.boot_inc});
           *w.mutable_dead() = r.dead_identity();
           for (const auto& [start, extent] : p.grants) {
             if (extent.grant.owner != dead) continue;
             for (uint64_t i = 0; i < extent.count; ++i)
               reply.add_candidate_blocks(start + i);
           }
           return nullptr;
         });
}

void BlockAllocEnvServer::ReclaimRpc(const ReclaimDeadProcessBlocksPbArg& r,
                                     ReclaimDeadProcessBlocksPbReply& reply) {
  Mutate(r.slot(), Wal::RECLAIM, r, reply,
         [&](const Pool& p, Wal& w, auto& blocks, bool&) -> const char* {
           auto dead = DecodeProcessIdentity(r.dead_identity());
           if (!IsComputeProcess(dead) ||
               !p.isolated_processes.contains(
                   {dead.physical_node_id, dead.boot_inc}))
             return "invalid isolated process";
           *w.mutable_dead() = r.dead_identity();
           blocks.assign(r.unused_blocks().begin(), r.unused_blocks().end());
           SortUniqueBlocks(&blocks);
           for (auto b : blocks) {
             auto it = p.grants.upper_bound(b);
             if (it == p.grants.begin())
               return "block is outside isolated grants";
             const auto& e = std::prev(it)->second;
             if (e.grant.owner != dead || b - e.start >= e.count)
               return "block is outside isolated grants";
           }
           return nullptr;
         });
}

void BlockAllocEnvServer::ReleaseGcVersionBlocksRpc(
    const ReleaseGcVersionBlocksPbArg& r,
    ReleaseGcVersionBlocksPbReply& reply) {
  Mutate(r.which_copy(), Wal::GC_RELEASE, r, reply,
         [&](const Pool& p, Wal& w, auto& blocks, bool& skip) -> const char* {
           if (!r.vt_seq()) return "invalid GC VT sequence";
           if (r.vt_seq() == p.in_progress_vt_seq &&
               r.batch_index() < p.next_batch_index && r.is_final_batch())
             return "inconsistent GC final batch";
           skip = r.vt_seq() <= p.applied_vt_seq ||
                  (r.vt_seq() == p.in_progress_vt_seq &&
                   r.batch_index() < p.next_batch_index);
           if (skip) return nullptr;
           if (p.in_progress_vt_seq && r.vt_seq() != p.in_progress_vt_seq)
             return "out-of-order GC VT sequence";
           if (r.batch_index() != p.next_batch_index ||
               (!r.is_final_batch() && r.batch_index() == UINT32_MAX))
             return "out-of-order GC batch index";
           blocks.assign(r.blocks().begin(), r.blocks().end());
           SortUniqueBlocks(&blocks);
           if (!blocks.empty() && (blocks.back() >= p.allocator.block_cnt ||
                                   !p.allocator.BlocksAreUsed(blocks)))
             return "invalid GC blocks";
           w.set_vt_seq(r.vt_seq());
           w.set_batch_index(r.batch_index());
           w.set_final_batch(r.is_final_batch());
           return nullptr;
         });
}

void BlockAllocEnvServer::ResetSlotAllocatorRpc(
    const ResetSlotAllocatorPbArg& r, ResetSlotAllocatorPbReply& reply,
    uint64_t count) {
  Mutate(r.slot(), Wal::RESET_SLOT, r, reply,
         [&](const Pool& p, Wal& w, auto&, bool& skip) -> const char* {
           if (r.members_digest().size() > 4096 ||
               (store_.zk &&
                (!r.storage_generation() || r.members_digest().empty())))
             return "invalid reset identity";
           skip = r.storage_generation() &&
                  r.storage_generation() == p.meta.reset_storage_generation() &&
                  r.members_digest() == p.meta.reset_members_digest();
           const bool already_installed =
               skip && r.expected_generation() == p.generation &&
               r.expected_incarnation() == p.incarnation;
           if (!already_installed &&
               ((r.expected_generation() &&
                 r.expected_generation() != p.generation - skip) ||
                (r.expected_incarnation() &&
                 r.expected_incarnation() != p.incarnation - skip)))
             return "allocator identity mismatch";
           if (!skip) {
             if (p.generation == UINT64_MAX || p.incarnation == UINT64_MAX ||
                 (r.storage_generation() &&
                  r.storage_generation() <= p.meta.reset_storage_generation()))
               return "stale or exhausted reset";
             if (!count) count = LoadSlotBlockCount(r.slot());
             if (!count && store_.zk && !zk_client_)
               count = p.allocator.block_cnt;
             if (!count) return "slot allocator reset failed";
             auto* meta = w.mutable_reset();
             meta->set_generation(p.generation + 1);
             meta->set_incarnation(p.incarnation + 1);
             meta->set_block_count(count);
             meta->set_reset_storage_generation(r.storage_generation());
             meta->set_reset_members_digest(r.members_digest());
             w.set_incarnation(meta->incarnation());
           }
           reply.set_new_generation(p.generation + !skip);
           reply.set_new_incarnation(p.incarnation + !skip);
           reply.set_ok(true);
           return nullptr;
         });
}

namespace {
leveldb::Status AllocStatus(const std::string& error) {
  return error.empty() ? leveldb::Status::OK()
                       : leveldb::Status::Aborted(error);
}
}  // namespace

leveldb::Status BlockAllocEnvServer::AuthorizeCommittedRetirement(
    uint64_t slot, uint32_t node) {
  AuthorizeCommittedRetirementPbArg r;
  r.set_slot(slot);
  r.set_node_id(node);
  AuthorizeCommittedRetirementPbReply reply;
  AuthorizeRpc(r, reply);
  return AllocStatus(reply.status());
}

leveldb::Status BlockAllocEnvServer::IsolateDeadProcessGrants(
    uint64_t slot, uint64_t inc, leveldb::ProcessIdentity dead,
    std::vector<uint64_t>* candidates) {
  IsolateDeadProcessGrantsPbArg r;
  r.set_slot(slot);
  r.set_pool_incarnation(inc);
  EncodeProcessIdentity(dead, r.mutable_dead_identity());
  IsolateDeadProcessGrantsPbReply reply;
  IsolateRpc(r, reply);
  candidates->assign(reply.candidate_blocks().begin(),
                     reply.candidate_blocks().end());
  return AllocStatus(reply.status());
}

leveldb::Status BlockAllocEnvServer::ReclaimDeadProcessBlocks(
    uint64_t slot, uint64_t inc, leveldb::ProcessIdentity dead,
    const std::vector<uint64_t>& unused) {
  ReclaimDeadProcessBlocksPbArg r;
  r.set_slot(slot);
  r.set_pool_incarnation(inc);
  EncodeProcessIdentity(dead, r.mutable_dead_identity());
  r.mutable_unused_blocks()->Assign(unused.begin(), unused.end());
  ReclaimDeadProcessBlocksPbReply reply;
  ReclaimRpc(r, reply);
  return AllocStatus(reply.status());
}

leveldb::Status BlockAllocEnvServer::ReleaseGcVersionBlocks(
    uint64_t slot, uint64_t inc, uint64_t seq, std::vector<uint64_t> blocks,
    uint32_t index, bool final) {
  ReleaseGcVersionBlocksPbArg r;
  r.set_which_copy(slot);
  r.set_pool_incarnation(inc);
  r.set_vt_seq(seq);
  r.set_batch_index(index);
  r.set_is_final_batch(final);
  r.mutable_blocks()->Assign(blocks.begin(), blocks.end());
  ReleaseGcVersionBlocksPbReply reply;
  ReleaseGcVersionBlocksRpc(r, reply);
  return AllocStatus(reply.status());
}

bool BlockAllocEnvServer::InstallSlotAllocator(uint64_t slot, uint64_t count) {
  ResetSlotAllocatorPbArg r;
  r.set_slot(slot);
  ResetSlotAllocatorPbReply reply;
  ResetSlotAllocatorRpc(r, reply, count);
  return reply.ok();
}

uint64_t BlockAllocEnvServer::LoadSlotBlockCount(uint64_t slot) {
  if (!zk_client_ || slot >= storage_node_names_for_each_copy_.size()) return 0;
  const auto& names = storage_node_names_for_each_copy_[slot];
  const std::set<std::string> intern(names.begin(), names.end());
  return TryLoadBlockBitmapFromZk(slot, zk_client_, intern, stopping_)
      .block_cnt;
}

void BlobfsFileEnvServer::FailSlotIoWithoutDetach(uint64_t slot) {
  thread_safe_print::FaTs("metadata_daemon_fail_slot_enter", " slot=", slot);
  if (slot >= storage_nodes_names_for_each_copy_.size() ||
      nvmf_host_core_list_.empty()) {
    thread_safe_print::FaTs("metadata_daemon_fail_slot_done", " slot=", slot,
                            " skipped=1");
    return;
  }
  failed_storage_slots_[slot].store(true, std::memory_order_release);
  const int core = nvmf_host_core_list_[0];
  for (const auto& name : storage_nodes_names_for_each_copy_[slot]) {
    FailNvmeBdevIoWithoutDetachAsync(name, core);
  }
  thread_safe_print::FaTs("metadata_daemon_fail_slot_done", " slot=", slot);
}

bool BlobfsFileEnvServer::RebindDeadStorageSlot(
    uint64_t slot, const std::vector<SlotMemberReplace>& members) {
  if (nvmf_host_core_list_.empty()) {
    ThreadSafePrintLineToStdErr(
        "add_replica metadata_daemon rebind skipped slot=", slot);
    return false;
  }
  const int core0 = nvmf_host_core_list_.front();
  auto& config = my_config::g_xz_config;
  const auto& ips = config.GetStorageNodeIpMap();
  struct ControllerRebind {
    const SlotMemberReplace& member;
    const std::string& attached_ip;
  };
  std::map<std::string, ControllerRebind> controllers;
  for (const auto& member : members) {
    const auto pending = pending_storage_ips_.find(member.bdev_name);
    const auto current = ips.find(member.bdev_name);
    const auto& attached_ip =
        pending != pending_storage_ips_.end()
            ? pending->second
            : (current != ips.end() ? current->second : member.old_ip);
    if (!controllers
             .emplace(NvmeCtrlrNameFromNs(member.bdev_name),
                      ControllerRebind{member, attached_ip})
             .second) {
      return false;
    }
  }
  for (const auto& [ctrlr, rebind] : controllers) {
    if (rebind.attached_ip != rebind.member.new_ip) {
      FailNvmeBdevIoWithoutDetachAsync(ctrlr, core0);
    }
  }
  FaTs("fileenv_unload_enter", " slot=", slot);
  for (auto& mgr : storage_node_fs_meta_manager_for_each_copy_[slot]) {
    UnloadBlobfsManager_(&mgr);
  }
  FaTs("fileenv_unload_done", " slot=", slot);
  FaTs("fileenv_nvme_attach_enter", " slot=", slot);
  for (const auto& [ctrlr, rebind] : controllers) {
    const auto& [member, attached_ip] = rebind;
    if (attached_ip == member.new_ip) continue;
    const auto meta_trsvcid = BlobfsMetaNvmfTrsvcid(member.trsvcid);
    if (DetachNvmeControllerSync(ctrlr, attached_ip, meta_trsvcid, member.nqn,
                                 core0) != 0 ||
        AttachNvmeControllerSync(ctrlr, member.new_ip, meta_trsvcid, member.nqn,
                                 core0, hostnqn_) != 0) {
      return false;
    }
    pending_storage_ips_.insert_or_assign(member.bdev_name, member.new_ip);
  }
  for (const auto& member : members) {
    if (WaitForBdevByName(member.bdev_name, core0) != 0) {
      ThreadSafePrintLineToStdErr(
          "add_replica metadata_daemon missing bdev ns=", member.bdev_name);
      return false;
    }
  }
  config.ReplaceStorageNodeIps(SlotReplacementIpUpdates(members));
  for (const auto& member : members)
    pending_storage_ips_.erase(member.bdev_name);
  FaTs("fileenv_nvme_attach_done", " slot=", slot);
  return true;
}

bool BlobfsFileEnvServer::FenceSlotPartitionBeforeRebind_(
    uint64_t slot, uint32_t partition, const SlotReplaceRecord& record) {
  const auto path = BlobfsPoolReadyZkPath(slot, partition);
  const auto owner = kBlobfsProxyOwnersZkNode + "/" + std::to_string(partition);
  VerifyPartitionOwner_(owner);
  return FencePoolReady_(
      record, &pool_ready_versions_[slot][partition],
      [&](std::string* marker, int32_t* version) {
        return zk_client_->GetNodeDataSyncWithStat(path, marker, version);
      },
      [&](bool exists, int32_t version, const std::string& fence) {
        return zk_client_->MultiSync(
            {{ZkMultiOp::kCheck, member_path_, -1, {}},
             {ZkMultiOp::kCheck, owner, -1, {}},
             {exists ? ZkMultiOp::kSet : ZkMultiOp::kCreate, path, version,
              fence}});
      });
}

bool BlobfsFileEnvServer::EnsureSlotRebound_(uint64_t slot,
                                             const SlotReplaceRecord& record) {
  if (slot >= storage_nodes_names_for_each_copy_.size() ||
      !SlotReplacementMatchesNames(record.members,
                                   storage_nodes_names_for_each_copy_[slot]) ||
      !SlotReplacementIpsMatchPrefix(
          record.members, my_config::g_xz_config.GetClusterIpPrefix())) {
    return false;
  }
  if (rebound_slot_gen_[slot] >= record.generation) return true;

  FaTs("fileenv_rebind_enter", " slot=", slot);
  if (!RebindDeadStorageSlot(slot, record.members)) return false;
  const int core = nvmf_host_core_list_[0];
  const auto& parents = storage_nodes_names_for_each_copy_[slot];
  const auto present = QueryBlobfsParentGeometry(core, {parents});
  const BlobfsLayout layout{blobfs_layout_.partition_count,
                            blobfs_layout_.cluster_bytes,
                            {blobfs_layout_.pools[slot]}};
  std::string error;
  std::vector<BlobfsSubvolume> subvolumes;
  if (present.size() != parents.size() ||
      !BlobfsLayoutMatchesGeometryV2(layout, present, &error) ||
      !PrepareBlobfsOnAppThread(core, layout, present, true, &subvolumes,
                                &error)) {
    ThreadSafePrintLineToStdErr(
        "add_replica slot geometry/split failed slot=", slot,
        " present=", present.size(), " error=", error);
    return false;
  }

  for (const auto& [parent, geometry] : present) {
    blobfs_present_geometry_[parent] = geometry;
    blobfs_present_parents_for_each_copy_[slot].insert(parent);
  }
  rebound_slot_gen_[slot] = record.generation;
  failed_storage_slots_[slot].store(false, std::memory_order_release);
  FaTs("fileenv_rebind_done", " slot=", slot);
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=fileenv_slot_rebound realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) + " slot=" +
      std::to_string(slot) + " gen=" + std::to_string(record.generation) +
      " node=" + std::to_string(self_member_.node_id));
  return true;
}

bool BlobfsFileEnvServer::ReloadSlotSubvolumesForPartition_(
    uint64_t slot, uint32_t partition) {
  size_t expected = 0;
  for (auto& mgr : storage_node_fs_meta_manager_for_each_copy_[slot]) {
    if (mgr.PartitionIndex() != partition) continue;
    ++expected;
    UnloadBlobfsManager_(&mgr);
  }
  const std::vector<uint64_t> slots{slot};
  FaTs("fileenv_fs_load_enter", " slot=", slot, " partition=", partition);
  if (InitBlobFs_(partition, slots, true) != expected) return false;
  FaTs("fileenv_fs_load_done", " slot=", slot, " partition=", partition);
  if (!CheckpointLoadedBlobfsSync_(partition, slots)) return false;
  auto& files = Files_(slot, partition).names;
  files.clear();
  for (auto* manager : managers_by_partition_[slot][partition]) {
    std::vector<std::string> pending;
    const auto listed = manager->ListFilesWithSizeSync_(&pending);
    for (const auto& name : pending) {
      if (IsOrdinaryFile(name) && !files.emplace(name, manager).second)
        return false;
    }
    for (const auto& file : listed) {
      if (IsPoolFile(file.name)) continue;
      if (!IsOrdinaryFile(file.name) ||
          InitialPartitionForFile(file.name, blobfs_partition_count_) !=
              partition ||
          !files.emplace(file.name, manager).second)
        return false;
      LeftSize_(slot, manager) -= file.size;
    }
  }
  return true;
}

bool BlobfsFileEnvServer::RebuildSlotPartition_(
    uint64_t slot, uint32_t partition, const SlotReplaceRecord& record) {
  const auto owner_path =
      kBlobfsProxyOwnersZkNode + "/" + std::to_string(partition);
  VerifyPartitionOwner_(owner_path);
  if (!FenceSlotPartitionBeforeRebind_(slot, partition, record)) return false;
  const auto ready_path = BlobfsPoolReadyZkPath(slot, partition);
  std::string marker;
  int32_t version = -1;
  const auto ready =
      zk_client_->GetNodeDataSyncWithStat(ready_path, &marker, &version);
  if (!ready.ok() && !ready.IsNotFound()) return false;
  if (ready.ok() && PoolReadyMatchesGeneration(marker, record.generation)) {
    const auto& managers = storage_node_fs_meta_manager_for_each_copy_[slot];
    const bool missing = std::any_of(
        managers.begin(), managers.end(), [partition](const auto& mgr) {
          return mgr.PartitionIndex() == partition && mgr.fs_ptr_ == nullptr;
        });
    if (missing &&
        (!ReloadSlotSubvolumesForPartition_(slot, partition) ||
         !ProvisionLargeBinaryFilesForSlot_(slot, partition, true))) {
      return false;
    }
    pool_ready_versions_[slot][partition] = version;
    return true;
  }
  if (!SlotPartitionNeedsRebuild(record, marker)) return false;

  const auto b_root = BlobfsPartitionRootZkPath(slot, partition);
  PartitionDirectorySnapshot snapshot;
  const auto scanned = ScanPartitionDirectory_(slot, partition, &snapshot);
  if (!scanned.ok()) {
    ThreadSafePrintLineToStdErr("scan ", b_root, ": ", scanned.ToString());
    return false;
  }

  std::vector<std::string> paths;
  for (const auto& file : snapshot.files) {
    paths.push_back(b_root + "/" + file.name);
  }
  for (const auto& name : snapshot.undecodable_names) {
    paths.push_back(b_root + "/" + name);
  }
  const auto c_prefix = kLargeBinaryFilesZkNode + std::to_string(slot) + "/";
  for (const auto& member : blobfs_layout_.pools[slot].members) {
    const auto count = LargeBinaryPoolFileCount(
        LargeBinaryPoolBudget(member, blobfs_layout_.cluster_bytes));
    const auto parent_prefix = c_prefix + member.bdev + kLargeBinaryFileName;
    for (uint64_t i = 0; i < count; ++i) {
      paths.push_back(parent_prefix + std::to_string(partition * count + i));
    }
  }
  VerifyPartitionOwner_(owner_path);
  if (!DeleteZkPathsBatched(paths) ||
      !ReloadSlotSubvolumesForPartition_(slot, partition)) {
    return false;
  }
  FaTs("fileenv_provision_enter", " slot=", slot, " partition=", partition);
  if (!ProvisionLargeBinaryFilesForSlot_(slot, partition, false) ||
      !PublishSlotPartitionReady_(slot, partition, record.generation)) {
    return false;
  }
  FaTs("fileenv_provision_done", " slot=", slot, " partition=", partition);
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=fileenv_slot_partition_ready realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) + " slot=" +
      std::to_string(slot) + " partition=" + std::to_string(partition) +
      " gen=" + std::to_string(record.generation) +
      " node=" + std::to_string(self_member_.node_id));
  return true;
}

bool BlobfsFileEnvServer::PublishSlotPartitionReady_(uint64_t slot,
                                                     uint32_t partition,
                                                     uint64_t generation) {
  const auto suffix = "/" + std::to_string(partition);
  const auto owner_path = kBlobfsProxyOwnersZkNode + suffix;
  const auto mount_path = kBlobfsProxyLastMountZkNode + suffix;
  const auto ready_path = BlobfsPoolReadyZkPath(slot, partition);
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  do {
    VerifyPartitionOwner_(owner_path);
    std::string data;
    int32_t mount_version;
    LastMountRecord mount;
    if (!zk_client_->GetNodeDataSyncWithStat(mount_path, &data, &mount_version)
             .ok() ||
        !ParseLastMountRecord(data, &mount) ||
        mount.slot_gens.size() != copy_cnt_ ||
        mount.member_name != self_member_.entry_name ||
        mount.hostnqn != hostnqn_ || mount.slot_gens[slot] > generation) {
      return false;
    }
    int32_t ready_version = -1;
    const auto ready =
        zk_client_->GetNodeDataSyncWithStat(ready_path, &data, &ready_version);
    if (!ready.ok() && !ready.IsNotFound()) return false;
    mount.slot_gens[slot] = generation;
    std::vector<int32_t> versions;
    const auto published = zk_client_->MultiSync(
        {{ZkMultiOp::kCheck, member_path_, -1, {}},
         {ZkMultiOp::kCheck, owner_path, -1, {}},
         {ZkMultiOp::kSet, mount_path, mount_version,
          FormatLastMountRecord(mount)},
         {ready.ok() ? ZkMultiOp::kSet : ZkMultiOp::kCreate, ready_path,
          ready_version, std::to_string(generation)}},
        &versions);
    if (published.ok()) {
      pool_ready_versions_[slot][partition] = versions.back();
      return true;
    }
    if (!published.IsAborted()) return false;
  } while (std::chrono::steady_clock::now() < deadline);
  return false;
}

}  // namespace spdk_env
