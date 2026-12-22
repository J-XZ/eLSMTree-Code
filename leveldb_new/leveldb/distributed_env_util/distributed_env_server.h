#pragma once

#include "distributed_env_util/block_alloc_store.h"

#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/blobfs_proxy_reconcile.h"
#include "distributed_env_util/blobfs_subvolume.h"
#include "distributed_env_util/distributed_env_app.h"
#include "distributed_env_util/large_binary_file_manager.h"
#include "distributed_env_util/rpc_setup.h"
#include "distributed_env_util/storage_node_manager.h"
#include "leveldb/status.h"
#include "my_signal.h"
#include "thread_pool.h"
#include "xzxz_grpc_server.h"
#include <absl/functional/any_invocable.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <utility>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <variant>
#include <vector>

namespace spdk_env {

class BlockAllocEnvServer;

class BlobfsFileEnvServer {
 public:
  BlobfsFileEnvServer(int grpc_port,
                      const std::vector<std::vector<std::string>>&
                          storage_node_names_for_each_copy,
                      uint32_t blobfs_partition_count,
                      bool blobfs_layout_publish, uint32_t self_node_id,
                      const std::string& instance_id,
                      const std::string& hostnqn,
                      DistributedEnvApp* app_manager);

  ~BlobfsFileEnvServer();

  void Start();
  void StartBlockAllocElection();
  void StepDownBlockAlloc();
  void CloseLocalWriteAdmission();
  void FailSlotIoWithoutDetach(uint64_t slot);

 private:
  enum PartitionState : uint8_t { kNotOwned, kLoading, kWritable };

  void EnsureBlobfsLayout_();
  void BuildBlobfsManagers_();
  void RefreshMembership_(bool startup);
  void WatchMembership_();
  void AcquireAssignedPartitions_();
  bool ClaimPartition_(uint32_t partition);
  void AcquirePartitionBatch_(const std::vector<uint32_t>& partitions);
  void RecordPartitionMount_(uint32_t partition);
  leveldb::Status ReadSlotReplace_(uint64_t slot, SlotReplaceRecord* record);
  bool FenceSlotPartitionBeforeRebind_(uint64_t slot, uint32_t partition,
                                       const SlotReplaceRecord& record);
  bool EnsureSlotRebound_(uint64_t slot, const SlotReplaceRecord& record);
  bool RebindDeadStorageSlot(uint64_t slot,
                             const std::vector<SlotMemberReplace>& members);
  bool RebuildSlotPartition_(uint64_t slot, uint32_t partition,
                             const SlotReplaceRecord& record);
  bool ReloadSlotSubvolumesForPartition_(uint64_t slot, uint32_t partition);
  bool PublishSlotPartitionReady_(uint64_t slot, uint32_t partition,
                                  uint64_t generation);
  void VerifyPartitionOwner_(const std::string& owner_path) const;
  void DrainPreviousHost_(uint32_t partition, const std::string& owner_path,
                          const std::string& previous_hostnqn);
  void CheckSession_() const;
  const char* PartitionError_(uint32_t partition) const;
  template <typename Reply>
  bool SetPartitionError_(uint32_t partition, Reply& response) const;
  struct BlobfsLoad;
  static void StartBlobfsLoad_(BlobfsLoad* load);
  static void UnloadBlobfsManager_(StorageNodeFsMetaManager* manager);
  size_t InitBlobFs_(uint32_t partition, const std::vector<uint64_t>& slots,
                     bool allow_unavailable);
  bool CheckpointLoadedBlobfsSync_(uint32_t partition,
                                   const std::vector<uint64_t>& slots);
  friend struct BlobfsScanTestPeer;
  static constexpr size_t kZkScanBatch = 64;
  static constexpr size_t kConcurrentScanBatches =
      (ZookeeperClient::kMaxInflightOps -
       ZookeeperClient::kForegroundReservedSlots) /
      kZkScanBatch;

  class ScanBudget {
   public:
    void lock() { permits_.acquire(); }
    void unlock() { permits_.release(); }

   private:
    std::counting_semaphore<kConcurrentScanBatches> permits_{
        kConcurrentScanBatches};
  };

  struct PartitionDirectorySnapshot {
    std::vector<ReconcileFile> files;
    std::vector<std::string> undecodable_names;
    int32_t cversion = -1;
  };

  template <class List, class Fetch, class Resolve>
  static leveldb::Status ScanPartitionDirectory(
      uint64_t slot, uint32_t partition, uint32_t partition_count,
      int32_t known_cversion, PartitionDirectorySnapshot* snapshot, List list,
      Fetch fetch, Resolve resolve) {
    const auto root = BlobfsPartitionRootZkPath(slot, partition);
    std::vector<std::string> names;
    const auto listed = list(root, &names, &snapshot->cversion);
    if (!listed.ok() ||
        (known_cversion != -1 && snapshot->cversion == known_cversion)) {
      return listed;
    }

    std::vector<std::string> paths;
    paths.reserve(names.size());
    for (const auto& name : names) {
      if (InitialPartitionForFile(name, partition_count) != partition) {
        return leveldb::Status::Corruption("misplaced BlobFS znode", name);
      }
      paths.push_back(root + "/" + name);
    }
    std::vector<BlobfsDistributedFileMeta> metas;
    std::vector<leveldb::Status> statuses;
    fetch(paths, &metas, &statuses);
    for (size_t i = 0; i < names.size(); ++i) {
      if (statuses[i].IsNotFound()) continue;
      if (!statuses[i].ok() && !statuses[i].IsCorruption()) return statuses[i];
      const auto& meta = metas[i];
      const auto physical_partition =
          statuses[i].ok() ? resolve(meta) : std::nullopt;
      if (!physical_partition) {
        snapshot->undecodable_names.push_back(std::move(names[i]));
        continue;
      }
      if (*physical_partition != partition) {
        return leveldb::Status::Corruption("misplaced BlobFS object", names[i]);
      }
      snapshot->files.push_back({std::move(names[i]), meta.GetStorageNodeName(),
                                 meta.GetClusterList(), meta.GetFileSize()});
    }
    return leveldb::Status::OK();
  }

  bool DeleteZkPathsBatched(const std::vector<std::string>& paths);
  void FetchZkMetas(const std::vector<std::string>& paths,
                    std::vector<BlobfsDistributedFileMeta>* metas,
                    std::vector<leveldb::Status>* statuses);
  leveldb::Status ScanPartitionDirectory_(uint64_t slot, uint32_t partition,
                                          PartitionDirectorySnapshot* snapshot,
                                          int32_t known_cversion = -1);
  using OrphanWriters = std::map<uint32_t, std::set<WriterBoot>>;
  OrphanWriters ReconcilePartitionBatch_(
      const std::vector<uint32_t>& partitions,
      const std::vector<std::vector<bool>>& rebuilding);
  bool ProvisionLargeBinaryFilesForSlot_(uint64_t slot, uint32_t partition,
                                         bool ready);
  StorageNodeFsMetaManager* ResolveManager_(
      uint64_t copy, const BlobfsDistributedFileMeta& meta);
  StorageNodeFsMetaManager* ResolveManager_(
      uint64_t copy, const BlobfsDistributedFileMeta& meta, uint32_t partition);
  std::atomic<int64_t>& LeftSize_(uint64_t copy,
                                  const StorageNodeFsMetaManager* mgr);
  friend struct BlobfsFileRpcTestPeer;
  friend struct DeferredFileCommitTestPeer;
  static leveldb::Status CommitDelete_(ZookeeperClient* zk,
                                       const std::string& fence,
                                       const std::string& path,
                                       int32_t version);
  class SlotGate {
   public:
    class SharedGuard {
     public:
      ~SharedGuard();
      SharedGuard(SharedGuard&& other) noexcept;
      SharedGuard& operator=(SharedGuard&& other) noexcept;
      SharedGuard(const SharedGuard&) = delete;
      SharedGuard& operator=(const SharedGuard&) = delete;

     private:
      friend class SlotGate;
      SharedGuard(SlotGate* gate, size_t shard) : gate_(gate), shard_(shard) {}
      SlotGate* gate_;
      size_t shard_;
    };

    class ExclusiveGuard {
     public:
      ~ExclusiveGuard();
      ExclusiveGuard(const ExclusiveGuard&) = delete;
      ExclusiveGuard& operator=(const ExclusiveGuard&) = delete;

     private:
      friend class SlotGate;
      explicit ExclusiveGuard(SlotGate* gate) : gate_(gate) {}
      SlotGate* gate_;
    };

    SharedGuard AcquireShared();
    ExclusiveGuard AcquireExclusive();

   private:
    static_assert(std::atomic<uint64_t>::is_always_lock_free);
    struct alignas(64) Shard {
      std::atomic<uint64_t> active{0};
    };

    void ReleaseShared(size_t shard);
    void ReleaseExclusive();

    std::array<Shard, 64> shards_;
    std::atomic<bool> exclusive_requested_{false};
    std::mutex exclusive_mutex_;
    std::condition_variable exclusive_cv_;
  };

  struct ComputeObjectGate {
    SlotGate gate;
    bool closed = false;
    std::atomic<bool> verified{false};
  };

  struct DeferredCreate {
    BlobfsWriterId writer;
    SlotGate::SharedGuard first_guard;
    std::optional<SlotGate::SharedGuard> second_guard;
  };

  ComputeObjectGate& GetComputeObjectGate_(const std::string& path);
  leveldb::Status ReadComputeObjectBinding_(const std::string& path,
                                            bool drained);
  bool AdmitMutation_(const grpc::ServerContext& context, std::string* fence,
                      std::optional<SlotGate::SharedGuard>* guard);
  std::optional<SlotGate::SharedGuard> AdmitDeferredObject_(
      const std::string& path, BlobfsWriterId* identity);
  std::optional<DeferredCreate> AdmitDeferredCreate_(
      const std::string& caller_path, const CreateFilePbArg& request);
  leveldb::Status QuiesceDeadComputeObjects_(const std::string& path);
  leveldb::Status ReconcileDeadComputeObjects_(const std::string& path,
                                               uint32_t partition);
  static size_t CountUnpublishedSsts_(
      WriterBoot writer, const std::string& storage,
      const std::vector<StorageNodeFsMetaManager::ListedBlobfsFile>& files,
      const std::map<std::string, std::string>& published);
  std::mutex compute_object_gates_mu_;
  std::map<std::string, ComputeObjectGate> compute_object_gates_;

  class FileKeys {
   private:
    using Key = std::pair<uint64_t, std::string>;

   public:
    class Guard {
     public:
      Guard(FileKeys& keys, uint64_t copy, const std::string& name);
      ~Guard();
      Guard(Guard&& other) noexcept;
      Guard& operator=(Guard&& other) noexcept;
      Guard(const Guard&) = delete;
      Guard& operator=(const Guard&) = delete;

     private:
      void Release();
      FileKeys* keys_;
      const Key* key_;
    };

   private:
    struct Shard {
      std::mutex mutex;
      std::map<Key, std::shared_ptr<std::atomic<bool>>> active;
    };
    Shard& ShardFor(const std::string& name);
    const Key* Enter(Key key);
    void Leave(const Key& key);

    std::array<Shard, 32> shards_;
  };

  template <class Read, class DeleteZk, class DeletePhysical>
  static leveldb::Status DeleteDeferredFile_(const DeleteFilePbArg& request,
                                             Read read, DeleteZk delete_zk,
                                             DeletePhysical delete_physical) {
    if (request.file_name().empty() || request.storage_node_name().empty()) {
      return leveldb::Status::InvalidArgument("invalid deferred identity");
    }
    std::string encoded;
    int32_t version = -1;
    const auto status = read(&encoded, &version);
    if (!status.ok() && !status.IsNotFound()) return status;
    BlobfsDistributedFileMeta meta;
    if (status.ok() &&
        (version < 0 || !meta.DecodeFrom(encoded.data(), encoded.size()))) {
      return leveldb::Status::Corruption("invalid BlobFS metadata or version");
    }
    const bool published = status.ok();
    if (published && (!request.has_expected_zk_version() ||
                      request.expected_zk_version() != version)) {
      return leveldb::Status::Aborted("deferred file is already published");
    }
    if (published && meta.GetStorageNodeName() != request.storage_node_name()) {
      return leveldb::Status::Corruption("deferred placement mismatch");
    }
    return delete_physical(published ? &meta : nullptr, [&] {
      return published ? delete_zk(version) : leveldb::Status::OK();
    });
  }

  enum class ExistingCreate { kReuse, kPublish, kRecreate, kExists, kConflict };

  static ExistingCreate CheckExistingCreate_(
      const std::optional<BlobfsWriterId>& owner, const BlobfsWriterId* writer,
      bool retry, uint64_t requested, uint64_t physical,
      const BlobfsDistributedFileMeta* published, bool drained);

  struct DeleteTarget {
    StorageNodeFsMetaManager* manager = nullptr;
    uint64_t size = 0;
    bool stat_first = false;
  };

  struct DeleteBatchItem {
    size_t index;
    uint64_t copy;
    std::string name;
    uint32_t partition;
    std::string path;
    DeleteTarget target;
  };

  template <class Read, class DeleteZk, class Resolve>
  static leveldb::Status DeletePublishedFile_(int32_t expected_version,
                                              DeleteTarget* target, Read read,
                                              DeleteZk delete_zk,
                                              Resolve resolve) {
    if (target->manager) {
      const auto status = delete_zk(expected_version);
      if (status.ok()) return status;
      *target = {};
      if (status.IsNotFound()) return leveldb::Status::OK();
      if (!status.IsAborted() || status.message() == "compute instance fenced")
        return status;
    }

    std::string encoded;
    int32_t version = -1;
    DeleteTarget current;
    constexpr int kMaxAttempts = 4;
    for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
      const auto read_status = read(&encoded, &version);
      if (read_status.IsNotFound()) return leveldb::Status::OK();
      if (!read_status.ok()) return read_status;

      BlobfsDistributedFileMeta meta;
      if (version < 0 || !meta.DecodeFrom(encoded.data(), encoded.size())) {
        return leveldb::Status::Corruption(
            "DeleteFilePb invalid BlobFS metadata or version");
      }

      auto* manager = resolve(meta);
      if (attempt != 0 &&
          (current.manager != manager || current.size > meta.GetFileSize())) {
        return leveldb::Status::Aborted("DeleteFilePb concurrent replacement");
      }
      if (!manager) {
        return leveldb::Status::IOError(
            "DeleteFilePb subvolume is unavailable");
      }
      current = {manager, meta.GetFileSize(), false};

      const auto status = delete_zk(version);
      if (status.ok()) {
        *target = std::move(current);
        return status;
      }
      if (status.IsNotFound()) return leveldb::Status::OK();
      if (!status.IsAborted() || status.message() == "compute instance fenced")
        return status;
    }
    return leveldb::Status::Aborted(
        "DeleteFilePb exhausted metadata retry budget");
  }

  template <class Pending, class Multi, class Enqueue, class Wait,
            class Resolve, class Prepare>
  static leveldb::Status DeleteBatchWithVersions_(
      const DeleteFilesBatchPbArg& request, std::vector<DeleteBatchItem>& items,
      const std::vector<ZkMultiOp>& ops, std::vector<std::string>& statuses,
      Multi multi, Enqueue enqueue, Wait wait, Resolve resolve,
      Prepare prepare) {
    if (ops.size() == items.size()) {
      const auto status = multi(ops);
      if ((!status.IsAborted() && !status.IsNotFound()) ||
          status.message() == "compute instance fenced")
        return status;
    }

    std::vector<ZkMultiOp> fetched_ops;
    std::vector<size_t> fetched_indices;
    for (size_t off = 0; off < items.size(); off += kZkScanBatch) {
      const size_t n = std::min(kZkScanBatch, items.size() - off);
      std::vector<Pending> pending(n);
      std::vector<leveldb::Status> enqueued(n);
      for (size_t i = 0; i < n; ++i) {
        auto& item = items[off + i];
        item.target = {};
        if (request.items(item.index).defer_zk()) continue;
        enqueued[i] = enqueue(item.path, &pending[i]);
      }
      for (size_t i = 0; i < n; ++i) {
        auto& item = items[off + i];
        if (request.items(item.index).defer_zk()) continue;
        BlobfsDistributedFileMeta meta;
        const auto status =
            enqueued[i].ok() ? wait(pending[i], &meta) : enqueued[i];
        if (status.IsNotFound()) continue;
        if (!status.ok()) {
          statuses[item.index] = status.ToString();
          continue;
        }
        if (meta.GetZkVersion() < 0) {
          statuses[item.index] =
              leveldb::Status::Corruption(
                  "DeleteFilePb invalid BlobFS metadata version")
                  .ToString();
          continue;
        }
        auto* manager = resolve(item, meta);
        if (!manager) {
          statuses[item.index] =
              leveldb::Status::IOError("BlobFS subvolume is unavailable")
                  .ToString();
          continue;
        }
        item.target = {manager, meta.GetFileSize(), false};
        fetched_ops.push_back(
            {ZkMultiOp::kDelete, item.path, meta.GetZkVersion(), {}});
        fetched_indices.push_back(off + i);
      }
    }

    const auto fallback = [&](DeleteBatchItem& item) {
      item.target = {};
      const auto status = prepare(request.items(item.index), item);
      if (!status.ok()) statuses[item.index] = status.ToString();
    };
    if (!fetched_ops.empty()) {
      const auto status = multi(fetched_ops);
      if (!status.ok()) {
        if ((!status.IsAborted() && !status.IsNotFound()) ||
            status.message() == "compute instance fenced")
          return status;
        for (size_t index : fetched_indices) fallback(items[index]);
      }
    }
    for (auto& item : items) {
      if (request.items(item.index).defer_zk()) fallback(item);
    }
    return leveldb::Status::OK();
  }

  DeleteTarget CachedDeleteTarget_(const DeleteFilePbArg& request,
                                   uint32_t partition);
  leveldb::Status PrepareDelete_(const DeleteFilePbArg& request,
                                 uint32_t partition, const std::string& zk_path,
                                 DeleteTarget* target,
                                 const std::string& fence);
  template <class Start>
  void SubmitDelete_(uint64_t copy, std::string name, DeleteTarget target,
                     Start start);

  template <class Read, class Publish>
  static bool FencePoolReady_(const SlotReplaceRecord& record,
                              int32_t* pool_version, Read read,
                              Publish publish) {
    std::string marker;
    int32_t version = -1;
    const auto status = read(&marker, &version);
    if (!status.ok() && !status.IsNotFound()) return false;
    if (status.ok() && PoolReadyMatchesGeneration(marker, record.generation)) {
      return true;
    }
    if (record.state != "rebuilding") return false;
    *pool_version = -1;
    const auto fence = "rebuilding:" + std::to_string(record.generation);
    return (status.ok() && marker == fence) ||
           publish(status.ok(), version, fence).ok();
  }

  template <class Read, class Prepare, class Publish>
  static void ReserveFileWithCas_(ReserveFilePbReply& response, Read read,
                                  Prepare prepare, Publish publish) {
    std::string encoded;
    int32_t version = -1;
    BlobfsDistributedFileMeta meta;
    if (!read(meta, encoded, version, true)) return;
    std::vector<uint64_t> old_clusters;
    auto old_size = meta.GetFileSize();
    if (!prepare(meta, &old_clusters)) {
      if (response.status().empty()) {
        response.set_encoded_meta(encoded);
        response.set_zk_version(version);
      }
      return;
    }

    constexpr int kMaxAttempts = 8;
    for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
      const auto data = meta.EncodeMeta();
      int32_t new_version = -1;
      const auto status = publish(data, version, &new_version);
      if (status.ok()) {
        response.set_encoded_meta(data.data(), data.size());
        response.set_zk_version(new_version);
        return;
      }
      if (!status.IsAborted()) {
        response.set_status(status.ToString());
        return;
      }

      BlobfsDistributedFileMeta latest;
      const auto previous_version = version;
      if (!read(latest, encoded, version, false)) return;
      const auto& allocation = latest.GetClusterList();
      if (version <= previous_version ||
          latest.GetWhichCopy() != meta.GetWhichCopy() ||
          latest.GetActualPartition() != meta.GetActualPartition() ||
          latest.GetWhichClient() != meta.GetWhichClient() ||
          latest.GetCurrentUsedSize() < meta.GetCurrentUsedSize() ||
          latest.GetStorageNodeName() != meta.GetStorageNodeName() ||
          latest.GetFileSize() < old_size ||
          latest.GetFileSize() > meta.GetFileSize() ||
          old_clusters.size() > allocation.size() ||
          allocation.size() > meta.GetClusterList().size() ||
          !std::equal(old_clusters.begin(), old_clusters.end(),
                      allocation.begin()) ||
          !std::equal(allocation.begin(), allocation.end(),
                      meta.GetClusterList().begin())) {
        response.set_status("ReserveFilePb allocation changed");
        return;
      }
      if (latest.GetFileSize() == meta.GetFileSize() &&
          allocation == meta.GetClusterList()) {
        response.set_encoded_meta(encoded);
        response.set_zk_version(version);
        return;
      }
      old_size = latest.GetFileSize();
      old_clusters = allocation;
      meta.SetCurrentUsedSize(latest.GetCurrentUsedSize());
      meta.SetWhichClient(latest.GetWhichClient());
    }
    response.set_status("ReserveFilePb exhausted metadata retry budget");
  }

  class FileRpcCompletion {
   public:
    FileRpcCompletion(BlobfsFileEnvServer* server,
                      XzGrpcDeferredCompletion&& completion)
        : server_(server), completion_(std::move(completion)) {}
    FileRpcCompletion(FileRpcCompletion&& other) noexcept
        : server_(std::exchange(other.server_, nullptr)),
          completion_(std::move(other.completion_)) {}
    ~FileRpcCompletion();

   private:
    BlobfsFileEnvServer* server_;
    XzGrpcDeferredCompletion completion_;
  };

  struct FileRpcGuards {
    FileRpcCompletion completion;
    SlotGate::SharedGuard slot;
    FileKeys::Guard key;
    std::optional<SlotGate::SharedGuard> compute;
  };

  template <class Run>
  bool EnqueueFileRpc_(XzGrpcDeferredCompletion&& completion, Run run,
                       bool urgent = false) {
    if (!file_rpc_accepting_.load()) return false;
    const uint64_t limit = urgent ? 256u : 224u;
    auto inflight = inflight_file_rpcs_.load();
    do {
      if (inflight >= limit) return false;
    } while (
        !inflight_file_rpcs_.compare_exchange_weak(inflight, inflight + 1));
    if (!file_rpc_accepting_.load()) {
      ReleaseFileRpc_();
      return false;
    }

    using Task = std::pair<Run, FileRpcCompletion>;
    auto& workers =
        urgent ? urgent_file_rpc_workers_ : file_rpc_request_workers_;
    workers->PostWork(
        [](void* raw) {
          std::unique_ptr<Task> task(static_cast<Task*>(raw));
          task->first(task->second);
        },
        new Task(std::move(run),
                 FileRpcCompletion(this, std::move(completion))));
    return true;
  }

  template <class Complete>
  void PostFileRpcCompletion_(Complete complete) {
    std::lock_guard lock(file_rpc_post_mu_);
    file_rpc_workers_->PostWork(
        [](void* raw) {
          std::unique_ptr<Complete> task(static_cast<Complete*>(raw));
          (*task)();
        },
        new Complete(std::move(complete)));
  }

  void ReleaseFileRpc_();
  friend struct BlockAllocatorGenerationTestPeer;
  explicit BlobfsFileEnvServer(std::unique_ptr<BlockAllocEnvServer> allocator);
  grpc::Server* StartFileRpc_(const std::string& address);
  bool RecoverBlockAlloc_(const std::string& address);
  std::unique_ptr<BlockAllocEnvServer> block_alloc_;
  std::thread block_alloc_thread_;
  void RecordCreate_(uint32_t partition, const std::string& file_name);
  static void SetCreateError_(CreateFilePbReply& response, int rc);

  class FileOpMutex {
   public:
    void lock();
    void LockUrgent();
    void unlock();
    void SubmitAsync(absl::AnyInvocable<void()> start_op,
                     bool high_priority = true);
    void FinishOne();

    std::atomic<uint32_t> pending_ops{0};
    std::atomic<int64_t> left_size{0};

   private:
    struct SyncWaiter {
      std::condition_variable cv;
      bool ready = false;
    };

    std::mutex mutex_;
    bool active_ = false;
    using WaitItem = std::variant<SyncWaiter*, absl::AnyInvocable<void()>>;
    void Lock_(std::deque<WaitItem>& queue);
    std::deque<WaitItem> urgent_queue_;
    std::deque<WaitItem> high_queue_;
    std::deque<WaitItem> low_queue_;
    uint32_t consecutive_high_ = 0;
    static constexpr uint32_t kMaxConsecutiveHigh = 4;
  };
  FileOpMutex& FileOpMutex_(uint64_t copy, const std::string& spdk_bdev_name);

  uint64_t copy_cnt_ = 0;
  const uint32_t blobfs_partition_count_;
  const bool blobfs_layout_publish_;
  const ProxyMember self_member_;
  const std::string member_path_;
  const std::string hostnqn_;
  StorageHostDrainClient storage_drain_client_;
  std::mutex partition_recovery_mu_;
  ScanBudget scan_budget_;
  std::vector<uint64_t> rebound_slot_gen_;
  std::vector<SlotGate> slot_gates_;
  std::vector<std::vector<int32_t>> pool_ready_versions_;
  std::vector<std::atomic<bool>> failed_storage_slots_;
  const uint64_t session_epoch_;
  std::vector<std::atomic<uint8_t>> partition_states_;
  FileKeys file_keys_;
  struct PartitionFiles {
    std::mutex mu;
    std::unordered_map<std::string, StorageNodeFsMetaManager*> names;

    StorageNodeFsMetaManager* Find(const std::string& name) {
      std::lock_guard lock(mu);
      auto it = names.find(name);
      return it == names.end() ? nullptr : it->second;
    }

    template <class Remove>
    bool Reclaim(const std::string& name, StorageNodeFsMetaManager* manager,
                 uint64_t size, std::atomic<int64_t>& left, Remove remove) {
      if (Find(name) != manager || remove(manager, name) != 0) return false;
      left += size;
      Set(name, nullptr);
      return true;
    }

    void Set(const std::string& name, StorageNodeFsMetaManager* manager) {
      std::lock_guard lock(mu);
      if (manager)
        names.insert_or_assign(name, manager);
      else
        names.erase(name);
    }
  };
  std::vector<PartitionFiles> occupied_;
  PartitionFiles& Files_(uint64_t copy, uint32_t partition) {
    return occupied_[copy * blobfs_partition_count_ + partition];
  }
  bool startup_phase_{true};
  std::atomic<bool> admission_closed_{false};
  std::atomic<uint64_t> served_creates_{0};
  std::atomic<bool> stop_membership_{false};
  std::thread membership_thread_;
  std::vector<std::jthread> orphan_workers_;
  std::map<uint32_t, std::string> initial_member_entries_;
  std::shared_ptr<const std::vector<uint32_t>> routes_;
  size_t loaded_subvolumes_ = 0;

  int grpc_server_port_ = 0;

  std::atomic<bool> file_rpc_accepting_{false};
  std::atomic<uint32_t> inflight_file_rpcs_{0};
  std::unique_ptr<threadpool::ThreadPool> file_rpc_request_workers_;
  std::unique_ptr<threadpool::ThreadPool> urgent_file_rpc_workers_;
  std::mutex file_rpc_post_mu_;
  std::unique_ptr<threadpool::ThreadPool> file_rpc_workers_;
  std::function<void()> stop_file_rpc_;

  std::vector<int> nvmf_host_core_list_;

  std::vector<std::vector<std::string>> storage_nodes_names_for_each_copy_;
  std::map<std::string, std::string> pending_storage_ips_;
  std::vector<std::vector<StorageNodeFsMetaManager>>
      storage_node_fs_meta_manager_for_each_copy_;
  std::vector<std::map<std::string, std::vector<StorageNodeFsMetaManager*>>>
      storage_node_fs_meta_manager_by_name_for_each_copy_;

  std::vector<std::vector<std::vector<StorageNodeFsMetaManager*>>>
      managers_by_partition_;

  DistributedEnvApp* app_manager_;
  spdk_env::ZookeeperClient* zk_client_;
  BlobfsLayout blobfs_layout_;
  std::vector<BlobfsSubvolume> blobfs_subvolumes_;
  std::map<std::string, BlobfsParentGeometry> blobfs_present_geometry_;
  std::vector<std::set<std::string>> blobfs_present_parents_for_each_copy_;
  bool blobfs_layout_ready_{false};
  std::vector<std::map<std::string, FileOpMutex>> file_op_mu_;
};

class BlockAllocEnvServer {
 public:
  BlockAllocEnvServer(std::shared_ptr<BlockAllocZkBackend> backend,
                      const std::vector<uint64_t>& counts,
                      std::set<uint32_t> compute_nodes,
                      size_t wal_count_threshold = 256,
                      size_t wal_bytes_threshold = 8 * 1024 * 1024);
  leveldb::Status RecoverFromPersistentStore(const std::string& payload,
                                             uint64_t* epoch);
  void StepDownToStandby();
  void SetSlotRebuilding(uint64_t slot, bool rebuilding);
  void GetBlockAllocSnapshot(uint64_t slot,
                             GetBlockAllocSnapshotPbReply& reply);

  virtual ~BlockAllocEnvServer() = default;

  leveldb::Status AuthorizeCommittedRetirement(uint64_t slot, uint32_t node);

  leveldb::Status ReleaseGcVersionBlocks(uint64_t slot,
                                         uint64_t pool_incarnation,
                                         uint64_t vt_seq,
                                         std::vector<uint64_t> blocks,
                                         uint32_t batch_index = 0,
                                         bool is_final_batch = true);

  leveldb::Status IsolateDeadProcessGrants(uint64_t slot,
                                           uint64_t pool_incarnation,
                                           leveldb::ProcessIdentity dead,
                                           std::vector<uint64_t>* candidates);
  leveldb::Status ReclaimDeadProcessBlocks(uint64_t slot,
                                           uint64_t pool_incarnation,
                                           leveldb::ProcessIdentity dead,
                                           const std::vector<uint64_t>& unused);

 private:
  friend class BlobfsFileEnvServer;
  friend struct BlockAllocatorGenerationTestPeer;
  explicit BlockAllocEnvServer(uint64_t copy_count);
  bool InstallSlotAllocator(uint64_t slot, uint64_t block_count);
  void MallocBlocks(const MallocBlocksPbArg& request,
                    MallocBlocksPbReply& reply);
  void ReportBlockUsed(const ReportBlockUsedPbArg& request,
                       ReportBlockUsedPbReply& reply);
  void ReturnBlocks(const ReturnBlocksPbArg& request,
                    ReturnBlocksPbReply& reply);
  void RetireCommittedBlocks(const RetireCommittedBlocksPbArg& request,
                             RetireCommittedBlocksPbReply& reply);
  void ReleaseGcVersionBlocksRpc(const ReleaseGcVersionBlocksPbArg& request,
                                 ReleaseGcVersionBlocksPbReply& reply);

  void ResetSlotAllocatorRpc(const ResetSlotAllocatorPbArg&,
                             ResetSlotAllocatorPbReply&, uint64_t count = 0);
  void AuthorizeRpc(const AuthorizeCommittedRetirementPbArg&,
                    AuthorizeCommittedRetirementPbReply&);
  void IsolateRpc(const IsolateDeadProcessGrantsPbArg&,
                  IsolateDeadProcessGrantsPbReply&);
  void ReclaimRpc(const ReclaimDeadProcessBlocksPbArg&,
                  ReclaimDeadProcessBlocksPbReply&);

  enum class Role { kStandby, kRecovering, kActive };
  std::atomic<Role> role_{Role::kActive};
  std::mutex recovery_mu_;
  BlockAllocStore store_{nullptr};
  uint64_t owner_epoch_ = 0;
  int32_t owner_epoch_zk_version_ = -1;

  using Caller = std::pair<uint32_t, uint64_t>;
  using Wal = BlockAllocWalPb;
  struct Pool {
    std::shared_mutex mu;
    bool rebuilding = false;
    bool recovered = false;
    BlockAllocMetaPb meta;
    uint64_t wal_count = 0;
    uint64_t wal_bytes = 0;
    std::map<Caller, uint64_t> watermarks;
    std::map<std::tuple<Caller, uint64_t, Wal::Op>, Wal> cache;
    uint64_t generation = 1;
    uint64_t incarnation = 1;
    uint64_t applied_vt_seq = 0;
    uint64_t in_progress_vt_seq = 0;
    uint32_t next_batch_index = 0;
    uint64_t next_grant_id = 1;
    std::map<uint64_t, BlockReturnExtent> grants;
    std::set<std::pair<uint32_t, uint64_t>> isolated_processes;
    std::set<uint32_t> committed_retirees;
    LargeBinaryFileAllocatorServer allocator;

    void Clear(const BlockAllocMetaPb& layout);
    void Remember(const Wal& wal);
    void Apply(const Wal& wal, const std::vector<uint64_t>& blocks);
    void Snapshot(uint64_t slot, GetBlockAllocSnapshotPbReply* state) const;
    std::string Checkpoint(uint64_t slot) const;
    bool Restore(uint64_t slot, const std::string& snapshot,
                 const std::vector<std::string>& records);
    void ForgetBlocks(const std::vector<uint64_t>& sorted_blocks);
    void ReleaseBlocks(const std::vector<uint64_t>& sorted_blocks);
  };

  const char* Unavailable(const Pool& pool) const;
  template <class Request, class Reply, class Prepare>
  void Mutate(uint64_t slot, Wal::Op op, const Request& request, Reply& reply,
              Prepare prepare);

  bool IsComputeProcess(leveldb::ProcessIdentity identity) const;

  uint64_t copy_cnt_ = 0;
  virtual uint64_t LoadSlotBlockCount(uint64_t slot);
  ZookeeperClient* zk_client_ = nullptr;
  std::vector<std::vector<std::string>> storage_node_names_for_each_copy_;
  std::vector<Pool> pools_;
  std::set<uint32_t> compute_nodes_;
  const std::atomic<bool>* stopping_ = nullptr;
};

}  // namespace spdk_env
