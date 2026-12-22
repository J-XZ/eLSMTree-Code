#pragma once

#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_app.h"
#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/large_binary_file_manager.h"
#include "leveldb/status.h"
#include "my_signal.h"
#include "spdk/bdev.h"
#include "spdk/elsmtree_copy.h"
#include "xzxz.grpc.pb.h"
#include "xzxz_grpc_client.h"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using grpc_env_client_type = XzxzClient<XzxzServiceTest, 1>;
constexpr int kFileEnvRpcChannelCnt = 18;
using grpc_file_env_client_type =
    XzxzClient<XzxzServiceTest, kFileEnvRpcChannelCnt>;

namespace spdk_env {

struct SlotMemberReplace;

template <typename Request>
inline void SetBlobfsWriter(Request* request, leveldb::ProcessIdentity writer) {
  request->set_writer_node_id(writer.physical_node_id);
  request->set_writer_boot_inc(writer.boot_inc);
}

inline std::optional<leveldb::ProcessIdentity> ReplicaFlushWriter(
    const MakeAndRegisterWritableFilePbArg& request) {
  if (!request.has_writer_node_id() || request.writer_boot_inc() == 0)
    return std::nullopt;
  return leveldb::ProcessIdentity{request.writer_node_id(),
                                  request.writer_boot_inc()};
}

inline void AppendBlobfsReadyChecks(
    const std::map<std::string, int32_t>& checks, std::vector<ZkMultiOp>* ops) {
  for (const auto& [path, version] : checks) {
    ops->push_back({ZkMultiOp::kCheck, path, version, {}});
  }
}

inline ZkMultiOp MakeBlobfsCreateOp(const BlobfsDistributedFileMeta& meta,
                                    std::string_view name,
                                    uint32_t partition_count) {
  const auto encoded = meta.EncodeMeta();
  return {ZkMultiOp::kCreate,
          BlobfsFileZkPath(meta.GetWhichCopy(), name, partition_count), -1,
          std::string(encoded.begin(), encoded.end())};
}

class BlobfsMetaWritebacks {
  using Key = std::pair<uint64_t, std::string>;

 public:
  class ScopedMetaWriteback {
   public:
    ScopedMetaWriteback(BlobfsMetaWritebacks& writebacks, uint64_t copy,
                        std::string_view basename);
    ~ScopedMetaWriteback();
    ScopedMetaWriteback(const ScopedMetaWriteback&) = delete;
    ScopedMetaWriteback& operator=(const ScopedMetaWriteback&) = delete;

   private:
    BlobfsMetaWritebacks& writebacks_;
    Key key_;
  };

  void Drain(uint64_t copy);
  void Wait(uint64_t copy, std::string_view basename);

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  std::map<Key, size_t> inflight_;
};

class BdevBindToOneThread {
 public:
  int core = 0;
  spdk_io_channel* channel = nullptr;
  spdk_bdev_desc* desc = nullptr;

  [[nodiscard]] bool IsInited() const;

  void ReadToRdmaBuffsrAsync(char* buffer, uint64_t len_in_byte,
                             uint64_t offset_in_byte,
                             my_signal::MySignal* signal, char** ans_data,
                             uint64_t* ans_size,
                             std::atomic<bool>* read_failed = nullptr);

  void WriteAlignedFromRdmaBufferAsync(const char* buffer,
                                       uint64_t aligned_len_in_byte,
                                       uint64_t aligned_offset_in_byte,
                                       my_signal::MySignal* signal);

  static void AllocateRdmaBufferSync(uint64_t len_in_byte, char** ans_data,
                                     uint64_t* ans_size);

  static void FreeRdmaBufferSync(const char* buffer);
};

class BdevManagerSet {
 public:
  BdevManagerSet() = default;
  BdevBindToOneThread& BdevAtCore(const std::string& node, uint64_t i);
  BdevBindToOneThread* Find(const std::string& storage_node_name, int core);
  void Add(const std::string& storage_node_name, int core,
           spdk_io_channel* channel, spdk_bdev_desc* desc);

 private:
  std::map<std::string, std::vector<BdevBindToOneThread>> bdevs_;
  uint64_t bdevs_cnt_{0};
};

class DistributedEnvClient {
 public:
  DistributedEnvClient(int which_is_this_copy,
                       const std::vector<std::vector<std::string>>&
                           storage_node_names_for_each_copy,
                       DistributedEnvApp* app_manager);

  ~DistributedEnvClient();

  leveldb::Status CreateFileInGivenCopySync(
      const std::string& file_name, uint64_t which_copy, uint64_t file_size_mb,
      BlobfsDistributedFileMeta& created_meta, uint64_t file_size_bytes,
      bool defer_zk, const leveldb::ProcessIdentity* writer);

  leveldb::Status OpenOrCreateWritableFileSync(
      const std::string& file_name, uint64_t which_copy, uint64_t file_size_mb,
      BlobfsDistributedFileMeta* out, bool create_new,
      const leveldb::ProcessIdentity* writer);

  class FileRpcBudgetGuard {
   public:
    explicit FileRpcBudgetGuard(int budget_sec) : prev_(FileRpcBudgetTls()) {
      FileRpcBudgetTls() = budget_sec;
    }
    ~FileRpcBudgetGuard() { FileRpcBudgetTls() = prev_; }
    FileRpcBudgetGuard(const FileRpcBudgetGuard&) = delete;
    FileRpcBudgetGuard& operator=(const FileRpcBudgetGuard&) = delete;

   private:
    int prev_;
  };

  leveldb::Status DeleteFileInGivenCopySync(const std::string& file_name,
                                            uint64_t which_copy);

  leveldb::Status DeleteFilesInGivenCopySync(
      const std::vector<std::string>& file_names, uint64_t which_copy,
      std::vector<leveldb::Status>* statuses = nullptr);

  leveldb::Status DeleteFilesBatch(const DeleteFilesBatchPbArg& arg,
                                   std::vector<leveldb::Status>* statuses);

  leveldb::Status GetFileMetaSync(uint64_t which_copy,
                                  std::string_view file_name,
                                  BlobfsDistributedFileMeta& file_meta);

  leveldb::Status GetChildrenSync(uint64_t which_copy,
                                  std::vector<std::string>& child_list);

  void WriteToFileAsync(BlobfsDistributedFileMeta& file_meta,
                        uint64_t offset_in_byte, uint64_t size_in_byte,
                        const char* data, my_signal::MySignal* sg);

  void WriteToFileFromDmaBufferAsync(BlobfsDistributedFileMeta& file_meta,
                                     uint64_t offset_in_byte,
                                     uint64_t size_in_byte, const char* data,
                                     my_signal::MySignal* sg);

  leveldb::Status AppendToFileAsync(BlobfsDistributedFileMeta& file_meta,
                                    uint64_t size_in_byte, const char* data,
                                    my_signal::MySignal* sg);

  leveldb::Status AppendFromDmaBufferToFileAsync(
      BlobfsDistributedFileMeta& file_meta, uint64_t size_in_byte,
      const char* data, my_signal::MySignal* sg);

  void ReadFromFileAsync(const BlobfsDistributedFileMeta& file_meta,
                         uint64_t offset_in_byte, uint64_t size_in_byte,
                         char** spdk_dma_buffer, char** ans_data,
                         uint64_t* ans_size, my_signal::MySignal* sg,
                         std::atomic<bool>* read_failed);

  static void FreeDmaBuffer(char*& buffer);

  static char* AllocateDmaBuffer(uint64_t size);

  uint64_t AllocateBlockInCurrentCopySync(int which_copy = -1,
                                          uint64_t* generation = nullptr);

  std::vector<uint64_t> AllocateBlocksInCurrentCopySync(uint64_t num_blocks,
                                                        int which_copy = -1);

  leveldb::Status ReportBlockUsedInCurrentCopy(
      const std::vector<uint64_t>& blocks);

  leveldb::Status ReportBlockUsedInGivenCopy(
      const std::vector<uint64_t>& blocks, uint64_t which_copy);

  leveldb::Status DeleteDeferredBlobSync(const BlobfsDistributedFileMeta& meta);
  static leveldb::Status RegisterComputeBinding(
      ZookeeperClient* zk, leveldb::ProcessIdentity identity,
      const std::string& ip);
  static leveldb::Status PublishFileMetasMulti(
      ZookeeperClient* zk, uint32_t partition_count,
      const std::vector<BlobfsDistributedFileMeta*>& files,
      leveldb::ProcessIdentity identity);
  leveldb::Status PublishFileMetasMultiSync(
      const std::vector<BlobfsDistributedFileMeta*>& files);

  leveldb::Status AuthorizeCommittedRetirement(uint64_t slot, uint32_t node);
  bool ResetSlotAllocatorServer(uint64_t slot);
  void RetireCommittedBlocks(std::vector<uint64_t>& blocks, int which_copy,
                             uint64_t generation);
  std::vector<BlockReturnExtent> GetBlockReturnExtents(
      std::vector<uint64_t> blocks, int which_copy, uint64_t generation);
  void ReturnBlockExtents(std::vector<BlockReturnExtent> extents,
                          int which_copy);
  void SetAllocatorIdentity(leveldb::ProcessIdentity identity);
  leveldb::ProcessIdentity ComputeIdentity() const {
    return allocator_identity_;
  }
  const std::string& ComputeHostNqn() const { return compute_hostnqn_; }
  leveldb::Status VerifyComputeBinding(uint32_t node_id, uint64_t boot_inc,
                                       const std::string& ip) const;
  leveldb::Status FenceComputeInstance(uint32_t node_id, uint64_t boot_inc);
  leveldb::Status DrainDeadComputeFromStorage(uint32_t node_id,
                                              uint64_t boot_inc,
                                              const std::string& compute_ip,
                                              const std::string& hostnqn);
  leveldb::ProcessIdentity AllocatorIdentity() const {
    return allocator_identity_;
  }

  void ReadFromBlockAsync(uint64_t which_copy,
                          const std::vector<uint64_t>& block_list,
                          const std::vector<uint64_t>& size_in_byte_list,
                          char* spdk_dma_buffer, my_signal::MySignal* sg);

  void WriteToCurrentCopyFromDmaBufferBlockAsync(uint64_t block,
                                                 uint64_t size_in_byte,
                                                 const char* dma_buffer,
                                                 my_signal::MySignal* sg,
                                                 int which_copy = -1);

  void WriteToCurrentCopyFromDmaBufferBlockAsync(
      const std::vector<uint64_t>& block_list,
      const std::vector<uint64_t>& size_in_byte_list, const char* dma_buffer,
      my_signal::MySignal* sg, int which_copy = -1);

  [[nodiscard]] uint64_t GetWhichCopy() const;
  void SetWhichCopy(uint64_t which_copy);
  bool VerifySlotAllocatorContinuous(uint64_t slot, uint64_t* out_generation);
  void FailSlotIoWithoutDetach(uint64_t slot, bool wait_nvme = true);
  void FailSlotIoOnFileEnv(uint64_t slot);
  void AbortFileEnvRetries(bool abort);
  void AbortIoToStorageIp(const std::string& old_ip);
  void AbortCompactionXzdkIo();
  bool RebindDeadStorageSlot(uint64_t slot,
                             const std::vector<SlotMemberReplace>& members);
  bool CallFileEnvAddReplica(uint64_t slot,
                             const std::vector<SlotMemberReplace>& members,
                             const std::atomic<bool>* abort_flag = nullptr);
  void ReloadSlotAllocator(uint64_t slot);
  uint64_t GetStorageSlotGeneration(uint64_t slot);
  uint64_t GetAllocatorGeneration(uint64_t slot);
  void StopReturningBlocks();
  uint64_t GetPoolIncarnation(int which_copy = -1) const;
  leveldb::Status ReleaseGcVersionBlocks(uint64_t slot,
                                         uint64_t pool_incarnation,
                                         uint64_t vt_seq,
                                         const std::vector<uint64_t>& blocks,
                                         uint32_t batch_index = 0,
                                         bool is_final_batch = true);
  spdk_env::ZookeeperClient* GetZookeeperClient() const { return zk_client_; }
  leveldb::Status IsolateDeadProcessGrants(uint64_t slot,
                                           uint64_t pool_incarnation,
                                           leveldb::ProcessIdentity dead,
                                           std::vector<uint64_t>* candidates);
  leveldb::Status ReclaimDeadProcessBlocks(uint64_t slot,
                                           uint64_t pool_incarnation,
                                           leveldb::ProcessIdentity dead,
                                           const std::vector<uint64_t>& unused);

  uint64_t GetDataBlockCount(int which_copy = -1) const;

  leveldb::Status PutFileMeta(BlobfsDistributedFileMeta& file_meta);

  void CheckBlockMeta(uint64_t which_copy, uint64_t block,
                      std::string*& storage_node_name, uint64_t& lba_offset);

  void CopyDataBlocksAsync(uint64_t which_copy,
                           const std::string& destination_storage_node,
                           uint32_t source_storage_node_id,
                           const std::vector<elsmtree_copy_range>& ranges,
                           my_signal::MySignal* signal);

 private:
  friend class LargeBinaryFileAllocatorClient;

  struct FileDeleteHint {
    std::string storage_node_name;
    uint64_t file_size = 0;
    int32_t zk_version = -1;
  };

  class FileDeleteHintCache {
   public:
    void Put(uint64_t copy, std::string_view file_name,
             const BlobfsDistributedFileMeta& meta);
    bool Take(uint64_t copy, std::string_view file_name, FileDeleteHint* out);
    void ClearSlot(uint64_t copy);
    void Erase(uint64_t copy, std::string_view file_name);

   private:
    using Key = std::pair<uint64_t, std::string>;
    static constexpr size_t kDeleteHintShards = 16;
    static constexpr size_t kMaxHintsPerShard = 4096;

    struct Shard {
      std::mutex mu;
      std::map<Key, FileDeleteHint> map;
    };

    Shard& ForKey(uint64_t copy, std::string_view basename);

    std::array<Shard, kDeleteHintShards> shards_;
  };

  void FillDeleteArg_(const std::string& basename, uint64_t which_copy,
                      DeleteFilePbArg* arg);
  leveldb::Status DeleteFileInGivenCopySyncWithArg(const DeleteFilePbArg& arg,
                                                   uint32_t partition);

  bool RebindStorageMember_(uint64_t slot, const SlotMemberReplace& member,
                            const std::string& attached_ip);

  void SetForegroundSpdkIoCores(const std::vector<int>& cores);
  void SetReplicaSpdkIoCores(const std::vector<int>& cores);
  int GetRandomNvmfCore_();
  int GetReplicaSpdkCore_();
  void ValidateSpdkIoCores_(const char* name,
                            const std::vector<int>& cores) const;

  BdevBindToOneThread& BdevForFile_(const BlobfsDistributedFileMeta& file_meta);

  template <auto Write>
  leveldb::Status AppendAsync_(BlobfsDistributedFileMeta& file_meta,
                               uint64_t size_in_byte, const char* data,
                               my_signal::MySignal* sg);

  leveldb::Status PrepareAppend_(BlobfsDistributedFileMeta& file_meta,
                                 uint64_t size_in_byte);
  leveldb::Status AddSizeToFileSync_(BlobfsDistributedFileMeta& file_meta,
                                     uint64_t more_size_in_byte);

  explicit DistributedEnvClient(ZkChildrenWatch& watch);
  std::shared_ptr<grpc_env_client_type> BlockAllocClient(bool refresh);
  void BeginBlockRequest(uint64_t slot, uint64_t incarnation,
                         BlockAllocRequestMetaPb* meta);
  void ConfirmBlockRequest(uint64_t slot, uint64_t incarnation, uint64_t id);

  template <class Request, class Reply, class Attempt>
  leveldb::Status RetryBlockAllocRpc(Request& arg, Reply& reply,
                                     Attempt attempt) {
    using namespace std::chrono;
    uint64_t slot = 0, incarnation = 0;
    BlockAllocRequestMetaPb* meta = nullptr;
    if constexpr (requires { arg.mutable_req_meta(); }) {
      if constexpr (requires { arg.which_copy(); })
        slot = arg.which_copy();
      else
        slot = arg.slot();
      if constexpr (requires { arg.expected_incarnation(); })
        incarnation = arg.expected_incarnation();
      else
        incarnation = arg.pool_incarnation();
      if constexpr (requires { arg.query_generation_only(); }) {
        if (!arg.query_generation_only()) meta = arg.mutable_req_meta();
      } else
        meta = arg.mutable_req_meta();
      if (meta && !meta->client_req_id())
        BeginBlockRequest(slot, incarnation, meta);
    }
    const auto end = steady_clock::now() + seconds(60);
    auto delay = milliseconds(50);
    bool refresh = false;
    while (steady_clock::now() < end) {
      reply.Clear();
      auto status = attempt(refresh, end);
      if (status.ok() && reply.status() != kBlockAllocNotActiveStatus &&
          reply.status() != kBlockAllocRecoveringStatus) {
        if (meta) ConfirmBlockRequest(slot, incarnation, meta->client_req_id());
        return reply.status().empty()
                   ? leveldb::Status::OK()
                   : leveldb::Status::Aborted(reply.status());
      }
      if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT ||
          status.error_code() == grpc::StatusCode::ABORTED ||
          status.error_code() == grpc::StatusCode::UNIMPLEMENTED ||
          status.error_code() == grpc::StatusCode::PERMISSION_DENIED ||
          status.error_code() == grpc::StatusCode::UNAUTHENTICATED ||
          status.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
        if (meta) ConfirmBlockRequest(slot, incarnation, meta->client_req_id());
        return leveldb::Status::Aborted(status.error_message());
      }
      refresh = true;
      std::this_thread::sleep_until(std::min(end, steady_clock::now() + delay));
      delay = std::min(delay * 2, milliseconds(200));
    }
    return leveldb::Status::IOError("allocator failover deadline exceeded");
  }

  template <class Request, class Reply, class Method>
  leveldb::Status CallBlockAllocRpc(Method method, Request& arg, Reply& reply) {
    return RetryBlockAllocRpc(arg, reply, [&](bool refresh, auto end) {
      using namespace std::chrono;
      auto client = BlockAllocClient(refresh);
      auto now = steady_clock::now();
      if (!client || now >= end)
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "no active");
      grpc::ClientContext context;
      context.set_deadline(system_clock::now() +
                           (std::min(end, now + seconds(10)) - now));
      return (client->GetNextStub<1>()->*method)(&context, arg, &reply);
    });
  }

  struct ProxyRoute {
    uint32_t node_id = 0;
    std::shared_ptr<grpc_file_env_client_type> client;
  };

  struct ProxyRouteSnapshot {
    std::vector<ProxyRoute> partitions;
    std::map<uint32_t, ProxyRoute> live;
  };

  void LoadProxyLayout_();
  int32_t ResolveActualPartition_(BlobfsDistributedFileMeta& file_meta) const;
  void WatchProxyMembers_();
  bool RefreshProxyRoutes_(std::chrono::steady_clock::time_point deadline);
  void RequestProxyRouteRefresh_(
      const ProxyRouteSnapshot* observed,
      std::chrono::steady_clock::time_point deadline);
  template <typename Arg, typename Reply>
  auto CallFileRpcSync_(const char* op, uint32_t partition,
                        grpc::Status (XzxzServiceTest::Stub::*rpc)(
                            grpc::ClientContext*, const Arg&, Reply*),
                        const Arg& arg, std::string_view metadata_key = {},
                        const std::string& metadata = {});

  static int& FileRpcBudgetTls() {
    thread_local int budget_sec = 0;
    return budget_sec;
  }

  uint64_t copy_cnt_ = 0;
  std::atomic<uint64_t> this_copy_{0};

  spdk_env::ZookeeperClient* zk_client_;
  BlobfsMetaWritebacks meta_writebacks_;
  FileDeleteHintCache delete_hints_;

  std::vector<int> nvmf_host_core_list_;
  std::vector<int> foreground_spdk_io_cores_;
  std::vector<int> replica_spdk_io_cores_;
  std::atomic<uint64_t> which_core_ = 0;
  std::atomic<uint64_t> which_flush_core_ = 0;
  std::atomic<uint64_t> which_replica_core_ = 0;
  int replica_copy_max_inflight_ = 16;
  std::mutex replica_copy_inflight_mu_;
  std::condition_variable replica_copy_inflight_cv_;
  int replica_copy_inflight_ = 0;

  std::vector<std::vector<std::string>> storage_node_names_for_each_copy_;
  std::vector<BdevManagerSet> bdevs_for_each_copy_;
  std::mutex storage_rebind_mu_;
  std::map<std::string, std::string> pending_storage_ips_;

  std::mutex block_router_mu_;
  std::shared_ptr<grpc_env_client_type> block_client_;
  std::string block_address_;
  struct RequestWindow {
    uint64_t last = 0;
    std::set<uint64_t> pending;
  };
  std::map<std::pair<uint64_t, uint64_t>, RequestWindow> block_requests_;
  std::mutex allocator_init_mu_;
  bool allocator_slots_initialized_ = false;
  friend struct DeferredFileCommitTestPeer;
  leveldb::Status UpdatePublishedMeta_(const std::string& fence,
                                       const std::string& path,
                                       BlobfsDistributedFileMeta& file_meta);
  friend struct BlockAllocatorGenerationTestPeer;
  static leveldb::Status FenceComputeBinding_(ZookeeperClient* zk,
                                              uint32_t node_id,
                                              uint64_t boot_inc,
                                              const std::string& ip);
  leveldb::Status ReconcileDeadComputeObjects_(uint32_t node_id,
                                               uint64_t boot_inc);
  BlobfsLayout blobfs_layout_;
  ZkChildrenWatch& members_watch_;
  std::shared_ptr<const ProxyRouteSnapshot> proxy_routes_;
  std::vector<std::shared_ptr<const ProxyRouteSnapshot>> previous_proxy_routes_;
  std::atomic<const ProxyRouteSnapshot*> current_proxy_routes_{nullptr};
  std::map<uint32_t, std::string> proxy_ips_;
  std::map<uint32_t, std::string> initial_member_entries_;
  std::map<uint32_t, std::shared_ptr<grpc_file_env_client_type>>
      file_clients_by_node_;
  std::condition_variable routes_refresh_cv_;
  bool routes_refresh_pending_ = false;
  std::chrono::steady_clock::time_point last_route_refresh_{};
  std::atomic<bool> stop_members_watch_{false};
  std::atomic<bool> file_rpc_abort_{false};
  std::thread members_watch_thread_;

  leveldb::ProcessIdentity allocator_identity_;
  const std::string compute_hostnqn_;
  const std::string compute_fence_path_;
  std::vector<LargeBinaryFileAllocatorClient>
      large_binary_file_allocator_client_for_each_copy_;
};

}  // namespace spdk_env
