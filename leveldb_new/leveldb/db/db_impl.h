// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_DB_DB_IMPL_H_
#define STORAGE_LEVELDB_DB_DB_IMPL_H_

#define REPLICA_MEM

#include "db/dbformat.h"
#include "db/reshard_plan.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/test_defines.h"
#include "db/mem_replica_gc.h"
#include "db/replica_placement.h"
#include "db/snapshot.h"
#include "db/version_block_gc.h"
#include "db/version_set.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/zookeeper_client.h"
#include "distributed_env_util/xz_rpc.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "my_signal.h"
#include "port/thread_annotations.h"
#include "util/coding.h"
#include "util/mutexlock.h"
#include <gsl/assert>
#include "table/block_builder.h"
#include "table/format.h"
#include "table/two_level_iterator.h"
#include "thread_pool.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xzxz_grpc_server.h"
#include "db/version_edit.h"
#include "db/version_edit_outbox.h"
#include "db/version_edit_stream.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <array>
#include <boost/lockfree/queue.hpp>
#include <condition_variable>
#include <functional>
#include <chrono>
#include <cstdint>
#include <deque>
#include <future>
#include <grpcpp/alarm.h>
#include <memory>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <tuple>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#define ENABLE_COPY
#include "db/cluster_join.h"
#include "db/compaction_authority.h"
#include "db/compaction_ledger.h"
#include "db/compaction_schedule.h"
#include "db/credit_policy.h"
#include "db/membership.h"

#ifdef GET_DETAIL_LEVEL_HIT_STAT
extern thread_local std::stringstream s_debug;
#endif

namespace leveldb {

#ifdef USE_OPT_NVMF_COMPACTION
struct XzdkBlockWriter;
struct XzdkOutputBlockSlab;
#endif

constexpr static int kHighParallelWorkerCnt = 1;
constexpr static int kHighParallelChannelCnt = 18;
constexpr static int kLowParallelWorkerCnt = 1;
constexpr static int kLowParallelChannelCnt = 1;

class GrpcClientCache {
 public:
  GrpcClientCache()
      : high_cache_(
            new std::map<std::string,
                         std::shared_ptr<XzxzClient<
                             XzxzServiceTest, kHighParallelChannelCnt>>>()),
        low_cache_(
            new std::map<std::string,
                         std::shared_ptr<XzxzClient<
                             XzxzServiceTest, kLowParallelChannelCnt>>>()) {}
  auto GetClientHighParallel(const std::string& address)
      -> std::shared_ptr<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>> {
    std::lock_guard<std::mutex> lg{m_};
    auto it = high_cache_->find(address);
    if (it == high_cache_->end()) {
      (*high_cache_)[address] = std::make_shared<
          XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>>(
          address, kHighParallelWorkerCnt, std::vector<int>{},
          "grpc_db_rcl2cl");
    }
    return (*high_cache_)[address];
  }
  auto GetClientLowParallel(const std::string& address)
      -> std::shared_ptr<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>> {
    std::lock_guard<std::mutex> lg{m_};
    auto it = low_cache_->find(address);
    if (it == low_cache_->end()) {
      (*low_cache_)[address] =
          std::make_shared<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>>(
              address, kLowParallelWorkerCnt, std::vector<int>{},
              "grpc_db_rcl2cl");
    }
    return (*low_cache_)[address];
  }
  auto ReconnectClientHighParallel(const std::string& address)
      -> std::shared_ptr<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>> {
    std::lock_guard<std::mutex> lg{m_};
    if (auto it = high_cache_->find(address); it != high_cache_->end()) {
      retired_high_.push_back(std::move(it->second));
    }
    auto fresh =
        std::make_shared<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>>(
            address, kHighParallelWorkerCnt, std::vector<int>{},
            "grpc_db_rcl2cl");
    (*high_cache_)[address] = fresh;
    return fresh;
  }
  auto ReconnectClientLowParallel(const std::string& address)
      -> std::shared_ptr<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>> {
    std::lock_guard<std::mutex> lg{m_};
    if (auto it = low_cache_->find(address); it != low_cache_->end()) {
      retired_low_.push_back(std::move(it->second));
    }
    auto fresh =
        std::make_shared<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>>(
            address, kLowParallelWorkerCnt, std::vector<int>{},
            "grpc_db_rcl2cl");
    (*low_cache_)[address] = fresh;
    return fresh;
  }

  ~GrpcClientCache() = default;

 private:
  std::mutex m_;
  std::map<
      std::string,
      std::shared_ptr<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>>>*
      high_cache_;
  std::map<
      std::string,
      std::shared_ptr<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>>>*
      low_cache_;
  std::vector<
      std::shared_ptr<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>>>
      retired_high_;
  std::vector<
      std::shared_ptr<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>>>
      retired_low_;
};

using high_parallel_client_type =
    XzxzClient<XzxzServiceTest, leveldb::kHighParallelChannelCnt>;

using PrepareReplicaSstBatchCall =
    decltype(&XzxzServiceTest::Stub::PrepareAsyncPrepareReplicaSstBatch);

}  // namespace leveldb

template <>
template <>
std::unique_ptr<AsyncClientCallBaseWithType<PrepareReplicaSstBatchReply>>
leveldb::high_parallel_client_type::CallAsync<
    PrepareReplicaSstBatchArg, PrepareReplicaSstBatchReply,
    leveldb::PrepareReplicaSstBatchCall>(
    leveldb::PrepareReplicaSstBatchCall method,
    const PrepareReplicaSstBatchArg& request, void (*callback)(void*),
    void* callback_arg, XzGrpcAttemptOptions options);

namespace leveldb {
class ReplicaSlotOwner;
class ReplicaMemHarvestMerger;

struct SubcompactionBloomChunk {
  uint32_t block_begin = 0;
  uint32_t block_end = 0;
  std::shared_ptr<const L0BloomBitmap> bitmap;

  size_t WireBytesUpperBound() const {
    return bitmap->WireBytesUpperBound() + 16;
  }
};

class SubCompactionRet {
 public:
  std::vector<std::vector<BlockHandle>> output_data_blocks;
  std::vector<std::pair<std::string, std::string>> min_max_internal_key;
  std::vector<SubcompactionBloomChunk> rewritten_bloom_chunks;
  std::vector<spdk_env::BlockReturnExtent> allocated_extents;
  bool ok = true;
  bool aborted = false;
};

class SubCompactionMeta {
 public:
  int storage_slot = 0;
  SubCompactionMeta() = default;
  explicit SubCompactionMeta(int level)
      : input_level(level), output_level(level + 1) {}

  std::vector<std::vector<DataBlockMetaLight>> data_blocks;
  std::string min_internal_key_include;
  std::string max_internal_key_not_include;
  std::vector<std::string> reuse_gap_starts;
  int input_level = 0;
  int output_level = 1;
  bool preserve_tombstones = false;
};

void SubCompactionMeta2DoSubCompactionArg(
    const SubCompactionMeta& sub_compaction_meta, DoSubCompactionArg* arg);
void DoSubCompactionArg2SubCompactionMeta(
    const DoSubCompactionArg& arg, SubCompactionMeta* sub_compaction_meta);

// One L0 group to a remote dest can exceed gRPC's 4MiB default. Split so
// each RPC stays under this cap; a single oversized task is still sent alone.
inline constexpr int kDoSubCompactionGroupMaxBytes = 2 * 1024 * 1024;

struct SubcompactionGroupBatch {
  int task_begin = 0;
  int task_count = 0;
  DoSubCompactionGroupArg arg;
};

void FillSubcompactionGroupBatches(const std::vector<SubCompactionMeta>& tasks,
                                   uint64_t min_seq, int task_begin,
                                   int task_count, int max_bytes,
                                   std::vector<SubcompactionGroupBatch>* out);
Status RetryMissingSubcompactions(
    std::vector<char>* slot_filled, std::vector<SubCompactionRet>* ordered_rets,
    const std::function<Status(int, SubCompactionRet*)>& retry);

inline void SubCompactionRet2DoSubCompactionReply(const SubCompactionRet& ret,
                                                  DoSubCompactionReply* reply) {
  reply->set_failed(!ret.ok);
  for (const auto& extent : ret.allocated_extents) {
    spdk_env::EncodeBlockReturnExtent(extent, reply->add_allocated_extents());
  }
  for (const auto& i : ret.output_data_blocks) {
    auto* out_list = reply->add_block_handle_list_list();
    for (const auto& j : i) {
      auto* out = out_list->add_block_handle_list();
      out->set_offset(j.offset());
      out->set_size(j.size());
    }
  }
  for (const auto& i : ret.min_max_internal_key) {
    auto* out = reply->add_min_max_internal_key_list();
    out->set_left_bound(i.first);
    out->set_right_bound(i.second);
  }
  size_t budget = kMaxWireL0BloomBytesPerEdit;
  for (const auto& chunk : ret.rewritten_bloom_chunks) {
    const size_t charge = chunk.WireBytesUpperBound();
    if (charge > budget) break;
    auto* out = reply->add_rewritten_bloom_chunks();
    if (!chunk.bitmap->ToPb(out->mutable_bitmap())) {
      reply->mutable_rewritten_bloom_chunks()->RemoveLast();
      continue;
    }
    out->set_block_begin(chunk.block_begin);
    out->set_block_end(chunk.block_end);
    budget -= charge;
  }
}

inline void DoSubCompactionReply2SubCompactionRet(
    const DoSubCompactionReply& reply, SubCompactionRet& ret) {
  ret.ok = !reply.failed();
  ret.allocated_extents.reserve(reply.allocated_extents_size());
  for (const auto& extent : reply.allocated_extents()) {
    ret.allocated_extents.push_back(spdk_env::DecodeBlockReturnExtent(extent));
  }
  ret.output_data_blocks.reserve(reply.block_handle_list_list_size());
  for (const auto& i : reply.block_handle_list_list()) {
    std::vector<BlockHandle> out;
    out.reserve(i.block_handle_list_size());
    for (const auto& j : i.block_handle_list()) {
      out.emplace_back();
      out.back().set_offset(j.offset());
      out.back().set_size(j.size());
    }
    ret.output_data_blocks.emplace_back(std::move(out));
  }
  for (const auto& i : reply.min_max_internal_key_list()) {
    ret.min_max_internal_key.emplace_back(i.left_bound(), i.right_bound());
  }
  size_t budget = kMaxWireL0BloomBytesPerEdit;
  uint32_t previous_end = 0;
  for (const auto& chunk : reply.rewritten_bloom_chunks()) {
    const size_t size = chunk.ByteSizeLong();
    const size_t charge = 1 + VarintLength(size) + size;
    if (charge > budget) break;
    budget -= charge;
    if (chunk.block_begin() < previous_end ||
        chunk.block_begin() >= chunk.block_end() ||
        chunk.block_end() > reply.block_handle_list_list_size()) {
      continue;
    }
    if (auto bitmap = L0BloomBitmap::FromPb(chunk.bitmap())) {
      ret.rewritten_bloom_chunks.push_back(
          {chunk.block_begin(), chunk.block_end(), std::move(bitmap)});
      previous_end = chunk.block_end();
    }
  }
}

class ReplicaHaFailoverScale {
 public:
  struct Sample {
    uint64_t pending_sync_files;
    uint64_t flush_files;

    uint64_t total() const { return pending_sync_files + flush_files; }
  };

  void RecordFlush(uint64_t file_count) {
    ha_flush_files_since_last_sync_.fetch_add(file_count,
                                              std::memory_order_relaxed);
  }

  void SetStagedCompactionFiles(uint64_t new_files) {
    ha_pending_compaction_sync_files_.store(new_files,
                                            std::memory_order_relaxed);
  }

  void Reset() {
    SetStagedCompactionFiles(0);
    ha_flush_files_since_last_sync_.store(0, std::memory_order_relaxed);
  }

  Sample Read() const {
    return {ha_pending_compaction_sync_files_.load(std::memory_order_relaxed),
            ha_flush_files_since_last_sync_.load(std::memory_order_relaxed)};
  }

 private:
  std::atomic<uint64_t> ha_pending_compaction_sync_files_{0};
  std::atomic<uint64_t> ha_flush_files_since_last_sync_{0};
};

class DBImpl;

struct CompactMemTableCallbackArg;

enum class MainReply { kAccepted, kRejected, kWaitMain };

inline MainReply ClassifyMainReply(bool delivered, std::string_view status) {
  if (!delivered || status.starts_with("IO error: outcome-unknown") ||
      status.starts_with("outcome-unknown")) {
    return MainReply::kWaitMain;
  }
  return status.empty() ? MainReply::kAccepted : MainReply::kRejected;
}

struct DbCompactionState;

struct CompactionCallBackArg {
  Compaction* c{};
  DbCompactionState* cs{};
  std::atomic<int>* background_compaction_scheduled_cnt = nullptr;
  BgWorkKind admitted_kind = BgWorkKind::kCompaction;
};

struct PendingEditControlCompletion {
  void Complete(const Status& result) {
    std::lock_guard<std::mutex> lock(mutex);
    if (completed) return;
    status = result;
    completed = true;
    cv.notify_all();
  }

  Status Wait() {
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait(lock, [this] { return completed; });
    return status;
  }

  Status WaitForEditDrain(std::chrono::seconds timeout) {
    std::unique_lock<std::mutex> lock(mutex);
    if (!cv.wait_for(lock, timeout, [this] { return completed; })) {
      return Status::IOError("pending edit drain timed out");
    }
    return status;
  }

  void Cancel(const Status& result) {
    cancelled.store(true, std::memory_order_release);
    Complete(result);
  }

  std::atomic<bool> cancelled{false};

 private:
  std::mutex mutex;
  std::condition_variable cv;
  Status status;
  bool completed = false;
};

using ReplicaGcHolds = std::vector<
    std::pair<std::shared_ptr<VersionBlockGcSlot>, std::vector<std::string>>>;

struct CopySyncWait {
  bool CompleteSlot(int slot, uint64_t epoch, bool slot_failed) {
    const auto it = pending_slots.find(slot);
    if (it == pending_slots.end() || it->second != epoch) return false;
    pending_slots.erase(it);
    failed |= slot_failed;
    return true;
  }

  std::map<int, uint64_t> pending_slots;
  Version* version = nullptr;
  ReplicaGcHolds gc_holds;
  bool skip_pipeline = false;
  my_signal::MySignal* extra_done = nullptr;
  bool failed = false;
};

class DeferredDbRpc {
 public:
  DeferredDbRpc(XzGrpcDeferredCompletion completion,
                std::function<void(const Status&)> reply)
      : completion_(std::move(completion)), reply_(std::move(reply)) {}

  void Complete(const Status& status) {
    if (completed_.exchange(true)) return;
    reply_(status);
    completion_();
  }

 private:
  std::atomic<bool> completed_{false};
  XzGrpcDeferredCompletion completion_;
  std::function<void(const Status&)> reply_;
};

class DeferredDbWaiters {
 public:
  using Deadline = std::chrono::steady_clock::time_point;
  using Completion = std::function<void(const Status&)>;
  using Ready = std::vector<std::pair<Completion, Status>>;

  struct Waiter {
    std::function<std::optional<Status>()> poll_locked;
    Completion complete;
    Deadline deadline = Deadline::max();
    bool external = false;
    std::function<Status()> timeout_locked;

    std::optional<Status> PollLocked(const Status& terminal, bool closing,
                                     Deadline now) const;
  };

  bool empty() const { return waiters_.empty(); }
  void Park(Waiter waiter) { waiters_.push_back(std::move(waiter)); }
  Deadline TakeReady(const Status& terminal, Ready* ready,
                     bool closing = false);

 private:
  std::vector<Waiter> waiters_;
};

template <typename Handler>
class FailComputeControlHandler : public Handler {
 public:
  using Handler::Handler;
  static constexpr bool UsesDedicatedReadCq() { return true; }
};

class FailComputeWorker {
 public:
  bool Submit(std::function<void(bool)> work);
  void Close();

 private:
  void Run();

  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::function<void(bool)>> queue_;
  bool closing_ = false;
  std::thread worker_;
};

class FollowerEditProgress {
 public:
  explicit FollowerEditProgress(uint64_t watermark = 0)
      : next_edit_id_to_send_(watermark + 1), acked_watermark_(watermark) {}

  uint64_t next_edit_id_to_send() const { return next_edit_id_to_send_; }
  uint64_t acked_watermark() const { return acked_watermark_; }

  bool CanSend(uint64_t published, bool live) const {
    return live && !in_flight_ && next_edit_id_to_send_ <= published;
  }

  bool WindowFull(uint64_t next, uint64_t window) const {
    return next > acked_watermark_ && next - acked_watermark_ > window;
  }

  void Start() {
    assert(!in_flight_);
    in_flight_ = next_edit_id_to_send_;
  }

  // A storage snapshot can cover the outstanding RPC before it completes.
  bool Finish() {
    const bool current = in_flight_ == next_edit_id_to_send_;
    in_flight_ = 0;
    return current;
  }

  void Ack(uint64_t applied, uint64_t accepted) {
    const uint64_t target = next_edit_id_to_send_;
    acked_watermark_ = std::max(acked_watermark_, applied);
    if (applied >= target || accepted < target) {
      next_edit_id_to_send_ = applied + 1;
    }
  }

 private:
  uint64_t next_edit_id_to_send_;
  uint64_t acked_watermark_;
  uint64_t in_flight_ = 0;
};

struct RemoteCompactionCommit {
  uint64_t job_id;
  uint64_t attempt;
  uint64_t epoch;
  uint64_t membership_epoch;
  int storage_slot;
};

struct SourceTableFlush {
  SourceTableKey key;
  int source_index = 0;
  uint64_t config_epoch = 0;
  bool source_acked = false;
};

struct LazyAppendLogArg {
  VersionEdit* edit = nullptr;
  CompactMemTableCallbackArg* compact_mem_table_callback_arg = nullptr;
  CompactionCallBackArg* compaction_callback_arg = nullptr;
  my_signal::MySignal* signal = nullptr;
  Status* apply_status = nullptr;
  bool compaction_install = false;
  // P1-04: set when this edit belongs to the ordered stream (followers);
  // the bg consumer gates application through ordered_stream_.
  bool has_ordered = false;
  // P3: the payload already lives in *edit*; only the id is needed by the
  // bg gate and watermark bookkeeping.
  uint64_t ordered_edit_id = 0;
  std::vector<std::pair<uint32_t, uint64_t>> wal_retention_targets;
  uint64_t storage_failover_epoch = 0;
  uint64_t storage_freeze_transition_id = 0;
  std::shared_ptr<PendingEditControlCompletion> control_completion;
  std::optional<RemoteCompactionCommit> remote_commit;
  StagingHandle gc_staging;
  std::shared_ptr<VersionBlockGcSlot> gc_slot;
  uint64_t max_installed_sequence = 0;
  bool compute_recovery_install = false;
  uint64_t flush_source_boot_inc = 0;
  uint64_t acked_mem_seq = 0;
  std::optional<SourceTableFlush> recovery_flush;
  std::function<void(const Status&)> apply_completion;
};

class WriteFirstSharedLock;

constexpr uint64_t kInitialRouteGeneration = 0;

enum class ShardAdmission { kOpen, kSealing };

ShardRoutingDelta PointRejectionDelta(const ShardRoutingDelta& shard,
                                      uint32_t node, uint64_t generation,
                                      uint64_t target_epoch);
Status AdmitShardPoint(const ShardRoutingDelta* shard, uint64_t epoch,
                       const Slice& key);
std::optional<Status> AdmitShardRange(ShardAdmission state,
                                      const ShardRoutingDelta* shard,
                                      uint64_t epoch,
                                      const RegisterIteratorArg& request);
std::optional<Status> WaitForShardOpen(ShardAdmission state);
Iterator* NewVisibleMemTableIterator(Iterator* iter, SequenceNumber ceiling);

struct WalRetentionPin {
  uint64_t target_epoch;
  uint64_t storage_failover_epoch;
  uint64_t storage_freeze_transition_id;
  bool operator==(const WalRetentionPin&) const = default;
};

using WalRetentionByOwner = std::map<uint32_t, WalRetentionPin>;
Status PinWalRetention(
    WalRetentionByOwner& pins,
    const std::vector<std::pair<uint32_t, uint64_t>>& targets,
    uint64_t storage_epoch, uint64_t transition);
bool ReleaseWalRetention(WalRetentionByOwner& pins, uint32_t owner,
                         const WalRetentionPin& expected);
bool AllocateShardEpoch(uint64_t current, uint64_t* last_allocated,
                        uint64_t* target);

std::optional<Status> ReadMainAuthority(const MainAuthorityRecord& authority,
                                        bool frozen,
                                        const GetMainAuthorityArg& request,
                                        GetMainAuthorityReply* reply);

struct ActiveRangeMap {
  using Entry = ShardRouteEntry;
  uint64_t generation = kInitialRouteGeneration;
  uint64_t previous_generation_ceiling = 0;
  std::vector<Entry> entries;
  uint64_t routing_commit_version = 0;
  uint64_t membership_epoch = 0;

  const Entry* FindNode(uint32_t node_id) const;
  bool HasValidRanges() const;
  void BuildHandoffSources(const std::vector<Entry>& previous, size_t first = 0,
                           size_t last = SIZE_MAX,
                           std::optional<uint32_t> removed = std::nullopt);
  bool FinishShard(uint32_t node, uint64_t epoch);
  Status RestoreCheckpoint(const RoutingCheckpoint& checkpoint);
  bool Reconcile(const RoutingTable& table);
  void ApplyWindow(const ActiveRangeMap& delta,
                   std::optional<uint32_t> removed);
  RoutingTable ToProto() const;
  std::optional<Status> WaitForDeadNode(
      const GetRoutingTableArg& request) const;
  ActiveRangeMap BuildAfterNodeRemoval(uint32_t dead_node_id,
                                       uint64_t new_generation,
                                       uint64_t new_ceiling) const;
};

class RoutingCache {
 public:
  std::shared_ptr<const ActiveRangeMap> Load() const;
  void Store(std::shared_ptr<const ActiveRangeMap> map);
  struct WaitState {
    const MainAuthorityRecord& authority;
    const std::atomic<bool>& waiting;
    const std::atomic<bool>& frozen;
    const std::shared_ptr<const RoutingCheckpointTracker>& checkpoint;
    std::function<bool(uint32_t, uint64_t)> live;
  };
  DeferredDbWaiters::Waiter RoutingTableWaiter(
      const GetRoutingTableArg& request, GetRoutingTableReply* reply,
      XzGrpcDeferredCompletion completion, DeferredDbWaiters::Deadline deadline,
      WaitState state) const;

 private:
  inline static std::atomic<uint64_t> next_id_{0};
  const uint64_t id_ = ++next_id_;
  std::atomic<uint64_t> local_revision_{0};
  std::shared_ptr<const ActiveRangeMap> map_;
};

using PublishRecords = std::map<uint64_t, WindowPublishRecordPb>;

template <class Request>
void PrunePublishRecords(PublishRecords& records, const Request& request) {
  records.erase(records.begin(),
                records.upper_bound(request.checkpoint_covered_prefix()));
  for (auto id : request.checkpoint_covered_windows()) records.erase(id);
}

Status RetainPublishRecord(PublishRecords& records,
                           const PublishWriterGenerationArg& request,
                           uint32_t owner, uint64_t boot);

enum class ReshardWindowOutcome {
  kCompleted,
  kCancelled,
  kNeedReplan,
  kFailedRecoverable,
  kFailedCommittedPending
};

struct ReshardWindowResult {
  ReshardWindowOutcome outcome = ReshardWindowOutcome::kFailedRecoverable;
  uint64_t window_id = 0;
  Status status;
};

struct ReshardPlannerState {
  struct Round {
    std::shared_ptr<const ActiveRangeMap> map;
    reshard::Pools pools;
  };
  reshard::Accumulator samples;
  std::deque<Round> rounds;
  std::atomic<bool> settling_takeover{false};
  std::atomic<bool> dag_abort_flag{false};
  bool dag_invalidated = false;
  bool reset_streak_requested = false;

  bool Report(const RoutingCache& cache, const ReportClientSamplesArg& request);
  void Invalidate() {
    dag_invalidated = true;
    reset_streak_requested = false;
    dag_abort_flag.store(true, std::memory_order_release);
  }
  void AbortPendingIfRequested(reshard::DagScheduler& scheduler) const {
    if (dag_abort_flag.load(std::memory_order_acquire))
      scheduler.AbortPending();
  }
  void Clear() {
    rounds.clear();
    samples.Reset();
  }
  void Reset() {
    Clear();
    reset_streak_requested = true;
  }
};

struct ActiveReshardWindow {
  ActiveRangeMap map;
  std::vector<SealShardEpochArg> seals;
  uint64_t seal_start_rt_ns = 0;
  uint64_t seal_ack_rt_ns = 0;
  std::optional<uint32_t> removed;
  std::optional<uint64_t> target;
  std::atomic<bool> paused{false};
  bool running = true;
  bool published = false;
  bool committed = false;

  WindowPublishRecordPb record;
  bool has_survivor_publish_record = false;
  bool publish_uncertain = false;
  bool retired = false;
  bool completed_counted = false;

  ReshardWindowResult Result(Status status, bool retry = false) const;
  void CountCompletion(const Status& persisted, WriteFirstSharedLock& routing,
                       uint64_t& completed);
  void LogBlockingEvents(uint64_t publish_ack_rt_ns, const char* failed_stage);

  template <class LiveBoot, class Start, class Local>
  Status SealParticipants(std::span<const ActiveRangeMap::Entry> participants,
                          uint32_t main, LiveBoot live_boot, Start start,
                          Local local, uint64_t* boundary) const {
    using Entry = ActiveRangeMap::Entry;
    using Call =
        std::invoke_result_t<Start, const Entry&, const SealShardEpochArg&>;
    std::vector<std::pair<const Entry*, Call>> calls;
    calls.reserve(participants.size());
    Status status;
    const auto live = [&](const Entry& entry) {
      const auto boot = live_boot(entry.physical_node_id);
      if (!boot) return false;
      if (*boot == entry.boot_inc) return true;
      status = Status::Aborted("window participant incarnation changed");
      return false;
    };
    const Entry* self = nullptr;
    for (const auto& entry : participants) {
      if (entry.physical_node_id == main) {
        self = &entry;
      } else if (live(entry)) {
        calls.emplace_back(&entry, start(entry, seals[entry.node_index]));
      }
    }
    if (self) {
      uint64_t highest = 0;
      auto sealed = local(seals[self->node_index], &highest);
      if (!sealed.ok()) status = sealed;
      *boundary = std::max(*boundary, highest);
    }
    for (auto& [entry, call] : calls) {
      call->Wait();
      if (!live(*entry)) continue;
      if (!call->GetStatus()->ok()) {
        status = Status::Aborted("writer cutoff RPC",
                                 call->GetStatus()->error_message());
        continue;
      }
      const auto& reply = call->GetReplyConstRef();
      const auto remote = Status::Decode(reply.status());
      if (status.ok() && !remote.ok()) status = remote;
      *boundary = std::max(*boundary, reply.highest_assigned());
    }
    return status;
  }

  template <class Remote, class Persist, class Local>
  Status PublishInOrder(uint32_t main, Remote remote, Persist persist,
                        Local local) {
    const auto* self = map.FindNode(main);
    const bool participates = self && self->writer_generation == map.generation;
    const bool has_remote =
        std::any_of(map.entries.begin(), map.entries.end(), [&](const auto& e) {
          return e.writer_generation == map.generation &&
                 e.physical_node_id != main;
        });
    if (has_remote) {
      auto status = remote();
      // A lost reply is not evidence that the participant rejected Publish.
      committed = has_survivor_publish_record || publish_uncertain;
      if (!status.ok()) return status;
      if (!has_survivor_publish_record)
        return Status::Aborted("no survivor publish ACK");
    } else {
      if (!removed || !participates)
        return Status::Aborted("no external publish witness");
      committed = true;
      auto status = persist();
      if (!status.ok()) return status;
    }
    return participates ? local(*self) : Status::OK();
  }

  Status BuildRecord(const ActiveRangeMap& base,
                     const WalRetentionByOwner& pins);
  Status MergeCheckpoint(RoutingCheckpointTracker& checkpoint,
                         bool cancelled) const;
  void ReleasePins(WalRetentionByOwner& pins) const;
};

Status AdjudicateWindows(RoutingCheckpointTracker& checkpoint,
                         const PublishRecords& records,
                         ProcessIdentity old_main,
                         const MainAuthorityRecord& replacement,
                         ActiveRangeMap& routing, WalRetentionByOwner& pins);

struct ReshardWindows {
  using Window = std::shared_ptr<ActiveReshardWindow>;
  std::mutex mu;
  std::condition_variable changed;
  std::map<uint64_t, Window> active;
  std::map<uint32_t, uint64_t> occupied;
  std::set<uint32_t> frozen;
  size_t workers = 0;
  uint64_t last_generation = 0;
  uint64_t last_decision_version = 0;
  std::map<uint32_t, uint64_t> last_epoch;

  template <class RoutingLock>
  bool ReadStats(RoutingLock& change_range_mutex, const RoutingCache& cache,
                 const uint64_t& completed, std::string* value,
                 bool extra_active = false) {
    std::shared_lock routing(change_range_mutex);
    std::unique_lock coordinator(mu, std::try_to_lock);
    const auto map = cache.Load();
    if (!map) return false;
    const bool busy = extra_active || !coordinator.owns_lock() ||
                      !active.empty() || !frozen.empty();
    *value = "completed=" + std::to_string(completed) +
             " active=" + std::to_string(busy) +
             " generation=" + std::to_string(map->generation);
    return true;
  }

  std::optional<ReshardWindowResult> WaitForSpace(
      const ActiveReshardWindow& window, unsigned retries,
      std::chrono::steady_clock::time_point deadline,
      const std::atomic<bool>& closing, uint64_t base_epoch,
      const std::atomic<uint64_t>& membership_epoch,
      const std::atomic<bool>* abort_flag);

  void CaptureIssued(RoutingCheckpoint& checkpoint) const {
    checkpoint.last_generation = last_generation;
    checkpoint.owner_max_issued_epoch = last_epoch;
  }

  void Restore(const RoutingCheckpoint& checkpoint) {
    last_generation = checkpoint.last_generation;
    last_decision_version = checkpoint.routing_commit_version;
    last_epoch = checkpoint.owner_max_issued_epoch;
  }

  Status Register(const ActiveRangeMap& current, const ActiveRangeMap& base,
                  ActiveRangeMap next, size_t first, size_t last,
                  Window* result);
  void Release(const ActiveReshardWindow& window);
  std::vector<Window> Freeze(uint32_t dead, uint32_t taker);

  template <class Cancel, class Resume>
  Status Close(Cancel cancel, Resume resume) {
    std::unique_lock lock(mu);
    changed.wait(lock, [&] { return workers == 0; });
    auto pending = active;
    lock.unlock();
    for (auto& [id, window] : pending) {
      window->paused = false;
      auto status = window->committed ? resume(window) : cancel(*window);
      if (!status.ok()) return status;
    }
    return Status::OK();
  }

  template <class Cancel, class Publish>
  static Status PrepareFailure(std::vector<Window>& related, Cancel cancel,
                               Publish publish) {
    for (auto& w : related) {
      if (w->committed) continue;
      auto status = cancel(*w);
      if (!status.ok()) return status;
    }
    std::erase_if(related, [](const auto& w) { return !w->committed; });
    for (auto& w : related) {
      w->paused = true;
      if (w->published) continue;
      auto status = publish(*w);
      if (!status.ok()) return status;
    }
    return Status::OK();
  }

  template <class Flush, class Watermark, class CatchUp, class Finish>
  static Status Settle(const std::vector<Window>& group,
                       std::set<uint32_t> nodes, std::optional<uint32_t> dead,
                       Flush flush, Watermark watermark, CatchUp catch_up,
                       Finish finish) {
    for (const auto& w : group) {
      for (const auto& e : w->map.entries) {
        if (e.writer_generation == w->map.generation)
          nodes.insert(e.physical_node_id);
      }
      if (dead || !w->target) {
        auto status = flush(*w);
        if (!status.ok()) return status;
      }
    }
    if (dead) nodes.erase(*dead);
    const auto target = !dead && !group.empty() && group.front()->target
                            ? *group.front()->target
                            : watermark();
    for (const auto& w : group) w->target = target;
    auto status = catch_up(nodes, target);
    if (!status.ok()) return status;
    for (const auto& w : group) {
      status = finish(*w);
      if (!status.ok()) return status;
    }
    return Status::OK();
  }
};

struct OwnerSequenceHistory {
  std::map<uint32_t, uint64_t> inherited_sequence_floor;
  std::map<uint32_t, uint64_t> max_installed_sequence;

  void Publish(const ActiveRangeMap& map);
  void Install(uint32_t owner, const LazyAppendLogArg& arg);
  uint64_t TakeoverFloor(uint32_t dead, uint64_t recovered) const;
};

Status RetireDeadWals(uint64_t client, uint64_t previous,
                      const std::vector<FileNumberRange>& leases,
                      const std::set<uint64_t>& covered, VersionEdit* edit);
Status CheckUnknownWalOwner(Env* env, const std::string& filename,
                            int64_t client);

struct NodeWrapper {
  void UpdateRangeBounds(const ActiveRangeMap::Entry& entry) {
    min_user_key_include = entry.min_user_key_include;
    max_user_key_not_include = entry.max_user_key_not_include;
  }

  std::string min_user_key_include;
  std::string max_user_key_not_include;
  high_parallel_client_type* grpc_client_to_db_node = nullptr;
  uint32_t physical_node_id = 0;
};

class WriteFirstSharedLock {
 public:
  void lock() {
    want_write = true;
    sm.lock();
  }
  void unlock() {
    want_write.store(false, std::memory_order_relaxed);
    sm.unlock();
  }
  void lock_shared() {
    while (want_write.load()) {
      std::this_thread::yield();
    }
    sm.lock_shared();
  }
  void unlock_shared() { sm.unlock_shared(); }
  std::atomic<bool> want_write{false};
  std::shared_mutex sm;
};

class TmpMemData {
 public:
  // One fixed-width header per WriteRpt flight, followed by its WriteBatches.
  std::string tmp_data;
  uint32_t batch_count = 0;
  uint64_t writer_generation = 0;
  uint64_t wal_file_number = 0;
};

// Stage constants for AddReplica control RPCs and thread-local fanout gate.
constexpr int32_t kAddReplicaQuiesceStage = 2;

inline int& SkipCopyRpcFanoutDepth() {
  static thread_local int depth = 0;
  return depth;
}

class SkipCopyRpcFanoutGuard {
 public:
  SkipCopyRpcFanoutGuard() { ++SkipCopyRpcFanoutDepth(); }
  ~SkipCopyRpcFanoutGuard() { --SkipCopyRpcFanoutDepth(); }
  SkipCopyRpcFanoutGuard(const SkipCopyRpcFanoutGuard&) = delete;
  SkipCopyRpcFanoutGuard& operator=(const SkipCopyRpcFanoutGuard&) = delete;
};

inline int CopyRpcFanout(size_t peer_count) {
  if (SkipCopyRpcFanoutDepth() > 0) {
    return 0;
  }
  return static_cast<int>(peer_count);
}

class DBImpl : public DB {
 public:
  void ConnectToClientAndCopyNodes(const Options& raw_options);
  void PrepareConnectToOtherNodes();
  static uint64_t WaitForStartupPeer(high_parallel_client_type* client);
  void VerifyJoinedComputeBindings();
  DBImpl(const Options& options, const std::string& dbname,
         bool takeover = false);
  static Status OpenForMainTakeover(const Options& options,
                                    const std::string& dbname, DB** dbptr);

  DBImpl(const DBImpl&) = delete;
  DBImpl& operator=(const DBImpl&) = delete;

  ~DBImpl() override;
  Status CloseExplicitly();
  void SetStopPipe(int fd);
  ProcessIdentity LocalProcessIdentity() const {
    return local_process_identity_;
  }
  void SetReplicationBatchSize(uint64_t batch_size) override;
  void SetPostFailoverReplicationBatchSize(uint64_t batch_size) override;
  void FlushPendingReplicationAndWait() override;

  Status Write(const WriteOptions& options, WriteBatch* updates) override;

  // Implementations of the DB interface
  Status Put(const WriteOptions&, const Slice& key,
             const Slice& value) override;

  Status Delete(const WriteOptions&, const Slice& key) override;

  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override;
  struct SuperVersion;

  void PauseCompaction() override;
  void EnableCompaction() override;

  void PauseCompactionLocal() override;
  void EnableCompactionLocal() override;

  void EnterWaitMain(uint64_t expected_epoch = 0);
  void SetStorageFrozenLocal(bool frozen, uint64_t epoch, bool wake_waiters,
                             int fail_io_slot, int freeze_copy_index = -1);
  bool BroadcastStorageFrozen(bool frozen, uint64_t epoch, int fail_io_slot,
                              bool include_clients = true,
                              int freeze_copy_index = -1);
  void LaunchFailCtrlrForDeadSlot(int dead_slot, uint64_t epoch);
  bool WaitFailCtrlrForEpoch(uint64_t epoch);
  void WaitIfStorageFrozen();
  bool FillApplyStorageFailoverArg(ApplyStorageFailoverArg* arg);
  NO_THREAD_SAFETY_ANALYSIS bool ApplyStorageFailoverLocal(
      const ApplyStorageFailoverArg& arg, ApplyStorageFailoverReply* reply);
  bool BroadcastApplyStorageFailover(const ApplyStorageFailoverArg& arg);
  NO_THREAD_SAFETY_ANALYSIS bool QuiesceForAddReplicaRebind(
      const AddReplicaArg& arg);
  NO_THREAD_SAFETY_ANALYSIS bool AddReplicaLocal(const AddReplicaArg& arg);
  bool BroadcastAddReplica(const AddReplicaArg& arg);
  NO_THREAD_SAFETY_ANALYSIS void ResendUnackedCopyEdits(uint64_t to_edit_id);
  int PickFreezeCopyIndexLocked() const;
  bool GetFromCopyIndex(int index, const Slice& key, uint64_t snapshot,
                        std::string* value, Status* s);
  void CaptureReplicaMemForRecovery(const RpcObjectHandle& pin,
                                    RecoverVersionReply* reply)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  struct ReplicaMemRecoveryGroup {
    Status Seed(MemTable* mem);
    ReplicaMemGroupMeta meta;
    std::string frames;
  };
  Status CaptureSurvivingTables() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::vector<ReplicaMemRecoveryGroup> SnapshotReplicaMem();
  Status HarvestReplicaMem(ReplicaMemHarvestMerger* merger);
  void ReadReplicaMemRecoveryPage(const RecoverVersionArg& request,
                                  RecoverVersionReply* reply);
  RpcObjectHandle replica_mem_recovery_pin_;
  std::vector<ReplicaMemRecoveryGroup> replica_mem_recovery_groups_;
  Status BuildHarvestedReplicaMemL0(const RecoverVersionReply& fileset,
                                    VersionEdit* edit);
  Iterator* NewIterator(const ReadOptions&) override;
  const Snapshot* GetSnapshot() override;
  Status CaptureOwnerSnapshot(SnapshotImpl** pin, uint64_t* sequence);
  void HandleOwnerSnapshot(const GetSnapshotArg& request,
                           GetSnapshotReply* reply,
                           XzGrpcDeferredCompletion completion,
                           std::chrono::system_clock::time_point deadline);
  void ReleaseSnapshot(const Snapshot* snapshot) override;
  bool GetProperty(const Slice& property, std::string* value) override;
  void GetApproximateSizes(const Range* range, int n, uint64_t* sizes) override;
  void CompactRange(const Slice* begin, const Slice* end) override;
  void WaitServerToQuit() override;
  void WaitClientToQuit() override;
  // Extra methods (for testing) that are not in the public DB interface

  void TEST_CompactRange(int level, const Slice* begin, const Slice* end);

  // Force current memtable contents to be compacted.
  Status TEST_CompactMemTable();

  // Return an internal iterator over the current state of the database.
  // The keys of this iterator are internal keys (see format.h).
  // The returned iterator should be deleted when no longer needed.
  Iterator* TEST_NewInternalIterator();

  // Return the maximum overlapping data (in bytes) at next level for any
  // file at a level >= 1.
  int64_t TEST_MaxNextLevelOverlappingBytes();

  JoinRoster join_roster_;

  void MakeSubSignalAndFlushDataBlockToPool(
      std::vector<std::pair<std::string, std::string>>& min_max_internal_key,
      std::vector<std::vector<BlockHandle>>& all_handles,
      leveldb::BlockBuilder& bb,
      my_signal::MySignal& signal_for_data_block_write,
      std::string&& min_internal_key, std::string&& max_internal_key,
      int storage_slot
#ifdef USE_OPT_NVMF_COMPACTION
      ,
      XzdkBlockWriter* block_writer, XzdkOutputBlockSlab* output_block_slab
#endif
  );

  SubCompactionRet DoSubCompaction(void* arg, uint64_t min_seq);

  static void ReleaseRemoteVersion(high_parallel_client_type* main,
                                   const RpcObjectHandle& remote_version);
  // Steal-and-queue from Version::Unref and epoch cache drops.
  // The drain thread performs the gRPC so Unref is never a sync RPC under
  // mutex_. Main never enqueues (its Version::remote_version stays empty).
  // kCacheFull / kDuplicate / kStale must not enqueue: those handles are
  // copies, and releasing them would Take the slot repair still needs.
  void EnqueueRemotePinRelease(const RpcObjectHandle& remote_version);

  // P1-01 module 6: allocate one file number from the local lease cache,
  // refilling through the Authority (in-process on main, LeaseFileNumbers
  // RPC elsewhere). for_sstable numbers still land in pending_outputs_.
  [[nodiscard]] uint64_t AllocateFileNumber(bool for_sstable);
  NO_THREAD_SAFETY_ANALYSIS uint64_t AllocateFileNumberImpl(bool for_sstable);

  void DoLeaseFileNumbers(const LeaseFileNumbersArg& request,
                          LeaseFileNumbersReply* response);
  void DoReserveCompactionRpc(const ReserveCompactionArg& request,
                              ReserveCompactionReply* response);
  Status CheckCompactionReservationState(const ReserveRequest& request,
                                         uint64_t storage_epoch,
                                         uint64_t storage_transition)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status TryReserveCompactionLocked(ReserveRequest* request,
                                    uint64_t storage_epoch,
                                    uint64_t storage_transition,
                                    const Version* input_version)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  // Module 7 (S3): remote Prepared install. main checks the Authority fence,
  // installs the VersionEdit through the same ordered outbox path as local
  // compaction jobs (group-commit Sync; RPC waits until a covering Sync
  // finishes), releases the token, persists the shard cursor and retires
  // the pending range.
  void DoCommitCompactionRpc(const CommitCompactionArg& request,
                             CommitCompactionReply* response,
                             XzGrpcDeferredCompletion completion);
  // Module 7 (S3): remote Abort — idempotent, writes the Aborted ledger
  // record when the job exists, keeps rotate-empty semantics.
  void DoAbortCompactionRpc(const AbortCompactionArg& request,
                            AbortCompactionReply* response);
  void DoReportCreditRpc(const ReportCreditArg& request,
                         ReportCreditReply* response);
  Status CheckControlPlaneEpoch(uint64_t arg_authority_epoch,
                                uint64_t arg_membership_epoch) const;
  uint64_t CurrentAuthorityEpoch() const;
  uint64_t CurrentMembershipEpoch() const;
  uint64_t NowMs() const;
  NO_THREAD_SAFETY_ANALYSIS bool ConfirmMembership(
      const ClusterMembership& remote);
  NO_THREAD_SAFETY_ANALYSIS Status RegisterSelfAsMember();
  NO_THREAD_SAFETY_ANALYSIS Status BuildAndPublishMembership(
      const std::vector<uint32_t>& compute_node_ids, uint64_t membership_epoch);
  NO_THREAD_SAFETY_ANALYSIS void MaybePulseCredit();
  void StartBgCheckThread() NO_THREAD_SAFETY_ANALYSIS;
  void StopBgCheckThread();
  void FillLocalCredit(CreditSnapshot* snap) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  uint32_t ApplyCreditSnapshot(const CreditSnapshot& snap)
      NO_THREAD_SAFETY_ANALYSIS;
  void HandleCreditReply(const ReportCreditReply& reply)
      NO_THREAD_SAFETY_ANALYSIS;
  bool ShouldSkipNewReservation(const char** reason);
  void MaybeLogFailClosed(const char* reason);
  bool ConsumeYieldNextPick();
  // Module 7 (S3): table/ledger tail shared by local commit path (after
  // CheckCommit + LogAndApply) and the remote Commit handler.
  void FinishCommittedJobOnAuthority(uint64_t job_id, uint64_t attempt,
                                     uint32_t shard_id, const Slice& cursor);
  Status PersistCompactionReleaseLocked(
      uint64_t job_id, uint64_t attempt, bool committed, uint32_t shard_id,
      const Slice& cursor,
      std::chrono::steady_clock::duration* mutex_unlocked = nullptr)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  uint64_t cursor_snapshot_generation_ GUARDED_BY(mutex_) = 0;

  void DoSubCompactionGroupRpc(const DoSubCompactionGroupArg& request,
                               DoSubCompactionGroupReply* response);

  Status FlushForClose(uint64_t* last_sequence);
  Status FinishAndRetireShardEpoch(const FinishAndRetireShardEpochArg& request);
  void ReportClientSamples(const ReportClientSamplesArg& request);
  void PlanRounds();
  void DispatchReshardTask(uint64_t dag_id, const reshard::DagPlan& dag,
                           size_t task_id);
  std::shared_ptr<const ActiveRangeMap> SnapshotActiveRangeMap() const;
  void PublishActiveRangeMap(std::shared_ptr<const ActiveRangeMap> map);
  template <class Start, class Local>
  Status RunWriterGenerationPhaseOnSurvivors(
      const ActiveRangeMap& map, Start start, Local local,
      bool await_retirement, const std::atomic<bool>* paused = nullptr,
      ActiveReshardWindow* publishing = nullptr);
  void CommitActiveRangeMap(const std::shared_ptr<ActiveRangeMap>& map);
  void NotifyRoutingWaiters();
  bool HasOwnerWalRetentionLocked(uint32_t node_id, uint64_t target_epoch) const
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status FlushWindow(ActiveReshardWindow& window,
                     const std::atomic<bool>* paused);
  Status SettleWindows(const std::vector<ReshardWindows::Window>& group,
                       std::optional<uint32_t> dead);
  Status FinishWindow(ActiveReshardWindow& window);
  Status PublishWindow(ActiveReshardWindow& window);
  Status CatchUpWindow(const std::set<uint32_t>& nodes, uint64_t target,
                       const std::atomic<bool>* paused);
  Status ResumeWindow(const ReshardWindows::Window& window);
  Status CancelWindow(ActiveReshardWindow& window);
  Status PrepareFailureWindows(std::vector<ReshardWindows::Window>& related);
  void ReleaseWindow(ActiveReshardWindow& window);
  ReshardWindowResult ExecuteReshardWindow(
      const ActiveRangeMap& base, ActiveRangeMap plan, uint64_t minimum_cutoff,
      size_t first, size_t last, const std::atomic<bool>* abort_flag = nullptr);
  Status SettleSurvivingWriterGenerationAfterFailure(
      uint32_t dead, const std::vector<ReshardWindows::Window>& related);

#ifdef REPLICA_MEM
  std::vector<std::map<uint64_t, ReplicatedMemGroups<TmpMemData>>>
      tmp_mem_in_copy_node;
  pthread_spinlock_t* tmp_mem_in_copy_node_lock = nullptr;
  int mem_replica_slot_stride_ = 1;
#endif

 private:
  friend class DB;
  friend class VersionSet;
  friend class ReplicaSlotOwner;
  struct Writer;
  struct DispatchedWriter;
  void HandleComputeGet(const GetArg& request, GetReply* reply,
                        XzGrpcDeferredCompletion completion,
                        std::chrono::system_clock::time_point deadline);
  void HandleMakeAndRegisterWritableFilePb(
      const MakeAndRegisterWritableFilePbArg& request,
      MakeAndRegisterWritableFilePbReply* reply);
  void HandlePrepareReplicaSstBatch(const PrepareReplicaSstBatchArg& request,
                                    PrepareReplicaSstBatchReply* reply);
  void HandleReportReplicaFilesReady(const ReportReplicaFilesReadyArg& request,
                                     ReportReplicaFilesReadyReply* reply);
  bool EnqueueReplicaSstBatch(const PrepareReplicaSstBatchArg& request);
  void ExecuteReplicaSstBatch(PrepareReplicaSstBatchArg request);
  using ExecutorOwner = std::pair<uint32_t, uint64_t>;
  struct ConfirmedComputeFailure {
    uint32_t dead_node_id;
    uint64_t dead_boot_inc;
    uint64_t failure_op_id;
    bool storage_drained = false;
    bool replica_mem_repaired = false;
    bool settled = false;
    uint64_t recovered_sequence = 0;
    uint64_t recovery_edit_id = 0;
    std::vector<FileNumberRange> revoked_leases{};
    std::set<uint64_t> previous_main_boots{};

    bool Fences(uint64_t boot) const {
      return dead_boot_inc == boot || previous_main_boots.contains(boot);
    }
  };
  struct SubworkOutputReceipt {
    int storage_slot;
    uint64_t storage_generation;
    std::vector<spdk_env::BlockReturnExtent> allocated_extents;
  };
  struct SstCopyOutputKey {
    int slot;
    uint64_t storage_generation;
    uint64_t owner_epoch;
    uint64_t edit_id;
    uint64_t attempt_id;
    uint64_t file_number;
    auto operator<=>(const SstCopyOutputKey&) const = default;
  };
  using SstCopyOutputReceipt = std::vector<spdk_env::BlockReturnExtent>;
  struct SubworkHold {
    uint32_t owner;
    std::shared_ptr<VersionBlockGcSlot> slot;
  };
  struct ExecutorActivities {
    std::condition_variable cv;
    std::map<ExecutorOwner, size_t> active;

    bool WaitForIdle(std::unique_lock<std::mutex>& lock, ExecutorOwner owner,
                     std::chrono::steady_clock::duration timeout) {
      return cv.wait_for(lock, timeout,
                         [&] { return !active.contains(owner); });
    }
  };

  class ExecutorActivity {
   public:
    ExecutorActivity(DBImpl* db, ExecutorOwner owner);
    ExecutorActivity(
        std::mutex& mutex, ExecutorActivities& calls,
        const std::map<uint32_t, ConfirmedComputeFailure>& failures,
        ExecutorOwner owner);
    ~ExecutorActivity();
    ExecutorActivity(const ExecutorActivity&) = delete;
    ExecutorActivity& operator=(const ExecutorActivity&) = delete;
    bool admitted() const { return admitted_; }

    static DeferredDbWaiters::Completion HoldUntilSettled(
        std::shared_ptr<ExecutorActivity> activity,
        DeferredDbWaiters::Completion settle);

   private:
    std::mutex& mutex_;
    ExecutorActivities& calls_;
    ExecutorOwner owner_;
    bool admitted_ = false;
  };
  ExecutorOwner ComputeIncarnation(uint32_t node);
  bool IsRoutingInstanceLive(uint32_t node, uint64_t boot);
  bool IsExecutorFenced(ExecutorOwner owner);
  bool IsExecutorFencedLocked(ExecutorOwner owner) const;
  Status AcquireSubworkHold(uint32_t owner, CompactionAttempt attempt, int slot,
                            uint64_t vt_seq);
  Status ReleaseSubworkHold(CompactionAttempt attempt, bool drained = false);
  void FillSubworkReceiptAttempts(ReportCreditArg* arg);
  void PruneSubworkReceipts(const ReportCreditReply& reply);
  bool ConfirmComputeFailure(const ConfirmedComputeFailure& failure,
                             bool main_takeover = false);
  Status WaitForExecutorDrain(const ConfirmedComputeFailure& failure);
  void HandleSettleSurvivingExecutorOutputs(
      const SettleSurvivingExecutorOutputsArg& request,
      SettleSurvivingExecutorOutputsReply* reply);
  std::mutex executor_outputs_mu_;
  std::mutex executor_settlement_mu_;
  ExecutorActivities executor_activities_;
  std::map<uint32_t, ConfirmedComputeFailure> confirmed_compute_failures_;
  std::map<ExecutorOwner, std::map<CompactionAttempt, SubworkOutputReceipt>>
      subwork_output_receipts_;
  std::map<ExecutorOwner, std::map<SstCopyOutputKey, SstCopyOutputReceipt>>
      sst_copy_output_receipts_;
  std::map<CompactionAttempt, SubworkHold> subwork_holds_;
  uint64_t next_failure_op_id_ = 1;
  void DoReportFlush(const ReportFlushArg& request, ReportFlushReply* response,
                     XzGrpcDeferredCompletion completion,
                     std::chrono::system_clock::time_point deadline);
  void InstallReportedFlush(const ReportFlushArg& request,
                            std::function<void(const Status&)> complete);
  void HandleWriteRpt(WriteRptArg& request, WriteRptReply* reply);
  void HandleRetireReplicaMem(const RetireReplicaMemArg& request,
                              RetireReplicaMemReply* reply);
  void HandleRecoverVersion(const RecoverVersionArg& request,
                            RecoverVersionReply* reply);
  void HandleRefreshMembership(const RefreshMembershipArg& request,
                               RefreshMembershipReply* reply);
  uint64_t EnsureGcDbIncarnation();
  std::shared_ptr<VersionBlockGcSlot> GetOrCreateGcSlot(
      uint64_t pool_incarnation, int32_t slot_id);
  Status InitializeGcHolder();
  void NotifyGcFloorReporter();
  void GcBackgroundLoop();
  void UpdateGcHolderFloor();
  std::set<std::string> BuildExpectedPrimaryGcHolders();
  bool RunPrimaryGcReclaim(bool final_pass);
  Status UnregisterFailedComputeGcHolder(ProcessIdentity dead);
  bool CanAdmitLocalVersionLocked(const Version* v,
                                  bool has_continuous_pin_or_op_hold) const
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::unique_ptr<VersionBlockGcZk> gc_zk_;
  std::mutex gc_slots_mu_;
  uint64_t gc_db_incarnation_ = 0;
  std::atomic<uint64_t> next_replica_snapshot_attempt_{1};
  std::map<std::shared_ptr<VersionBlockGcSlot>, std::vector<uint64_t>>
      pending_sync_gc_vts_;
  std::atomic<uint64_t> gc_seal_count_{0};
  std::atomic<uint64_t> gc_seal_total_us_{0};
  std::atomic<uint64_t> gc_seal_max_us_{0};
  HolderFloorTracker gc_floor_tracker_;
  std::pair<uint64_t, int32_t> gc_registered_holder_slot_{0, -1};
  std::set<std::pair<uint64_t, int32_t>> gc_registered_holder_slots_;
  std::map<uint32_t, std::string> gc_registered_holder_by_node_
      GUARDED_BY(mutex_);
  std::thread gc_background_thread_;
  std::mutex gc_bg_mu_;
  std::condition_variable gc_bg_cv_;
  bool gc_bg_exit_ = false;
  std::atomic<bool> gc_floor_dirty_{false};
  std::atomic<bool> gc_reclaim_paused_{false};
  std::mutex gc_reclaim_mu_;
  std::atomic<uint64_t> gc_reclaimed_vts_{0};
  std::atomic<uint64_t> gc_reclaimed_blocks_{0};
  std::atomic<uint64_t> gc_reclaim_cas_retries_{0};
  std::atomic<uint64_t> gc_reclaim_skipped_aborted_{0};
  bool main_started_clients_ = false;
  static uint64_t CompactionGcAttemptId(uint64_t job_id, uint64_t attempt);
  void CommitSyncedGcVts() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ReleaseReplicaGcHolds(ReplicaGcHolds holds, bool record_error = true);
  std::vector<int> ReplicaCopySourceSlots(int target_slot,
                                          int primary_slot) const;
  std::map<std::pair<uint64_t, int32_t>, std::shared_ptr<VersionBlockGcSlot>>
      gc_slots_;
  ProcessIdentity local_process_identity_{};

  struct WriterContext;

  struct ImmFlushEntry {
    MemTable* mem = nullptr;
    uint64_t max_sequence = 0;
    uint64_t next_log_number = 0;
    log::Writer* old_log = nullptr;
    WritableFile* old_logfile = nullptr;
    uint64_t old_logfile_number = 0;
    uint64_t sealed_for_shard_epoch = 0;
    uint64_t sealed_successor_wal = 0;
    WriterContext* wal_owner = nullptr;
    uint64_t wal_epoch = 0;
    int wal_slot = -1;

    Status CloseOldWal(bool live) const;
  };

  struct PreparedMemTableSlot {
    bool ready = false;
    bool in_flight = false;
    uint64_t log_number = 0;
    WritableFile* logfile = nullptr;
    log::Writer* log = nullptr;
    MemTable* mem = nullptr;
    int slot = -1;
    uint64_t failover_epoch = 0;
    uint64_t freeze_transition_id = 0;
    uint64_t writer_generation = 0;
    int which_client = -1;

    bool Matches(int current_slot, uint64_t epoch, uint64_t transition,
                 uint64_t generation, int client) const;
    void Discard(VersionSet& versions) const;
  };

  friend struct CompactMemTableCallbackArg;
  friend struct ReplicaMemRecoveryTestPeer;
  explicit DBImpl(const Options& test_options);
  friend struct MemtableSwitchTestPeer;
  friend struct DispatchedWriterQueueTestPeer;
  friend struct DeferredVersionInstallTestPeer;
  friend struct ShardEpochTestPeer;
  friend struct ReshardWindowTestPeer;
  friend struct ReshardingReadTestPeer;
  friend struct SessionLeaseTestPeer;
  friend class VersionGetLatestTest;

  using DeferredDeadline = DeferredDbWaiters::Deadline;
  DeferredDbWaiters deferred_db_waiters_ GUARDED_BY(mutex_);
  std::thread deferred_db_worker_;
  void ParkDeferredDbWaiterLocked(DeferredDbWaiters::Waiter waiter)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void RunDeferredDbWaiters();
  void DeferShardRpc(DeferredDeadline deadline,
                     DeferredDbWaiters::Completion retry);
  static DeferredDeadline ToDeferredDeadline(
      std::chrono::system_clock::time_point deadline);
  void DeferReshardingFlush(WaitReArrangeSyncReply* reply,
                            XzGrpcDeferredCompletion completion,
                            std::chrono::system_clock::time_point deadline);

  struct WriterQueueEntry {
    explicit WriterQueueEntry(Writer* writer);
    explicit WriterQueueEntry(std::unique_ptr<DispatchedWriter> writer);
    ~WriterQueueEntry();

    Writer* const writer;
    std::unique_ptr<DispatchedWriter> owned;
  };

  struct WriterContext {
    explicit WriterContext(uint64_t generation);
    ~WriterContext();
    Status SealAdmission(uint64_t target_generation, uint64_t* highest);
    void PublishSequenceFloor(VersionSet& versions, SequenceNumber floor)
        EXCLUSIVE_LOCKS_REQUIRED(admission_mu);

    const uint64_t generation;
    std::shared_ptr<const ShardRoutingDelta> shard;
    uint64_t prepared_storage_epoch = 0;
    uint64_t prepared_freeze_transition = 0;
    port::Mutex admission_mu;
    port::CondVar admission_cv;
    port::CondVar dispatch_cv;
    std::deque<WriterQueueEntry> queue GUARDED_BY(admission_mu);
    Writer* active_head GUARDED_BY(admission_mu) = nullptr;
    size_t sync_writers GUARDED_BY(admission_mu) = 0;
    uint64_t last_assigned_sequence GUARDED_BY(admission_mu) = 0;
    uint64_t inherited_sequence_floor GUARDED_BY(admission_mu) = 0;
    std::atomic<uint64_t> last_visible_sequence{0};
    void PublishVisibleSequence(uint64_t sequence)
        EXCLUSIVE_LOCKS_REQUIRED(admission_mu) {
      const uint64_t visible =
          last_visible_sequence.load(std::memory_order_acquire);
      last_visible_sequence.store(std::max(visible, sequence),
                                  std::memory_order_release);
    }
    bool sequence_initialized GUARDED_BY(admission_mu) = false;
    std::optional<uint64_t> cutoff_sequence GUARDED_BY(admission_mu);
    std::optional<uint64_t> published_cutoff GUARDED_BY(admission_mu);
    std::shared_ptr<WriterContext> prepared_successor GUARDED_BY(admission_mu);
    DeferredDbWaiters snapshot_waiters GUARDED_BY(admission_mu);
    bool admission_stopping GUARDED_BY(admission_mu) = false;
    bool flush_after_publication GUARDED_BY(admission_mu) = false;
    std::thread runner GUARDED_BY(admission_mu);
    bool runner_joining GUARDED_BY(admission_mu) = false;

    // These resources use DBImpl::mutex_; admission state uses admission_mu.
    MemTable* mem = nullptr;
    std::deque<ImmFlushEntry> imms;
    PreparedMemTableSlot prepared_slot;
    bool HasImm() const { return !imms.empty(); }
    MemTable* FrontImm() const { return HasImm() ? imms.front().mem : nullptr; }
    void RotateMemTable(const PreparedMemTableSlot& next, uint64_t epoch,
                        int slot);
    void RetireFrontImm();
    int pending_wal_closes = 0;
    Status WaitForFlush(port::CondVar& finished, const Status& bg_error,
                        const std::atomic<bool>& shutting_down) const;
    bool FlushDrained() const {
      return !HasImm() && !flush_tokens.queued && !flush_tokens.running &&
             pending_wal_closes == 0;
    }
    template <class Visit>
    void ForEachMemTableNewestFirst(Visit visit) const {
      if (mem) visit(mem);
      for (auto it = imms.rbegin(); it != imms.rend(); ++it) visit(it->mem);
    }
    std::atomic<bool> has_imm{false};
    std::atomic<bool> flushing{false};
    WritableFile* logfile = nullptr;
    uint64_t logfile_number = 0;
    uint64_t first_wal_number = 0;
    uint64_t sealed_for_generation = 0;
    log::Writer* log = nullptr;
    WriteBatch* tmp_batch;
    FlushTokenState flush_tokens;
    uint64_t awaiting_flush_file = 0;
  };

  struct OwnerSnapshotCapture {
    std::array<std::pair<std::shared_ptr<WriterContext>, uint64_t>, 2> targets;
    uint64_t transition = 0;
    uint64_t ceiling = 0;
    SnapshotImpl* hold = nullptr;
    size_t remaining = 0;
    bool pending = true;
  };

  struct SnapshotWatcher {
    std::thread thread;
    bool done = false;
  };

  std::map<std::shared_ptr<WriterContext>, SnapshotWatcher> snapshot_watchers_
      GUARDED_BY(mutex_);
  Status BeginOwnerSnapshotLocked(OwnerSnapshotCapture* capture)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status SettleOwnerSnapshotLocked(OwnerSnapshotCapture* capture,
                                   const GetSnapshotArg& request,
                                   GetSnapshotReply* reply, Status status)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status CheckOwnerSnapshotLocked(uint64_t transition)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::optional<Status> CheckSnapshotTargetLocked(WriterContext& writer,
                                                  uint64_t target,
                                                  uint64_t transition,
                                                  DeferredDeadline deadline)
      EXCLUSIVE_LOCKS_REQUIRED(writer.admission_mu);
  void RunSnapshotWatcher(std::shared_ptr<WriterContext> writer);
  void WakeSnapshotWatchersLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void JoinSnapshotWatchers();

  struct BgAdmittedWork {
    BgWorkKind kind;
    WriterContext* flush_context;
    uint64_t flush_token = 0;
  };
  using ShardWriteCompletion =
      std::function<void(const Status&, const ShardRoutingDelta*)>;
  void WriteDispatchedAsync(std::unique_ptr<WriteBatch> updates,
                            const Slice& key, uint64_t shard_epoch,
                            ShardWriteCompletion completion);
  Status SealShardEpoch(const SealShardEpochArg& request, uint64_t* highest);
  Status PublishWriterGeneration(const PublishWriterGenerationArg& request,
                                 bool takeover = false);
  std::shared_ptr<WriterContext> CurrentWriterContext();
  Status WriteWithAdmissionLock(const WriteOptions& options,
                                WriteBatch* updates, WriterContext& context,
                                Writer* queued_writer, bool seal_wal = false)
      UNLOCK_FUNCTION(context.admission_mu);
  bool WalStorageContextIsCurrentLocked(uint64_t epoch, int slot)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status CloseRotatedWal(const ImmFlushEntry& entry);
  Status CreatePreparedWal(PreparedMemTableSlot& slot);
  void CloseUnusedPreparedWal(const PreparedMemTableSlot& slot);
  void DiscardPreparedSlotLocked(PreparedMemTableSlot& slot)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void DiscardDagPreheatSlotLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void MaybeStartMemtablePreallocLocked(WriterContext* context)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status SealWriterWal(WriterContext& context) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static Status ReserveWriteSequenceLocked(WriterContext& context,
                                           Writer* writer, WriteBatch* updates)
      EXCLUSIVE_LOCKS_REQUIRED(context.admission_mu);
  static void AdvanceVisibleAcrossEmptyFloorGapLocked(WriterContext& context)
      EXCLUSIVE_LOCKS_REQUIRED(context.admission_mu);
  void InitializeWriteSequenceWatermarkLocked()
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void AdvanceWriteSequenceWatermarkLocked(uint64_t visible_sequence)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void DispatchedWriteLoop(WriterContext& context);
  static void StopDispatchedWriteLane(WriterContext& context);
  std::shared_ptr<WriterContext> RetireSealedWriterLocked()
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static Status EnqueueDispatchedWriteLocked(
      WriterContext& context, std::unique_ptr<WriteBatch> updates,
      const Slice& key, uint64_t shard_epoch, ShardWriteCompletion& completion,
      uint64_t& target_generation, uint64_t& target_epoch)
      EXCLUSIVE_LOCKS_REQUIRED(context.admission_mu);
  static std::unique_ptr<DispatchedWriter> RetireWriteGroupLocked(
      WriterContext& context, Writer& head, Writer* last, const Status& status)
      EXCLUSIVE_LOCKS_REQUIRED(context.admission_mu);
  static void CompleteDispatchedWrites(
      std::unique_ptr<DispatchedWriter> completed);
  std::mutex write_completion_mu_;
  std::condition_variable write_completion_cv_;
  std::deque<std::unique_ptr<DispatchedWriter>> write_completion_queue_;
  bool write_completion_stopping_ = false;
  std::vector<std::thread> write_completion_workers_;
  void StartWriteCompletionPool();
  void StopWriteCompletionPool();
  void EnqueueDispatchedCompletions(
      std::unique_ptr<DispatchedWriter> completed);

  RpcObjectHandle PinVersionLocked(Version* version)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void HandleRegisterIterator(const RegisterIteratorArg& request,
                              RegisterIteratorReply* response,
                              XzGrpcDeferredCompletion completion,
                              std::chrono::system_clock::time_point deadline);
  bool TryRegisterIterator(const RegisterIteratorArg& request,
                           RegisterIteratorReply* response);
  bool TryComputeGet(const GetArg& request, GetReply* reply);
  Status GetWithView(const ReadOptions& options, const Slice& key,
                     std::string* value, const GetArg* request, GetReply* reply,
                     bool* parked);
  Status CheckHistoryReadLocked(uint32_t source, uint64_t epoch,
                                uint64_t cutoff)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status DoUnregisterIterator(const UnregisterIteratorArg& request);
  struct ScanIterator {
    std::unique_ptr<Iterator> iter;
    std::string min_key;
    std::string max_key;
    uint64_t ceiling = 0;
    uint64_t session_id = 0;
    uint64_t membership_epoch = 0;
    uint64_t history_epoch = 0;
    uint64_t history_cutoff = 0;
    RpcObjectHandlePb snapshot_handle;
    bool external_session = false;
    bool historical = false;
    bool exclusive_start = false;
    bool started = false;
  };
  static void FinishScan(RpcObjectRegistry& objects, RpcObjectHandle handle,
                         ScanIterator& cursor, bool keep, bool active,
                         ScanReply* response);
  void DoScan(const ScanArg& request, ScanReply* response);
  void DoScanReplicaSlot(const ScanReplicaSlotArg& request,
                         ScanReplicaSlotReply* reply);
  void DoUnrefRemoteVersion(const UnrefRemoteVersionArg& request);
  void DoUnrefDataForCopy(const UnrefDataForCopyArg& request);

  // Information for a manual compaction
  struct ManualCompaction {
    int level;
    bool done;
    const InternalKey* begin;  // null means beginning of key range
    const InternalKey* end;    // null means end of key range
    InternalKey tmp_storage;   // Used to keep track of compaction progress
  };

  // Per level compaction stats.  stats_[level] stores the stats for
  // compactions that produced data for the specified "level".
  struct CompactionStats {
    CompactionStats() : micros(0), bytes_read(0), bytes_written(0) {}

    void Add(const CompactionStats& c) {
      this->micros += c.micros;
      this->bytes_read += c.bytes_read;
      this->bytes_written += c.bytes_written;
    }

    int64_t micros;
    int64_t bytes_read;
    int64_t bytes_written;
  };

  Iterator* NewInternalIterator(const ReadOptions&,
                                SequenceNumber* latest_snapshot);
  Iterator* NewInternalIteratorLocked(const ReadOptions&,
                                      SequenceNumber* latest_snapshot,
                                      const SuperVersion* captured = nullptr)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status OpenMainAuthority();
  Status OpenSharedIssuer();
  Status RunMainTakeover();
  Status RestoreTakeoverWindows(const PublishRecords& records,
                                const RoutingCheckpoint& checkpoint);
  Status SettleTakeoverWindows(const PublishRecords& records);
  Status ReplicateTakeoverImm();
  void StartComputeWorkers();
  void ResumeAfterTakeover() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::function<void()> register_business_handlers_;
  Status InstallTakeoverVersion(const CollectProtectedBlocksArg& request,
                                const MainAuthorityRecord& authority);
  Status RecoverMainSlots(ProcessIdentity old_main, const std::string& old_ip,
                          CollectProtectedBlocksReply& recovered);
  void ResumeTakeoverGc();
  void SettleHeldCompactions(const std::set<CompactionAttempt>& aborted);
  Status RecoverMainTables(ProcessIdentity old_main,
                           const ReplicaMemHarvestMerger& merger,
                           uint64_t cutoff);
  Status FreezeForTakeover(const CollectProtectedBlocksArg& request,
                           CollectProtectedBlocksReply* reply);
  Status RecoverMainRouting(ProcessIdentity old_main,
                            RoutingCheckpointTracker& checkpoint,
                            PublishRecords& records,
                            CollectProtectedBlocksReply& recovered);
  Status PublishMainTopology(const AddReplicaArg* pending = nullptr,
                             bool clear = false, bool ready = false);
  Status PersistIssuerHighWater(uint64_t file_hi, uint64_t job_hi);
  std::mutex main_authority_mu_;
  MainAuthorityRecord main_authority_;
  MainAuthorityRecord ready_authority_ GUARDED_BY(mutex_);
  int32_t main_authority_version_ = -1;
  int32_t issuer_version_ = -1;
  uint64_t shared_file_hi_ = 1;
  uint64_t shared_job_hi_ = 1;

  // Recover the descriptor from persistent storage.  May do a significant
  // amount of work to recover recently logged updates.  Any changes to
  // be made to the descriptor are added to *edit.
  Status Recover(VersionEdit* edit, bool* save_manifest)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status InitializeEmptyWriterResources(WriterContext& context)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status PrepareWriterGeneration(const PrepareWriterGenerationArg& request);
  Status CancelPreparedWriterGeneration(
      const CancelWriterGenerationArg& request);

  void MaybeIgnoreError(Status* s) const;

  // Delete any unneeded files and stale in-memory entries.
  bool RemoveObsoleteFiles() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static void DeleteObsoleteBatch(Env* env, const std::string& dbname,
                                  std::span<std::string> names,
                                  std::vector<std::string>& removed);
  void RequestObsoleteFilesCleanup();
  void NoteObsoleteWalLocked(uint64_t number, int64_t owner)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void NoteAbandonedSstLocked(uint64_t number) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  friend struct MainObsoleteFilesTestPeer;
  static bool ObsoleteFileIsPinned(
      FileType type, uint64_t number, int64_t wal_owner,
      const std::set<uint64_t>& live, uint64_t manifest,
      uint64_t main_wal_floor, int client_count,
      const std::map<uint64_t, uint64_t>& client_wal_floors);

  // Compact the in-memory write buffer to disk.  Switches to a new
  // log-file/memtable and writes a new descriptor iff successful.
  // Errors are recorded in bg_error_.
  bool ApplyAndLogPendingEdit() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  struct PendingHandoffBarrier {
    std::map<uint32_t, std::set<uint32_t>> waiting_sources_by_receiver;
    std::map<uint32_t, uint64_t> pending_epochs;
  };
  std::map<uint64_t, PendingHandoffBarrier> flush_order_barriers_
      GUARDED_BY(mutex_);
  std::vector<LazyAppendLogArg*> deferred_local_flushes_ GUARDED_BY(mutex_);
  static PendingHandoffBarrier ComputeFlushDependencies(
      const ActiveRangeMap& base, const ActiveRangeMap& next,
      std::optional<uint32_t> removed);
  void RegisterFlushBarrierLocked(const ActiveRangeMap& base,
                                  const ActiveReshardWindow& window)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool ShouldDeferFlushInstallLocked(uint32_t receiver,
                                     uint64_t generation) const
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void MarkHandoffSourceFlushedLocked(uint32_t source, uint64_t sealed_epoch)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void QueueLocalFlushLocked(LazyAppendLogArg* arg)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void DrainDeferredLocalFlushesLocked(
      std::optional<uint64_t> cancelled = std::nullopt)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void AbandonLocalFlushLocked(LazyAppendLogArg* arg)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  static inline const std::string kFlushBarrierRetry =
      Status::UnavailableView("RETRY_FLUSH_BARRIER").ToString();
  void NoteLocalFlushInstall(const VersionEdit& edit)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  struct BackgroundFlush {
    DBImpl* owner;
    ImmFlushEntry entry;
    uint64_t new_file_number;
    std::shared_ptr<WriterContext> context;
    uint64_t flush_token;
    uint64_t mem_seq;
    uint64_t replica_epoch;
    uint64_t flush_epoch;

    ReportFlushArg report;
    VersionEditLight light;
    uint64_t authority_epoch = 0;
    bool delivered = false;
    std::string reply_status;

    ~BackgroundFlush();
    bool CurrentLocked() const EXCLUSIVE_LOCKS_REQUIRED(owner->mutex_);
    void SendReport();
    static void HandleReply(void* arg);
    void FinishReportLocked(Status status)
        EXCLUSIVE_LOCKS_REQUIRED(owner->mutex_);
  };
  void CompactMemTableWithWorkerThread(WriterContext& context,
                                       uint64_t flush_token);
  uint64_t AllocateFlushTokenLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool FinishRunningFlushTokenLocked(FlushTokenState& tokens, uint64_t token,
                                     std::atomic<bool>* flushing)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool CancelQueuedFlushTokenLocked(FlushTokenState& tokens, uint64_t token)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  int FlushCapacityLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void InvalidateFlushTokensLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status RecoverLogFile(uint64_t log_number, bool last_log, bool* save_manifest,
                        VersionEdit* edit, SequenceNumber* max_sequence)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  Status WriteLevel0Table(MemTable* mem, VersionEdit* edit,
                          bool build_l0_bloom = false)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  std::string OptionsDigest() const;
  void FreezeAdmission();
  Status FlushClusterActiveMemTables();
  void FlushClusterForClose(const std::vector<size_t>& closing_clients);
  void ReleaseResourcesForClose();
  RpcAdmission external_calls_;
  int stop_pipe_ GUARDED_BY(mutex_) = -1;
  bool stop_received_ GUARDED_BY(mutex_) = false;
  bool closed_ = false;

  Status WriteLevel0TableAsync(MemTable* mem, VersionEdit* edit,
                               uint64_t new_file_number);

  Status MakeRoomForWrite(WriterContext& context, bool force)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static WriteBatch* BuildBatchGroup(WriterContext& context,
                                     Writer** last_writer)
      EXCLUSIVE_LOCKS_REQUIRED(context.admission_mu);

  void RecordBackgroundError(const Status& s);
  Status WaitUntilReshardingFlushSettled(
      const std::atomic<bool>* paused = nullptr);
  Status WaitUntilReshardingEditsAcked(uint64_t* handoff_edit_id);
  Status AcquireGlobalReshardProtection(uint64_t token);
  void ReleaseGlobalReshardProtection(uint64_t token);
  Status DrainCompactionAttempts(
      const std::vector<CompactionAttempt>& in_flight);
  void NotifyProtectionDrain();
  void NotifyProtectionDrainLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool MatchesFlushIdentityLocked(const CompactMemTableCallbackArg& cb) const
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void RetireCompactMemTableIfNeeded(CompactMemTableCallbackArg* cb)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ReleaseCompactMemTableWorkerRef(CompactMemTableCallbackArg* cb)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

 public:
  void MaybeScheduleCompaction() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void MaybeClearHaL0DrainLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void EnqueuePendingEdit(LazyAppendLogArg* arg);
  bool HasPendingEdit() const;
  Status EnqueueWalRetentionPins(
      const ActiveRangeMap& participants,
      std::shared_ptr<PendingEditControlCompletion>* out);
  Status WaitForWalRetentionPins(const ActiveReshardWindow& window,
                                 PendingEditControlCompletion& completion,
                                 Status issued);

 private:
  using CompactionState = DbCompactionState;

  static void BGWork(void* db);
  void BackgroundCall();
  void BackgroundCompaction(bool& is_sync, WriterContext* flush_context,
                            uint64_t flush_token)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void CleanupCompaction(CompactionState* compact, bool installed,
                         bool keep_pending_outputs = false)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  void DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThread(
      CompactionState* compact);

  Status OpenCompactionOutputFile(::leveldb::CompactionState* compact);
  void StartSstFilePrecreate();
  void StopAndDrainSstFilePool();
  void DropPrecreatedSstForSlot(int slot);
  void SstPrecreateLoop();
  bool TryConsumePrecreatedSst(::leveldb::CompactionState* compact);
  Status FinishCompactionOutputFile(::leveldb::CompactionState* compact,
                                    Iterator* input);
  void SendAbortCompactionRpc(uint64_t job_id, uint64_t attempt,
                              uint64_t authority_epoch,
                              uint64_t membership_epoch);
  void AbortCompactionAttempt(
      CompactionState* compact, const Status& s,
      BgWorkKind admitted_kind = BgWorkKind::kCompaction);
  // Decrement doing_compaction, bump the reservation generation, and
  // recompute scores. Shared by the local ReleaseCompactionReservation
  // tail and the non-main success/abort paths (those must not touch the
  // never-opened local ledger).
  void NoteCompactionJobFinished(Compaction* c)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ReleaseCompactionReservation(Compaction* c, bool committed)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool AdmissionAllows(BgWorkKind kind) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void FinishAdmittedBgWork(BgWorkKind kind) EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  uint64_t next_flush_token_ GUARDED_BY(mutex_) = 1;

  [[nodiscard]] const Comparator* user_comparator() const {
    return internal_comparator_.user_comparator();
  }

  // Constant after construction
  Env* const env_;
  Env* const env_posix_;

  const InternalFilterPolicy internal_filter_policy_;
  const Options options_;  // options_.comparator == &internal_comparator_
  const bool owns_info_log_;
  const bool owns_cache_;
  const std::string dbname_;

  // table_cache_ provides its own synchronization
  TableCache* const table_cache_;

  // Lock over the persistent DB state.  Non-null iff successfully acquired.
  FileLock* db_lock_;

  // State below is protected by mutex_
 public:
  // Profiling only (ELSMTREE_COMPACTION_TRACE). Read at Open; default off.
  bool enable_compaction_trace_ = false;
  std::atomic<uint64_t> elsm_l0_slowdown_count_{0};
  std::atomic<uint64_t> elsm_l0_stop_wait_count_{0};
  std::atomic<uint64_t> elsm_imm_wait_count_{0};
  std::atomic<uint64_t> elsm_imm_wait_micros_{0};
  // Delegated-manager control plane, measured on the owning secondary. Both
  // round trips run on the single PosixEnv background thread.
  std::atomic<uint64_t> elsm_reserve_rpc_count_{0};
  std::atomic<uint64_t> elsm_reserve_rpc_micros_{0};
  std::atomic<uint64_t> elsm_commit_rpc_count_{0};
  std::atomic<uint64_t> elsm_commit_rpc_micros_{0};
  std::atomic<uint64_t> elsm_bg_flush_count_{0};
  std::atomic<uint64_t> elsm_bg_flush_micros_{0};
  std::atomic<uint64_t> elsm_bg_edit_count_{0};
  std::atomic<uint64_t> elsm_bg_edit_micros_{0};
  std::atomic<uint64_t> elsm_bg_compact_count_{0};
  std::atomic<uint64_t> elsm_bg_compact_micros_{0};
  // kCompaction token internals: PickCompaction wall, SetupOtherInputs wall.
  std::atomic<uint64_t> elsm_pick_count_{0};
  std::atomic<uint64_t> elsm_pick_micros_{0};
  uint64_t elsm_pick_lock_hold_count_ GUARDED_BY(mutex_) = 0;
  uint64_t elsm_pick_lock_hold_micros_ GUARDED_BY(mutex_) = 0;
  std::atomic<uint64_t> elsm_setup_count_{0};
  std::atomic<uint64_t> elsm_setup_micros_{0};
  std::atomic<uint64_t> elsm_flush_body_count_{0};
  std::atomic<uint64_t> elsm_flush_body_micros_{0};
  std::atomic<uint64_t> elsm_flush_body_max_micros_{0};
  // Pick outcome counts (job-level, default off).
  std::atomic<uint64_t> elsm_pick_ok_{0};
  std::atomic<uint64_t> elsm_pick_reserve_fail_{0};
  std::atomic<uint64_t> elsm_pick_overlap_reserved_{0};
  std::atomic<uint64_t> elsm_pick_overlap_interval_{0};
  std::atomic<uint64_t> elsm_pick_no_owned_{0};
  std::atomic<uint64_t> elsm_pick_shard_null_{0};
  std::atomic<uint64_t> elsm_pick_stale_mirror_{0};
  std::atomic<uint64_t> elsm_pick_score_low_{0};
  std::atomic<uint64_t> elsm_pick_all_reserved_{0};
  port::Mutex mutex_;
  // Write() loads frozen before taking mutex_. Sharing that cache line
  // with mutex_ makes unfaulted Load convoy on the busiest compute node.
  alignas(64) std::atomic<bool> storage_failover_frozen_{false};
  std::atomic<bool> deferred_failover_unfreeze_{false};
  std::atomic<uint64_t> storage_failover_epoch_{0};
  std::atomic<int> storage_failover_freeze_copy_index_{-1};
  void EnterWaitMainLocked(uint64_t expected_epoch = 0)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  struct SlotCopyState;
  struct PendingMainCommit {
    CompactionState* compact;
    StagingHandle staging;
    std::shared_ptr<VersionBlockGcSlot> slot;
    uint64_t storage_generation = 0;

    void ReclaimAbortedOutputs(SlotCopyState& state, Env* env,
                               const std::string& dbname);
  };
  struct WaitMainState {
    std::atomic<bool> waiting{false};
    std::vector<PendingMainCommit> commits;
    struct HeldFlush {
      uint64_t mem_seq;
      uint64_t generation;
      VersionEditLight edit;
    };
    std::map<uint64_t, HeldFlush> flushes;

    void Enter(std::atomic<bool>& frozen) {
      frozen.store(true, std::memory_order_seq_cst);
      waiting.store(true, std::memory_order_release);
    }

    uint64_t TakeFileNumber(FileNumberLeaseCache& cache) const {
      return waiting.load(std::memory_order_relaxed) ? 0 : cache.TakeOne();
    }

    bool FinishFlush(uint64_t number, uint64_t seq, uint64_t generation,
                     VersionEditLight& edit, std::set<uint64_t>& pending) {
      if (waiting.load(std::memory_order_relaxed)) {
        flushes.emplace(number, HeldFlush{seq, generation, std::move(edit)});
        return false;
      }
      pending.erase(number);
      return true;
    }

    bool SettleInstalledFlush(WriterContext& context, uint64_t seq,
                              uint64_t number, std::set<uint64_t>& pending);

    Status DiscardUninstalledFlushes(const TableCache& tables,
                                     const std::map<int, Env*>& slots,
                                     const std::set<uint64_t>& protected_files,
                                     port::Mutex& mutex,
                                     std::set<uint64_t>& pending)
        EXCLUSIVE_LOCKS_REQUIRED(mutex);

    bool HoldCompactionLocked(PendingMainCommit&& pending,
                              const std::map<int, SlotCopyState>& slots);

    void SettleHeldCompactions(port::Mutex& mutex, auto settle) {
      for (;;) {
        PendingMainCommit pending;
        {
          MutexLock lock(&mutex);
          if (commits.empty()) return;
          pending = std::move(commits.back());
          commits.pop_back();
        }
        settle(pending);
      }
    }
  };
  WaitMainState wait_main_;
  bool HoldCompactionLocked(PendingMainCommit pending, BgWorkKind kind)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::mutex storage_failover_transition_mu_;
  std::mutex fail_ctrlr_mu_;
  uint64_t fail_ctrlr_epoch_ = 0;
  std::future<bool> pending_fail_ctrlr_;
  // Suppress L0 write delays while the post-failover backlog drains.
  std::atomic<bool> ha_l0_compaction_drain_{false};
  int source_copy_ = 0;
  const InternalKeyComparator internal_comparator_;

 private:
  static constexpr size_t kDefaultMaxImmTables = 3;
  static constexpr size_t kDefaultMemtablePreallocWatermarkPct = 60;
  const size_t max_imm_tables_;
  const size_t memtable_prealloc_watermark_pct_;
  int pending_wal_closes_ GUARDED_BY(mutex_) = 0;
  PreparedMemTableSlot dag_preheat_slot_ GUARDED_BY(mutex_);
  uint64_t dag_preheat_seq_ GUARDED_BY(mutex_) = 0;
  int in_flight_preallocs_ GUARDED_BY(mutex_) = 0;
  int in_flight_imm_flushes_ GUARDED_BY(mutex_) = 0;
  std::atomic<bool> shutting_down_;
  std::atomic<unsigned> protection_drain_waiters_{0};
  port::CondVar background_work_finished_signal_ GUARDED_BY(mutex_);
  port::CondVar storage_failover_cv_;
  port::CondVar writer_attempt_cv_ GUARDED_BY(mutex_);
  std::atomic<bool> writer_attempt_waiting_{false};
  std::shared_ptr<WriterContext> writer_context_ =
      std::make_shared<WriterContext>(kInitialRouteGeneration);
  std::array<std::shared_ptr<WriterContext>, 2> writer_resources_
      GUARDED_BY(mutex_);
  std::mutex writer_prepare_mu_;
  uint64_t last_cancelled_writer_generation_ = 0;
  uint64_t prepared_writer_generation_ GUARDED_BY(mutex_) = 0;
  int prepared_writer_file_slot_ GUARDED_BY(mutex_) = -1;
  port::Mutex writer_admission_view_mu_;
  std::array<std::shared_ptr<WriterContext>, 2> writer_admission_view_;

  SnapshotList snapshots_ GUARDED_BY(mutex_);

  // Set of table files to protect from deletion because they are
  // part of ongoing compactions.
  std::set<uint64_t> pending_outputs_ GUARDED_BY(mutex_);

 public:
  // Has a background compaction been scheduled or is running?
  std::atomic<int> background_compaction_scheduled_cnt_;
  AdmissionState bg_admission_ GUARDED_BY(mutex_);
  std::deque<BgAdmittedWork> bg_admitted_kinds_ GUARDED_BY(mutex_);
  BgWorkKind pending_bg_kind_ GUARDED_BY(mutex_) = BgWorkKind::kCompaction;

 private:
  ManualCompaction* manual_compaction_ GUARDED_BY(mutex_);

 public:
  std::atomic<uint64_t> replication_batch_size_;
  std::atomic<uint64_t> post_failover_replication_batch_size_;
  std::atomic<size_t> ha_primary_l0_count_{0};
  std::atomic<double> ha_l1plus_compaction_score_{0.0};
  ReplicaHaFailoverScale ha_failover_scale_;
  struct SuperVersion {
    struct Writer {
      std::shared_ptr<WriterContext> context;
      std::vector<MemTable*> mems;
      bool Get(const Slice& key, SequenceNumber ceiling, std::string* value,
               Status* status, SequenceNumber* sequence = nullptr) const;
    };
    Version* version = nullptr;
    Writer next;
    Writer old;
    std::shared_ptr<const ShardRoutingDelta> shard;
    std::shared_ptr<const ShardRoutingDelta> history_shard;
    SequenceNumber history_cutoff = 0;
    std::optional<uint64_t> covered_handoff_edit_id;
    ShardAdmission admission = ShardAdmission::kOpen;
    uint64_t sealing_target_generation = 0;
    uint64_t sealing_target_shard_epoch = 0;
    mutable std::atomic<unsigned> readers{0};
    std::optional<Status> AdmitRead(const GetArg& request, const Slice& key,
                                    uint32_t local_node, GetReply* reply) const;
    Status ReadLatest(const ReadOptions& options, const Slice& key,
                      SequenceNumber ceiling, bool history, bool covered,
                      std::string* value,
                      std::optional<Version::GetMatch>* match) const;
    static size_t ReclaimRetiredLocked(
        std::vector<std::unique_ptr<const SuperVersion>>& retired);
    void UnrefLocked() const;
  };
  struct SuperVersionRead {
    const SuperVersion* sv;
    explicit SuperVersionRead(const SuperVersion* sv) : sv(sv) {}
    SuperVersionRead(const SuperVersionRead&) = delete;
    SuperVersionRead& operator=(const SuperVersionRead&) = delete;
    ~SuperVersionRead();
    const SuperVersion* operator->() const { return sv; }
    explicit operator bool() const { return sv != nullptr; }
  };
  struct OwnerSnapshotPin {
    uint64_t session_id;
    uint64_t membership_epoch;
    uint64_t capture_id;
    SnapshotImpl* hold;
    uint64_t sequence = 0;
    SuperVersionRead view{nullptr};
    bool external_session = false;

    static void Reclaim(RpcObjectRegistry& objects, SnapshotList& snapshots,
                        uint64_t id);
    static OwnerSnapshotPin* Find(RpcObjectRegistry& objects,
                                  const RpcObjectHandle& handle,
                                  uint64_t session);
    static Status Retain(RpcObjectRegistry& objects, SnapshotList& snapshots,
                         const GetSnapshotArg& request, uint64_t membership);
    static Status Release(RpcObjectRegistry& objects, SnapshotList& snapshots,
                          const RpcObjectHandle& handle, uint64_t session,
                          uint64_t capture_id, bool* released);
  };
  struct SnapshotPinAttempt {
    RpcObjectHandle handle;
    std::chrono::system_clock::time_point cancelled_until;
  };
  std::map<std::pair<uint64_t, uint64_t>, SnapshotPinAttempt>
      snapshot_pin_attempts_ GUARDED_BY(mutex_);
  OwnerSnapshotPin* LookupSnapshotPinLocked(const RpcObjectHandlePb& handle,
                                            uint64_t session)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status CheckSnapshotRouteLocked(const GetSnapshotArg& request)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status AuthorizeSnapshotReadLocked(const RpcObjectHandlePb& handle,
                                     uint64_t session, uint64_t membership,
                                     uint64_t ceiling, OwnerSnapshotPin** pin)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  SuperVersionRead SnapshotSuperVersion() const;
  void InstallSuperVersionLocked(Version* version)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  size_t ReclaimRetiredSuperVersionsLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void DrainRetiredSuperVersionsLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  ShardAdmission shard_admission_ GUARDED_BY(mutex_) = ShardAdmission::kOpen;
  std::shared_ptr<const ShardRoutingDelta> history_shard_ GUARDED_BY(mutex_);
  uint64_t history_cutoff_ GUARDED_BY(mutex_) = 0;
  std::optional<uint64_t> covered_handoff_edit_id_ GUARDED_BY(mutex_);

  mutable std::atomic<unsigned> acquiring_super_version_{0};
  std::atomic<const SuperVersion*> super_version_{nullptr};
  std::vector<std::unique_ptr<const SuperVersion>> retired_super_versions_
      GUARDED_BY(mutex_);

  VersionSet* const versions_;

 private:
  std::unique_ptr<CompactionReservationTable> reservation_table_;
  std::unique_ptr<CompactionLedger> compaction_ledger_;
  // Declared after versions_ (already initialized above) so the Authority
  // can hold a non-owning VersionSet pointer.
  std::unique_ptr<FileNumberIssuer> file_number_issuer_;
  FileNumberLeaseCache file_number_cache_ GUARDED_BY(mutex_);
  // Highest lease limit ever granted to THIS node. Because a grant's ledger
  // Sync now runs outside DBImpl::mutex_, two concurrent refillers can race;
  // the loser must not install its (older) range once the winner already
  // advanced this watermark, or TakeOne would hand numbers backwards.
  uint64_t file_number_issued_hi_ GUARDED_BY(mutex_) = 0;
  std::unique_ptr<CompactionAuthority> authority_;
  // authority_epoch reported by RecoverVersion (module 2), used when a
  // follower refills its lease over RPC.
  std::atomic<uint64_t> authority_epoch_{1};
  std::atomic<uint64_t> membership_epoch_{1};
  ClusterMembership membership_;
  mutable std::mutex membership_live_mu_;
  std::vector<uint32_t> compute_node_ids_;
  uint32_t published_main_node_id_ = 0;
  std::atomic<uint64_t> elsm_stale_epoch_{0};
  std::atomic<bool> bg_check_stop_{false};
  std::atomic<bool> compaction_open_ready_{false};
  std::thread bg_check_thread_;
  CreditSnapshot last_credit_local_;
  std::atomic<uint64_t> last_credit_pulse_ms_{0};
  std::unique_ptr<AsyncClientCallBaseWithType<ReportCreditReply>> credit_rpc_;
  uint64_t credit_rpc_epoch_ = 0;
  std::mutex credit_mu_;
  std::unordered_map<uint32_t, CreditSnapshot> credit_snapshots_;
  std::atomic<bool> yield_next_pick_{false};
  std::atomic<int> last_fail_closed_reason_{0};

  // Have we encountered a background error in paranoid mode?
  Status bg_error_ GUARDED_BY(mutex_);
  std::atomic<bool> has_bg_error_{false};

  CompactionStats stats_[config::kNumLevels] GUARDED_BY(mutex_);

 public:
  void RegisterReplicaFlushFile(const MakeAndRegisterWritableFilePbArg& request,
                                MakeAndRegisterWritableFilePbReply* reply) {
    HandleMakeAndRegisterWritableFilePb(request, reply);
  }

  std::shared_ptr<void> db_rpc_server_;
  XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>*
      grpc_to_db_manager_node = nullptr;
  std::atomic<XzxzClient<XzxzServiceTest, kLowParallelChannelCnt>*>
      credit_grpc_client_{nullptr};
  std::vector<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>*>
      grpc_to_client_node;
  // Physical node id for grpc_to_client_node[i], from the client IP. Used so
  // PropagationLoop can skip followers that left live membership (F1 kill)
  // without waiting on them forever. Not an array index into cluster_node_list.
  std::vector<uint32_t> client_follower_node_ids_;
  std::map<uint32_t, uint64_t> follower_boot_incarnations_;
  std::set<uint32_t> explicit_live_followers_;
  std::condition_variable client_liveness_cv_;
  std::set<std::pair<uint32_t, uint64_t>> stopped_client_boots_;
  std::vector<std::pair<uint32_t, uint64_t>> closing_client_boots_;
  struct ComputePeer {
    uint32_t node_id = 0;
    std::string ip;
    int port = 0;
    high_parallel_client_type* client = nullptr;
  };
  struct SlotOwnerPeer {
    int slot = -1;
    uint32_t owner_node_id = 0;
    uint64_t owner_epoch = 1;
    high_parallel_client_type* client = nullptr;
  };
  struct StagedAddL0Obligation {
    VersionEditLight vel;
    int32_t from_which_node;
    uint64_t from_which_mem;
    uint64_t source_boot_inc;
    uint64_t config_epoch;
    uint64_t stream_epoch;
    uint64_t bound_copy_edit_id = 0;
    Version* pinned_version = nullptr;
    ReplicaGcHolds gc_holds;
    uint64_t covering_copy_edit_id = 0;
    int target_slot = -1;
    SlotAddL0ObligationState covering_copy_state =
        SlotAddL0ObligationState::kSuperseded;

    static bool Delivered(const grpc::Status& status, uint64_t reply_epoch,
                          uint64_t owner_epoch);
    void BindCoveringEdit(const OrderedVersionEdit& edit);
    bool SupersededBy(uint64_t applied_watermark) const;
    static void Stage(std::deque<StagedAddL0Obligation>* queue,
                      StagedAddL0Obligation work);
    static void TakeSuperseded(std::deque<StagedAddL0Obligation>* queue,
                               uint64_t watermark,
                               std::vector<StagedAddL0Obligation>* released);
  };
  std::map<int, std::deque<StagedAddL0Obligation>> staged_add_l0_by_slot_
      GUARDED_BY(mutex_);
  std::mutex staged_add_l0_replay_mu_;
  void StageOrDeliverAddL0(const std::vector<SlotOwnerPeer>& peers,
                           const VersionEditLight& vel, uint64_t stream_epoch,
                           const SourceTableFlush& flush = {})
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status ReplayStagedAddL0(const SlotOwnerPeer& owner);
  void AcknowledgeCopyWatermarkLocked(
      int slot, uint64_t watermark,
      std::vector<StagedAddL0Obligation>* released)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ReleaseStagedAddL0(std::vector<StagedAddL0Obligation> released,
                          bool add_l0_delivered = false);
  void ClearStagedAddL0();
  using ExecutorPeers = std::vector<ComputePeer>;
  using SlotOwners = std::vector<SlotOwnerPeer>;
  static Status PlanTakeoverSlots(const MainAuthorityRecord& authority,
                                  uint32_t dead, const std::string& old_ip,
                                  const ExecutorPeers& peers,
                                  const CollectProtectedBlocksReply& recovered,
                                  SlotOwners& slots,
                                  std::optional<AddReplicaArg>& pending);
  Status FinishMainRecovery(ProcessIdentity dead, uint64_t next_job_id,
                            const std::vector<RecoveredReservation>& jobs,
                            const SlotOwners& old);
  Status SettleReplicaCopies(const ConfirmedComputeFailure& failure,
                             const SlotOwners& old_slots,
                             const SlotOwners& owners);
  Status BroadcastSettlement(const SettleSurvivingExecutorOutputsArg& arg);
  Status OrchestrateSettleSurvivingExecutorOutputs(
      const ConfirmedComputeFailure& failure,
      const std::vector<RecoveredReservation>* takeover_jobs,
      const std::set<CompactionAttempt>& active_subwork_holds);
  static void FillTakeoverSettlement(
      const std::vector<RecoveredReservation>& jobs,
      const std::set<CompactionAttempt>& installed,
      const std::set<CompactionAttempt>& active_subwork_holds,
      SettleSurvivingExecutorOutputsArg* arg);
  mutable std::mutex topology_mu_;
  std::shared_ptr<const ExecutorPeers> executor_peers_ =
      std::make_shared<const ExecutorPeers>();
  std::shared_ptr<const SlotOwners> slot_owners_ =
      std::make_shared<const SlotOwners>();
  std::shared_ptr<const ExecutorPeers> SnapshotExecutorPeers(
      uint64_t* epoch = nullptr,
      std::shared_ptr<const SlotOwners>* owners = nullptr) const;
  std::shared_ptr<const SlotOwners> SnapshotSlotOwners() const;
  std::vector<ComputePeer> compute_nodes_;
  std::set<uint32_t> dead_replica_compute_nodes_;
  std::map<uint64_t, std::pair<std::shared_ptr<const ExecutorPeers>,
                               std::shared_ptr<const SlotOwners>>>
      replica_topology_history_;
  std::mutex replica_control_mu_;
  std::mutex fail_compute_mu_;
  FailComputeWorker fail_compute_worker_;
  std::condition_variable add_replica_cv_;
  std::atomic<bool> add_replica_abort_{false};
  bool add_replica_in_progress_ = false;
  bool AddReplicaAborted() const;
  void InterruptAndWaitAddReplica();
  mutable std::mutex owned_slots_mu_;
  std::mutex slot_transition_mu_;
  std::map<int, uint64_t> fenced_slot_epochs_;
  Status RepairReplicaMem(std::optional<uint32_t> dead_node_id,
                          const ReplicaMemHarvestMerger& merger);
  Status RecoverDeadComputeReplicaMem(const ConfirmedComputeFailure& failure,
                                      const ReplicaMemHarvestMerger& merger);
  Status AwaitRecoveryGenerationLocked(uint32_t source, uint64_t generation,
                                       uint64_t epoch, uint64_t transition)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status InstallComputeRecoveryEdit(
      std::unique_ptr<VersionEdit> edit, uint64_t storage_epoch,
      uint64_t storage_transition, uint64_t sequence,
      std::optional<SourceTableFlush> flush = std::nullopt)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status FenceReplicaMemSource(uint32_t dead_node_id, uint64_t dead_boot_inc);
  Status WaitForPendingEditsAfterComputeFailure();
  Status ReclaimDeadComputeUnusedBlocks(uint32_t dead_node_id,
                                        uint64_t dead_boot_inc,
                                        bool takeover = false);
  static Status CollectVersionBlocks(Env* env, TableCache* cache,
                                     int primary_slot,
                                     const std::vector<Version*>& pinned,
                                     std::set<uint64_t>* live_primary,
                                     std::map<int, std::set<uint64_t>>* blocks);
  static Status CollectPendingOutputBlocks(
      Env* slot_env, TableCache* cache, const std::string& dbname,
      int primary_slot, uint64_t primary_limit,
      const std::set<uint64_t>& pending, const std::set<uint64_t>& live_primary,
      std::map<int, std::set<uint64_t>>* blocks);
  Status CollectLocalProtectedBlocks(std::map<int, std::set<uint64_t>>* blocks,
                                     bool takeover, ProcessIdentity dead = {},
                                     std::set<uint64_t>* retained = nullptr);
  using IsolatedGrants =
      std::map<int, std::pair<uint64_t, std::vector<uint64_t>>>;
  static Status SettleUninstalledSsts(
      const TableCache& tables, const std::map<int, Env*>& slots,
      const std::vector<FileNumberRange>& leases,
      const std::set<uint64_t>& retained,
      const std::map<int, std::set<uint64_t>>& protected_blocks,
      IsolatedGrants& isolated, bool takeover,
      const std::function<bool()>& storage_current);
  Status CollectPendingGcBlocks(int slot, uint64_t pool,
                                std::set<uint64_t>* blocks);
  Status QuerySurvivingCompute(
      const CollectProtectedBlocksArg& arg,
      std::vector<CollectProtectedBlocksReply>* replies);
  void HandleCollectProtectedBlocks(const CollectProtectedBlocksArg& request,
                                    CollectProtectedBlocksReply* reply);
  void ReleaseExportedVersionsForProcess(ProcessIdentity dead);
  std::unordered_map<RpcObjectHandle, ProcessIdentity, RpcObjectHandleHash>
      recovery_exported_pins_ GUARDED_BY(mutex_);

  Status UpdateReplicaTopologyLocal(const UpdateReplicaTopologyArg& arg);
  Status BroadcastReplicaTopology(const UpdateReplicaTopologyArg& arg);
  UpdateReplicaTopologyArg ReplicaTopologyUpdate();
  void HandleTakeoverReplicaSlot(const TakeoverReplicaSlotArg& request,
                                 TakeoverReplicaSlotReply* reply);
  void HandleFailComputeNode(const FailComputeNodeArg& request,
                             FailComputeNodeReply* reply);
  void DeferFailComputeNode(const FailComputeNodeArg& request,
                            FailComputeNodeReply* reply,
                            XzGrpcDeferredCompletion completion);
  Status OpenReplacementSlot(int slot, uint32_t node_id, uint64_t epoch,
                             bool fresh, TakeoverReplicaSlotReply* reply);
  Status OrchestrateTakeoverReplicaSlot(int slot, uint32_t node_id,
                                        uint64_t epoch, bool fresh,
                                        TakeoverReplicaSlotReply* reply);
  Status ReplayReplicaSlotAfterTakeover(const SlotOwnerPeer& owner,
                                        uint64_t recovered);
  std::map<int, std::unique_ptr<Env>> slot_envs_;
  std::map<int, std::shared_ptr<ReplicaSlotOwner>> replica_slots_;
  std::vector<std::pair<int, std::weak_ptr<ReplicaSlotOwner>>>
      retired_replica_slots_;
  friend struct SlotCopyTestPeer;
  friend struct StagedAddL0TestPeer;
  friend struct DbCompactionState;
  struct SlotCopyState {
    bool WaitForSlotCompactionIdle(int slot, int timeout_sec) const;
    struct AllocatorReset {
      uint64_t storage_generation;
      std::vector<spdk_env::SlotMemberReplace> members;

      bool operator==(const AllocatorReset&) const = default;
    };
    std::mutex replacement_mu;
    std::optional<AllocatorReset> allocator_reset;
    std::mutex copy_mu;
    std::condition_variable copy_cv;
    std::mutex cleanup_mu;
    std::atomic<uint64_t> rebind_generation{0};
    std::atomic<size_t> active_compactions{0};
    size_t active = 0;
    bool paused = false;
    bool rebound = false;
  };
  struct SlotCompactionGuard {
    explicit SlotCompactionGuard(SlotCopyState* state = nullptr);
    ~SlotCompactionGuard();
    SlotCompactionGuard(SlotCompactionGuard&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)) {}
    SlotCompactionGuard& operator=(SlotCompactionGuard&& other) noexcept;
    SlotCompactionGuard(const SlotCompactionGuard&) = delete;
    SlotCompactionGuard& operator=(const SlotCompactionGuard&) = delete;

   private:
    SlotCopyState* state_;
  };
  SlotCompactionGuard AcquireSlotCompactionGuard(int slot);
  bool WaitForSlotCompactionIdle(int slot, int timeout_sec) const;
  bool NormalizeAddReplicaMembers(AddReplicaArg* arg) const;
  bool PrepareFileEnvForAddReplica(const AddReplicaArg& arg);
  bool RebindAddReplicaLocal(const AddReplicaArg& arg);
  class SlotActiveCopyGuard {
   public:
    explicit SlotActiveCopyGuard(SlotCopyState& state);
    ~SlotActiveCopyGuard();
    SlotActiveCopyGuard(SlotActiveCopyGuard&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)) {}
    SlotActiveCopyGuard(const SlotActiveCopyGuard&) = delete;
    SlotActiveCopyGuard& operator=(const SlotActiveCopyGuard&) = delete;
    bool acquired() const { return state_ != nullptr; }

   private:
    SlotCopyState* state_ = nullptr;
  };
  std::vector<SlotActiveCopyGuard> AcquireReplicaCopySources(
      int target_slot, std::vector<int>* sources);
  bool PauseAndDrainReplicaCopiesForSlot(int slot);
  static bool PauseAndDrainReplicaCopies(SlotCopyState& state, int timeout_sec);
  void ResumeReplicaCopiesForSlot(int slot);
  uint64_t SlotRebindGeneration(int slot) const {
    return slot_copy_state_.at(slot).rebind_generation.load(
        std::memory_order_acquire);
  }
  static void DeallocateReplicaSstBlocks(
      SlotCopyState& state, int slot, uint64_t storage_generation,
      std::vector<spdk_env::BlockReturnExtent>& extents, Env* env);
  static void SettleSubworkOutput(Env* env, SlotCopyState& state,
                                  const std::set<CompactionAttempt>& attempts,
                                  bool takeover, CompactionAttempt attempt,
                                  SubworkOutputReceipt& receipt,
                                  SettleSurvivingExecutorOutputsReply* reply);
  static Status SettleSstCopyOutput(Env* env, SlotCopyState& state,
                                    const SstCopyOutputKey& key, bool live,
                                    SstCopyOutputReceipt& receipt,
                                    SettleSurvivingExecutorOutputsReply* reply);
  static Status ReclaimReplicaSst(
      SlotCopyState& state, int slot, uint64_t storage_generation,
      const spdk_env::BlobfsDistributedFileMeta& meta,
      std::vector<spdk_env::BlockReturnExtent>& extents, Env* env);
  Status ReclaimReplicaSst(int slot, uint64_t storage_generation,
                           const spdk_env::BlobfsDistributedFileMeta& meta,
                           std::vector<spdk_env::BlockReturnExtent>& extents,
                           Env* env);
  std::map<int, SlotCopyState> slot_copy_state_;
  std::mutex replica_sst_pool_mu_;
  std::unique_ptr<threadpool::ThreadPool> replica_sst_pool_;
  std::atomic<bool> replica_sst_pool_stopping_{false};
  std::atomic<uint64_t> replica_flush_registered_files_{0};
  std::atomic<uint64_t> replica_sst_prepared_files_{0};
  std::atomic<uint64_t> replica_sst_prepared_bytes_{0};
  std::atomic<uint64_t> replica_sst_prepare_failures_{0};
  // Module 7: compute-node mesh. Peers are every OTHER compute node (main +
  // secondaries), ordered by physical node id ascending, self excluded. Used
  // to dispatch DoSubCompactionGroup when this process is the manager:
  // exec_clients[1..] map onto this vector (index 0 means "run locally").
  std::vector<XzxzClient<XzxzServiceTest, kHighParallelChannelCnt>*>
      grpc_to_peer_compute_;
  std::vector<uint32_t> peer_compute_ids_;
  // Physical id of this compute process (module 7); copied from
  // versions_->self_node_id_ at Open so RPC threads never touch VersionSet.
  std::atomic<uint32_t> self_compute_id_{0};
  // Called during Open with DBImpl::mutex_ held on main (single-threaded on
  // clients); the annotation mirrors AllocateFileNumberImpl's unlock pattern.
  NO_THREAD_SAFETY_ANALYSIS void ConnectComputeMesh(const Options& raw_options);
  NO_THREAD_SAFETY_ANALYSIS void ConnectSlotOwners(const Options& raw_options);
  Status OpenOwnedReplicaSlots();
  std::shared_ptr<ReplicaSlotOwner> GetReplicaSlotOwner(int slot) const;
  void RetireMemReplicaForSlot(int slot, int source_index, uint64_t mem_seq,
                               uint64_t config_epoch, uint64_t source_boot_inc);
  static void RetireLocalMemReplica(
      const RetireReplicaMemArg& request, ProcessIdentity self,
      const std::vector<uint32_t>& compute_nodes, int slot_stride,
      std::vector<std::map<uint64_t, ReplicatedMemGroups<TmpMemData>>>& shards,
      pthread_spinlock_t* locks, RetireReplicaMemReply* reply);
  static constexpr int kAllMemReplicaSlots = -1;
  struct ReplicaMemRetirementCallbacks {
    std::mutex mutex;
    DBImpl* db = nullptr;
  };
  std::shared_ptr<ReplicaMemRetirementCallbacks>
      replica_mem_retirement_callbacks_;
  std::set<ProcessIdentity> SurvivingCompletionHolders();
  void RefreshSurvivingCompletionHoldersLocked()
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  static std::optional<SourceTableFlush> InstalledSourceTableFlush(
      const LazyAppendLogArg& arg, ProcessIdentity self,
      const std::vector<uint32_t>& followers);
  static void AddSourceTableCompletion(VersionEdit* edit,
                                       const SourceTableFlush& flush,
                                       const SlotOwners& owners,
                                       std::set<ProcessIdentity> holders);
  static AddL0Arg MakeAddL0Request(const VersionEditLight& vel,
                                   const SourceTableFlush& flush,
                                   uint64_t stream_epoch, int slot,
                                   uint64_t owner_epoch);
  void RecordSourceTableRetirement(const SourceTableKey& key,
                                   ProcessIdentity expected,
                                   const RetireReplicaMemReply& reply);
  void SettleSourceTableSlot(int slot, int source_index, uint64_t mem_seq,
                             uint64_t config_epoch, uint64_t source_boot_inc,
                             SlotAddL0ObligationState state);
  void RetireSettledSourceTable(const SourceTableFlush& flush);
  void RetrySourceTableRetirementsLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::set<SourceTableKey> retry_source_table_retirements_ GUARDED_BY(mutex_);
  void TakeRemovedAddL0Locked(const SlotOwners& owners,
                              std::vector<StagedAddL0Obligation>* released)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  uint64_t acked_mem_seq_ GUARDED_BY(mutex_) = 0;
  std::set<uint64_t> consumed_flushes_ GUARDED_BY(mutex_);
  void NoteConsumedFlushLocked(uint64_t mem_seq)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  // Module 7 (S5): test-only shadow planner (default off). Read-only pick on
  // this secondary's mirror + index/reuse/split digest, printed as elsm_shadow.
  NO_THREAD_SAFETY_ANALYSIS void MaybeShadowPlan();
  NO_THREAD_SAFETY_ANALYSIS void CompactionWorkerBody(void* arg);
  uint64_t shadow_last_watermark_ = 0;
  std::atomic<int> shadow_pending_{0};
  // Module 7 (S5): snapshot of Options::enable_shadow_planner read at Open.
  bool enable_shadow_planner_ = false;

#ifdef REPLICA_MEM
  // MemTable replicas: the write path briefly locks to enqueue and notify;
  // ReplicaSenderLoop serializes and sends WriteRpt asynchronously.
  struct ReplicaTarget {
    uint32_t node_id = 0;
    int target_slot = 0;
    high_parallel_client_type* client = nullptr;
  };
  struct ReplicaMemBinding {
    uint64_t config_epoch = 0;
    uint64_t source_boot_inc = 0;
    uint64_t writer_generation = 0;
    uint64_t wal_file_number = 0;
    // Flight IDs are assigned by the single replica sender.
    mutable std::atomic<uint64_t> next_batch_id{1};
    // Guarded by replica_send_mu_: queued or in-flight WriteRpt batches.
    mutable uint64_t pending_batches = 0;
    std::vector<ReplicaTarget> targets;
  };
  struct ReplicaFlight {
    int remaining = 0;
    DBImpl* db = nullptr;
    uint64_t inflight_bytes = 0;
    int rpc_fanout = 0;
    std::shared_ptr<const ReplicaMemBinding> binding;
    uint64_t batch_count = 0;
  };
  struct ReplicaPendingBatch {
    std::string data;
    uint64_t mem_seq = 0;
    uint64_t which_node = 0;
    std::shared_ptr<const ReplicaMemBinding> binding;
  };

  static constexpr int kReplicaCoalesceMin = 8;
  static constexpr int kReplicaCoalesceUs = 1000;
  std::mutex replica_send_mu_;
  std::condition_variable replica_send_cv_;
  std::deque<ReplicaPendingBatch> replica_pending_;
  int replica_inflight_ = 0;
  uint64_t replica_inflight_bytes_ = 0;
  class ReplicaMemBindings {
   public:
    void Bind(uint64_t mem_seq,
              std::shared_ptr<const ReplicaMemBinding> binding) {
      refs_.emplace(mem_seq, std::move(binding));
    }

    std::shared_ptr<const ReplicaMemBinding> Find(uint64_t mem_seq) const {
      const auto entry = refs_.find(mem_seq);
      return entry == refs_.end() ? nullptr : entry->second;
    }

    void Retire(uint64_t mem_seq) { refs_.erase(mem_seq); }

   private:
    std::unordered_map<uint64_t, std::shared_ptr<const ReplicaMemBinding>>
        refs_;
  };
  ReplicaMemBindings replica_mem_binding_refs_;
  std::atomic<uint64_t> replica_config_epoch_{1};
  bool replica_sender_exit_ = false;
  bool replica_sender_started_ = false;
  std::thread replica_sender_thread_;

  void StartReplicaSender();
  void StopReplicaSender();
  void ReplicaSenderLoop();
  std::shared_ptr<const ReplicaMemBinding> BindReplicaMemTable(
      MemTable* mem, uint64_t generation, uint64_t wal);
  void RetireReplicaMemBinding(uint64_t mem_seq);
  void WaitReplicaMemFlushed(uint64_t mem_seq, uint64_t flush_epoch);
  std::vector<ReplicaTarget> ReplicaTargets(
      uint32_t source, const ReplicaMemBinding& binding) const;
  void EnqueueReplicaBatch(std::string batch, uint64_t mem_seq,
                           uint64_t which_node);
  void FireReplicaFlight(std::vector<std::string> batches, uint64_t mem_seq,
                         uint64_t which_node,
                         std::shared_ptr<const ReplicaMemBinding> binding,
                         uint64_t inflight_bytes);
  void DrainReplicaPendingLocked(
      std::vector<
          std::tuple<std::vector<std::string>, uint64_t, uint64_t,
                     std::shared_ptr<const ReplicaMemBinding>, uint64_t>>* out);
  static void OnReplicaFlightDone(void* arg);
#endif

  ClientType type;
  RpcObjectRegistry rpc_objects_;
  SessionLeases sessions_ GUARDED_BY(mutex_);
  void ReclaimSessionLocked(uint64_t id, std::vector<void*>* cursors)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  std::optional<Status> PollReplicationLocked()
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  size_t timed_poll_waiters_ GUARDED_BY(mutex_) = 0;
  boost::lockfree::queue<LazyAppendLogArg*> pending_apply_edit_queue{4096};
  boost::lockfree::queue<LazyAppendLogArg*> ordered_pending_apply_queue_{4096};
  std::atomic<int> pending_edit_count_{0};
  size_t active_edit_appliers_ GUARDED_BY(mutex_) = 0;
  WalRetentionByOwner wal_retention_by_owner_ GUARDED_BY(mutex_);
  std::atomic<uint64_t> storage_freeze_transition_id_{0};
  std::vector<std::shared_ptr<PendingEditControlCompletion>>
      pending_edit_control_completions_ GUARDED_BY(mutex_);
  void CompletePendingEditControlWaitersLocked(const Status& status)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void CancelPendingEditControlWaitersLocked(const Status& status)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void RestoreHandoffPinsLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void InvalidateWalRetentionPinsLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);

 public:
  std::unique_ptr<VersionEditOutbox> ordered_outbox_;
  // copy consumer group keeps its own gapless subsequence and outbox so
  // batch-threshold semantics stay intact (spec §1.6).
  std::unique_ptr<VersionEditOutbox> ordered_outbox_copy_;
  std::unique_ptr<VersionEditStream> ordered_stream_;
  void InitFollowerPropagationWatermarks(uint64_t watermark)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  // per-copy acked watermark on main (copy slot -> watermark)
  std::map<int, uint64_t> copy_acked_watermark_;
  RpcObjectHandle active_copy_sync_;
  uint64_t active_copy_edit_id_ = 0;
  // bounded send window on main
  static constexpr size_t kOrderedSendWindow = 1000;
  static constexpr size_t kPendingObsoleteMax = 10000;
  struct PendingObsoleteEdit {
    uint64_t edit_id = 0;
    // P5: file numbers only (level is irrelevant for the reclaim pin);
    // vector beats a red-black tree set for both copy and iteration.
    std::vector<uint64_t> deleted_file_numbers;
  };
  mutable size_t pending_obsolete_last_alarm_size_ = 0;
  // R9: serializes RecoverVersion snapshots against version installs so
  // the reported (files, latest_edit_id) pair is always consistent.
  std::mutex install_gate_;
  uint64_t last_completed_client_edit_id_ = 0;
  uint64_t last_broadcast_edit_id_ = 0;
  // R10: commit-path backpressure; propagation worker notifies on ACK.
  std::condition_variable commit_window_cv_;
  // P7: deferred ordered args (id > watermark+1), keyed by edit_id.
  // Guarded by mutex_; re-queued by the watermark-advance hook below.
  std::map<uint64_t, LazyAppendLogArg*> deferred_ordered_;
  void RequeueDeferredUnlocked(uint64_t applied_id);
  // Follower/copy ordered apply. It is the only writer of the applied
  // watermark, so it runs on its own thread and takes mutex_ blocking: the
  // env bg thread can be inside a long flush or data-block copy, and RPC
  // handlers must reply without waiting for the mutex at all.
  // ordered_apply_started_ is written once under mutex_ during Recover.
  std::mutex ordered_apply_mu_;
  std::condition_variable ordered_apply_cv_;
  std::atomic<bool> ordered_apply_exit_{false};
  std::atomic<bool> ordered_apply_wakeup_{false};
  std::atomic<bool> ordered_apply_started_{false};
  std::thread ordered_apply_thread_;
  void StartOrderedApplyWorker();
  void OrderedApplyLoop();
  void WakeOrderedApplyWorker();

  std::thread main_edit_apply_thread_;
  std::mutex main_edit_apply_mu_;
  std::condition_variable main_edit_apply_cv_;
  std::atomic<bool> main_edit_apply_started_{false};
  bool main_edit_apply_wakeup_ = false;
  std::atomic<bool> main_edit_apply_exit_{false};
  void ScheduleMainEditApply() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void WakeMainEditApplyWorker();
  void MainEditApplyLoop();

  struct OrderedReportWaiter {
    uint64_t target_id;
    ReportVersionEditPbReply* resp;
    XzGrpcDeferredCompletion completion;
  };
  // Never acquire mutex_ or invoke a completion while holding this mutex.
  std::mutex ordered_report_waiters_mu_;
  std::vector<OrderedReportWaiter> ordered_report_waiters_;
  bool ordered_report_waiters_closed_ = false;
  void NotifyOrderedReportWaiters(uint64_t applied_wm, bool drain_all);
  void CloseOrderedReportWaiters();
  // R4/R7: unfinished propagation items — observed by the post-load idle
  // barrier so YCSB run never starts against a lagging follower stream.
  std::atomic<uint64_t> ordered_edit_inflight_{0};
  std::deque<PendingObsoleteEdit> pending_obsolete_edits_;
  // deletions carried by the copy-group stream; reclaim waits for both.
  std::deque<PendingObsoleteEdit> pending_obsolete_edits_copy_;
  static void CollectObsoleteEdits(std::deque<PendingObsoleteEdit>& edits,
                                   uint64_t min_watermark,
                                   std::set<std::string>& candidates,
                                   std::set<uint64_t>& live);
  // Survivor pins protect metadata only. Each holder reports its own live
  // blocks.
  struct TakeoverFilePins {
    CollectProtectedBlocksArg request;
    std::set<uint64_t> files;
    static void Collect(VersionSet& versions, std::set<uint64_t> pending,
                        CollectProtectedBlocksReply* reply);
    void Update(const std::vector<CollectProtectedBlocksReply>& replies,
                bool initial);
    void AddLiveFiles(std::set<uint64_t>& live) const {
      live.insert(files.begin(), files.end());
    }
  } takeover_file_pins_ GUARDED_BY(mutex_);
  std::set<std::string> obsolete_file_candidates_ GUARDED_BY(mutex_);
  std::unordered_map<std::string, int64_t> log_owner_cache_ GUARDED_BY(mutex_);
  uint64_t last_swept_manifest_number_ GUARDED_BY(mutex_) = 0;
  struct ObsoleteDirectorySweep {
    bool Needed(int slot) const { return slot != swept_slot; }
    void MarkComplete(int slot) { swept_slot = slot; }

   private:
    int swept_slot = -1;
  } obsolete_directory_sweep_ GUARDED_BY(mutex_);
  bool obsolete_files_initialized_ GUARDED_BY(mutex_) = false;
  bool obsolete_files_running_ GUARDED_BY(mutex_) = false;
  struct StagedDurableEdit {
    LazyAppendLogArg* arg;
    Version* version;
    VersionEditLight payload;
    SlotOwners targets;
    std::optional<SourceTableFlush> source;
    uint64_t sealed_vt;
    uint32_t owner_id = 0;
    size_t owner = 0;
    uint64_t previous_main_wal = 0;
    uint64_t installed_main_wal = 0;
    uint64_t previous_client_floor = 0;
    uint64_t client_wal_floor = 0;
    std::optional<WalRetentionPin> release_pin;

    static bool ShouldSync(const LazyAppendLogArg& arg, bool shutdown,
                           bool frozen, int pending, size_t staged,
                           size_t bytes);
    bool IsAddL0() const;
    Status PrepareWal(const VersionSet& versions,
                      const WalRetentionByOwner& pins, uint64_t transition);
    bool InstallWal(
        OwnerSequenceHistory& sequences, WalRetentionByOwner& pins,
        const std::function<void(uint64_t, int64_t)>& obsolete) const;
    using Visit = std::function<void(const StagedDurableEdit&)>;
    static void FinishPublishedLocked(
        port::Mutex* mu, const std::vector<StagedDurableEdit>& batch,
        uint64_t& completed, uint64_t& broadcast, const Visit& pin,
        const Visit& install, const std::function<void()>& propagate,
        const Visit& deliver) EXCLUSIVE_LOCKS_REQUIRED(mu);
    Status Complete(const Status& status, uint64_t durable_edit_id);
    static Status Publish(const std::vector<StagedDurableEdit>& batch,
                          const VersionSet& versions, VersionEditOutbox& outbox,
                          std::deque<PendingObsoleteEdit>& obsolete);
  };
  std::vector<StagedDurableEdit> staged_edits_ GUARDED_BY(mutex_);
  Status CoverManifestLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void FinishManifestBatchLocked(const Status& status)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void FailFlushLocked(CompactMemTableCallbackArg* cb)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void FinishInstalledEditLocked(const StagedDurableEdit& staged,
                                 bool* need_copy_flush)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void FinishLocalCompactionLocked(CompactionCallBackArg* cb, bool installed)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  bool obsolete_manifest_needs_sync_ GUARDED_BY(mutex_) = false;

  static void EnsureOrderedOutboxLocked(
      std::unique_ptr<VersionEditOutbox>& outbox);
  void EnsureOrderedStreamLocked();
  uint64_t GetMinAckedWatermarkLocked() const;
  uint64_t GetMinCopyAckedWatermarkLocked() const;
  void HandleReportVersionEditPb(const ReportVersionEditPbArg& req,
                                 ReportVersionEditPbReply* resp,
                                 XzGrpcDeferredCompletion completion);

  // Copy replication sync runs off the bg apply path so sync_signal.Wait()
  // and SyncVersion RPCs cannot stall imm retirement or pending-edit drain.
  struct CopySyncBatch {
    std::vector<std::pair<int, FileMetaData>> new_files;
    std::set<std::pair<int, uint64_t>> deleted_files;
    bool shutting_down_sync = false;
    bool flush_after_failover = false;
    uint64_t epoch = 0;
    // Pinned where the batch is built, because a batch can sit in the queue for
    // seconds waiting on the previous one. Compaction keeps retiring files in
    // that window, so the version current at run time no longer covers
    // new_files and the copy would read an SST this node already deleted.
    Version* version = nullptr;
  };
  std::mutex copy_sync_mu_;
  std::condition_variable copy_sync_cv_;
  std::deque<CopySyncBatch*> copy_sync_queue_;
  std::atomic<size_t> copy_sync_batches_{0};
  std::atomic<bool> copy_sync_awaiting_ack_{false};
  std::atomic<bool> copy_sync_staged_{false};
  std::atomic<bool> copy_sync_exit_{false};
  bool copy_sync_started_ = false;
  std::thread copy_sync_thread_;
  void StartCopySyncWorker();
  void FlushPendingCopyBatchLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void EnqueueCopySyncBatch(CopySyncBatch* batch);
  void DropQueuedCopySyncBatches() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void CopySyncLoop();
  void RunCopySyncBatch(CopySyncBatch* batch);
  bool copy_sync_flush_after_failover_ = false;

  struct FollowerPropagation {
    FollowerEditProgress progress;
    std::unique_ptr<AsyncClientCallBaseWithType<ReportVersionEditPbReply>> call;
    std::chrono::steady_clock::time_point retry_at{};
    bool missing_history_reported = false;
    XzGrpcPeerCancellation* cancellation = nullptr;

    void CancelIfOffline(bool live) {
      if (!live && call) call->TryCancel();
    }
  };
  template <typename IsLive>
  static uint64_t MinFollowerWatermark(
      uint64_t published, const std::vector<FollowerPropagation>& followers,
      IsLive is_live) {
    for (size_t i = 0; i < followers.size(); ++i) {
      if (is_live(i))
        published =
            std::min(published, followers[i].progress.acked_watermark());
    }
    return published;
  }

  template <typename IsLive>
  static bool FollowerWindowFull(
      uint64_t next, const std::vector<FollowerPropagation>& followers,
      IsLive is_live) {
    for (size_t i = 0; i < followers.size(); ++i) {
      if (is_live(i) &&
          followers[i].progress.WindowFull(next, kOrderedSendWindow)) {
        return true;
      }
    }
    return false;
  }

  std::vector<FollowerPropagation> follower_propagation_;
  std::unique_ptr<grpc::CompletionQueue> propagation_cq_;
  grpc::Alarm propagation_wake_;
  bool propagation_wake_pending_ = false;
  bool propagation_exit_ = false;
  std::thread propagation_thread_;
  void StartPropagationWorker() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void WakePropagationLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void StopPropagationLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void UpdateFollowerPropagationLocked() EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void PropagationLoop();
  bool IsComputeFollowerLive(size_t client_idx) const;
  bool IsComputeNodeExplicitlyLive(uint32_t node_id) const;

  struct ExportedVersionPin {
    RpcObjectHandle handle;
    ProcessIdentity recipient;
  };
  std::map<uint64_t, std::vector<ExportedVersionPin>> remote_pins_;
  std::unordered_map<RpcObjectHandle, std::pair<uint64_t, size_t>,
                     RpcObjectHandleHash>
      pin_index_;
  void RememberRemotePin(uint64_t edit_id, size_t follower_idx,
                         const RpcObjectHandle& handle)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  RpcObjectHandle LookupRemotePin(uint64_t edit_id, size_t follower_idx)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void ForgetRemotePinLocked(const RpcObjectHandle& handle)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  void UnrefPinnedVersion(const RpcObjectHandle& handle);

  std::mutex pin_release_mu_;
  std::condition_variable pin_release_cv_;
  std::deque<RpcObjectHandle> pin_release_queue_;
  std::atomic<bool> pin_release_exit_{false};
  bool pin_release_started_ = false;
  std::thread pin_release_thread_;
  void StartRemotePinReleaseWorker();
  void RemotePinReleaseLoop();

  std::set<std::pair<int, uint64_t>> deleted_files_until_last_sync{};
  std::vector<std::pair<int, FileMetaData>> new_files_unitl_last_sync{};

  class CopySyncSignal {
   public:
    void Wait() {
      std::unique_lock lock(mu_);
      ready_.wait(lock, [&] { return available_; });
      available_ = false;
    }

    bool WaitForMs(int milliseconds) {
      std::unique_lock lock(mu_);
      if (!ready_.wait_for(lock, std::chrono::milliseconds(milliseconds),
                           [&] { return available_; }))
        return false;
      available_ = false;
      return true;
    }

    void Notify() {
      std::lock_guard lock(mu_);
      available_ = true;
      ready_.notify_one();
    }

   private:
    std::mutex mu_;
    std::condition_variable ready_;
    bool available_ = false;
  } sync_signal;
  std::atomic<uint64_t> sync_ok_node_cnt{};

  threadpool::ThreadPool thread_pool;

  threadpool::ThreadPool sub_compaction_parallel_worker;

  int max_background_compaction_cnt;

  struct ReshardFgBlockSlot {
    std::atomic<uint64_t> generation{0};
    std::atomic<uint64_t> start_mono_ns{0};
    std::atomic<uint64_t> drain_done_mono_ns{0};
    std::atomic<uint64_t> seal_done_mono_ns{0};
    std::atomic<uint64_t> start_rt_ns{0};
    std::atomic<uint64_t> end_rt_ns{0};
    std::atomic<uint64_t> block_us{0};
    std::atomic<uint64_t> drain_us{0};
    std::atomic<uint64_t> seal_us{0};
    std::atomic<uint64_t> publish_us{0};
  };
  static constexpr size_t kReshardFgBlockSlots = 16;
  ReshardFgBlockSlot fg_block_slots_[kReshardFgBlockSlots];

  WriteFirstSharedLock change_range_mutex;
  ReshardWindows windows_;
  PublishRecords retained_publish_records_ GUARDED_BY(mutex_);
  std::mutex checkpoint_mu_;
  int32_t checkpoint_version_ = -1;
  std::shared_ptr<const RoutingCheckpointTracker> persisted_checkpoint_ =
      std::make_shared<RoutingCheckpointTracker>();
  Status PersistWindow(ActiveReshardWindow& window, bool cancelled);
  Status StoreCheckpoint(std::shared_ptr<RoutingCheckpointTracker> next);

  template <class Request>
  void AttachCoverage(Request& request) const {
    auto checkpoint = std::atomic_load(&persisted_checkpoint_);
    request.set_checkpoint_covered_prefix(checkpoint->settled_prefix_window_id);
    for (auto id : checkpoint->settled_window_ids)
      request.add_checkpoint_covered_windows(id);
  }
  OwnerSequenceHistory owner_sequences_ GUARDED_BY(mutex_);
  uint64_t reshard_completed_ = 0;
  std::atomic<bool> resharding_closing_{false};
  RoutingCache routing_cache_;
  std::vector<NodeWrapper> all_nodes;
  std::unique_ptr<threadpool::ThreadPool> reshard_workers_;
  std::mutex sample_mu_;
  ReshardPlannerState reshard_planner_;
  struct CompletedTask {
    uint64_t dag_id;
    size_t task_id;
    ReshardWindowOutcome outcome;
  };
  std::deque<CompletedTask> completed_tasks_;
  std::atomic<bool> planning_active_{false};
  std::atomic<bool> dag_active_{false};
  std::condition_variable round_ready_;
  std::thread planner_thread_;
  bool planner_stop_ = false;
  std::vector<std::unique_ptr<std::atomic<int>>> doing_compaction;
  std::thread obsolete_files_thread_;
  std::mutex obsolete_files_mu_;
  std::condition_variable obsolete_files_cv_;
  bool obsolete_files_requested_ = false;
  bool obsolete_files_exit_ = false;

  struct PrecreatedSstFile {
    uint64_t number = 0;
    WritableFile* file = nullptr;
  };
  std::deque<PrecreatedSstFile> sst_file_pool_;
  std::mutex sst_file_pool_mu_;
  std::condition_variable sst_file_pool_cv_;
  std::thread sst_precreate_thread_;
  bool sst_precreate_exit_ = false;

  union {
    spdk_env::XzDK xzdk;
  };
  std::unique_ptr<spdk_env::XzDK,
                  decltype([](spdk_env::XzDK* p) { std::destroy_at(p); })>
      xzdk_lifetime_;
  Env* const spdk_env_;

  std::atomic<int> active_client_cnt{0};
  int compute_node_topology_cnt_ = 0;
  std::atomic<uint64_t> subcompaction_assign_round_{0};
  std::vector<std::unique_ptr<std::atomic<uint64_t>>> subcompaction_dispatched_;
  std::vector<std::unique_ptr<std::atomic<uint64_t>>> subcompaction_completed_;
  void ChangeActiveComputeNodeCnt(int new_cnt) override;
};

struct DbCompactionState final : CompactionState {
  using CompactionState::CompactionState;
  DBImpl::SlotCompactionGuard slot_guard;
};

// Sanitize db options.  The caller should delete result.info_log if
// it is not equal to src.info_log.
Options SanitizeOptions(const std::string& db,
                        const InternalKeyComparator* icmp,
                        const InternalFilterPolicy* ipolicy,
                        const Options& src);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_DB_IMPL_H_
