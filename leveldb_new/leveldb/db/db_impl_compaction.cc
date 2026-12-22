// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/builder.h"
#include "db/compaction_io_gate.h"
#include "db/compaction_io_probe.h"
#include "db/subcompact_io_tune.h"
#include "db/compaction_schedule.h"
#include "db/compaction_plan_digest.h"
#include "db/planner_shard.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "db/test_defines.h"
#include "db/tombstone_gc.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/xz_ib_wrap.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_arg_struct.h"
#include "distributed_env_util/xz_rpc_while_thread.h"
#include "distributed_env_util/xz_type_cast.h"
#include "distributed_env_util/xz_wait_simple_rpc.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/table.h"
#include "leveldb/table_builder.h"
#include "leveldb/table_builder_async.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "rte_memcpy.h"
#include "table/block.h"
#include "table/block_builder.h"
#include "table/format.h"
#include "table/merger.h"
#include "table/two_level_iterator.h"
#include "thread_pool.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <gsl/assert>
#include <gsl/gsl>
#include <memory>
#include <map>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

namespace {
inline void DataBlockMetaLight2DataBlockMetaPb(
    const DataBlockMetaLight& data_block_meta_light,
    DataBlockMetaPb* data_block_meta_pb) {
  for (int i = 0; i < data_block_meta_light.offset.size(); ++i) {
    data_block_meta_pb->add_offset_list(data_block_meta_light.offset[i]);
    data_block_meta_pb->add_size_list(data_block_meta_light.size[i]);
  }
}

inline void DataBlockMetaPb2DataBlockMetaLight(
    const DataBlockMetaPb& data_block_meta_pb,
    DataBlockMetaLight* data_block_meta_light) {
  data_block_meta_light->offset.clear();
  data_block_meta_light->size.clear();
  for (int i = 0; i < data_block_meta_pb.offset_list_size(); ++i) {
    data_block_meta_light->offset.emplace_back(
        data_block_meta_pb.offset_list(i));
    data_block_meta_light->size.emplace_back(data_block_meta_pb.size_list(i));
  }
}
}  // namespace

std::mutex sub_compaction_slot_mu;
std::condition_variable sub_compaction_slot_cv;
int sub_compaction_slots_in_use = 0;

class SubCompactionSlotGuard {
 public:
  SubCompactionSlotGuard() {
    std::unique_lock<std::mutex> lk(sub_compaction_slot_mu);
    sub_compaction_slot_cv.wait(lk, [] {
      return sub_compaction_slots_in_use <
             config::kMaxConcurrentSubCompactionTasksPerNode;
    });
    ++sub_compaction_slots_in_use;
  }
  ~SubCompactionSlotGuard() {
    {
      std::lock_guard<std::mutex> lk(sub_compaction_slot_mu);
      --sub_compaction_slots_in_use;
    }
    sub_compaction_slot_cv.notify_one();
  }
};

void SubCompactionMeta2DoSubCompactionArg(
    const SubCompactionMeta& sub_compaction_meta, DoSubCompactionArg* arg) {
  for (const auto& data_block_list : sub_compaction_meta.data_blocks) {
    auto* out_list = arg->add_data_block_list_list();
    for (const auto& data_block : data_block_list) {
      DataBlockMetaLight2DataBlockMetaPb(data_block,
                                         out_list->add_data_block_list());
    }
  }
  arg->set_min_internal_key_include(
      sub_compaction_meta.min_internal_key_include);
  arg->set_max_internal_key_not_include(
      sub_compaction_meta.max_internal_key_not_include);
  arg->set_input_level(sub_compaction_meta.input_level);
  arg->set_output_level(sub_compaction_meta.output_level);
  arg->set_preserve_tombstones(sub_compaction_meta.preserve_tombstones);
  arg->set_storage_slot(sub_compaction_meta.storage_slot);
  arg->mutable_reuse_gap_starts()->Assign(
      sub_compaction_meta.reuse_gap_starts.begin(),
      sub_compaction_meta.reuse_gap_starts.end());
}

void FillSubcompactionGroupBatches(const std::vector<SubCompactionMeta>& tasks,
                                   uint64_t min_seq, int task_begin,
                                   int task_count, int max_bytes,
                                   std::vector<SubcompactionGroupBatch>* out) {
  if (out == nullptr || task_count <= 0 || task_begin < 0) {
    return;
  }
  const int n = static_cast<int>(tasks.size());
  if (task_begin >= n) {
    return;
  }
  if (task_begin + task_count > n) {
    task_count = n - task_begin;
  }
  if (max_bytes <= 0) {
    max_bytes = kDoSubCompactionGroupMaxBytes;
  }
  SubcompactionGroupBatch cur;
  cur.task_begin = task_begin;
  size_t bytes = 0;
  for (int j = 0; j < task_count; ++j) {
    DoSubCompactionArg darg;
    darg.set_min_seq(min_seq);
    SubCompactionMeta2DoSubCompactionArg(
        tasks[static_cast<size_t>(task_begin + j)], &darg);
    const size_t arg_size = darg.ByteSizeLong();
    if (cur.task_count > 0 &&
        bytes + arg_size > static_cast<size_t>(max_bytes)) {
      out->push_back(std::move(cur));
      cur = SubcompactionGroupBatch{};
      cur.task_begin = task_begin + j;
      bytes = 0;
    }
    cur.arg.add_do_sub_compaction_arg_list()->Swap(&darg);
    cur.task_count += 1;
    bytes += arg_size;
  }
  if (cur.task_count > 0) {
    out->push_back(std::move(cur));
  }
}

void DoSubCompactionArg2SubCompactionMeta(
    const DoSubCompactionArg& arg, SubCompactionMeta* sub_compaction_meta) {
  sub_compaction_meta->data_blocks.clear();
  for (int i = 0; i < arg.data_block_list_list_size(); ++i) {
    std::vector<DataBlockMetaLight> data_block_list;
    data_block_list.reserve(arg.data_block_list_list(i).data_block_list_size());
    for (int j = 0; j < arg.data_block_list_list(i).data_block_list_size();
         ++j) {
      DataBlockMetaLight data_block;
      DataBlockMetaPb2DataBlockMetaLight(
          arg.data_block_list_list(i).data_block_list(j), &data_block);
      data_block_list.emplace_back(std::move(data_block));
    }
    sub_compaction_meta->data_blocks.emplace_back(std::move(data_block_list));
  }
  sub_compaction_meta->min_internal_key_include =
      arg.min_internal_key_include();
  sub_compaction_meta->max_internal_key_not_include =
      arg.max_internal_key_not_include();
  sub_compaction_meta->input_level = arg.input_level();
  sub_compaction_meta->output_level = arg.output_level();
  sub_compaction_meta->preserve_tombstones = arg.preserve_tombstones();
  sub_compaction_meta->storage_slot = arg.storage_slot();
  sub_compaction_meta->reuse_gap_starts.assign(arg.reuse_gap_starts().begin(),
                                               arg.reuse_gap_starts().end());
}
void DBImpl::DoSubCompactionGroupRpc(const DoSubCompactionGroupArg& request,
                                     DoSubCompactionGroupReply* response) {
  if (request.do_sub_compaction_arg_list().empty()) return;
  const auto& first = request.do_sub_compaction_arg_list(0);
  const ExecutorOwner manager{first.manager_node_id(),
                              first.manager_boot_inc()};
  const CompactionAttempt attempt{first.job_id(), first.attempt()};
  const int slot = first.storage_slot();
  if (attempt.first == 0 || attempt.second == 0 ||
      !slot_copy_state_.contains(slot)) {
    response->set_executor_unavailable(true);
    return;
  }
  for (const auto& task : request.do_sub_compaction_arg_list()) {
    if (task.manager_node_id() != manager.first ||
        task.manager_boot_inc() != manager.second ||
        task.job_id() != attempt.first || task.attempt() != attempt.second ||
        task.storage_slot() != slot) {
      response->set_executor_unavailable(true);
      return;
    }
  }
  if (storage_failover_frozen_.load(std::memory_order_acquire) ||
      not_compact_mode.load(std::memory_order_relaxed) ||
      wait_main_.waiting.load(std::memory_order_acquire)) {
    response->set_executor_unavailable(true);
    return;
  }
  ExecutorActivity activity(this, manager);
  if (!activity.admitted()) {
    response->set_executor_unavailable(true);
    return;
  }
  const auto storage_generation = SlotRebindGeneration(slot);
  if (enable_compaction_trace_) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "elsm_exec node=", self_compute_id_.load(std::memory_order_relaxed),
        " tasks=", request.do_sub_compaction_arg_list().size());
  }
  my_signal::MySignal sg1;
  sg1.Notify();
  struct SubCompactionP {
    DBImpl* owner = nullptr;
    my_signal::MySignal* sg = nullptr;
    SubCompactionMeta* arg = nullptr;
    SubCompactionRet ret;
    uint64_t min_seq;
    int n_local = 1;
  };
  bool have_work_to_do = false;
  std::vector<std::unique_ptr<SubCompactionP>> sub_compaction_ps;
  std::vector<std::unique_ptr<SubCompactionMeta>> sub_compaction_metas;
  const int n_local = request.do_sub_compaction_arg_list().size();
  for (const auto& arg : request.do_sub_compaction_arg_list()) {
    auto* meta = new SubCompactionMeta{};
    sub_compaction_metas.emplace_back(meta);
    DoSubCompactionArg2SubCompactionMeta(arg, meta);
    auto* p_arg = new SubCompactionP{};
    p_arg->owner = this;
    p_arg->sg = sg1.RegisterSubSignal();
    p_arg->arg = meta;
    p_arg->min_seq = arg.min_seq();
    p_arg->n_local = n_local;
    sub_compaction_ps.emplace_back(p_arg);
    have_work_to_do = true;
    sub_compaction_parallel_worker.PostWork(
        [](void* arga) {
          auto* p = static_cast<SubCompactionP*>(arga);
          SubCompactionSlotGuard slot;
          compaction_io_probe::RemoteExecSilence silence;
          SetSubcompactIoTune(p->n_local);
          {
            auto guard =
                p->owner->AcquireSlotCompactionGuard(p->arg->storage_slot);
            p->ret = p->owner->DoSubCompaction(p->arg, p->min_seq);
          }
          p->sg->Notify();
        },
        p_arg);
  }
  if (have_work_to_do) {
    sg1.Wait();
    const bool any_aborted =
        std::any_of(sub_compaction_ps.begin(), sub_compaction_ps.end(),
                    [](const auto& p) { return p->ret.aborted; });
    if (any_aborted) {
      if (SlotRebindGeneration(slot) == storage_generation) {
        std::vector<spdk_env::BlockReturnExtent> extents;
        for (const auto& p : sub_compaction_ps) {
          extents.insert(extents.end(), p->ret.allocated_extents.begin(),
                         p->ret.allocated_extents.end());
        }
        if (!extents.empty()) {
          spdk_env_->ReturnDataBlockExtents(extents, slot);
        }
      }
      response->set_executor_unavailable(true);
      return;
    }
    for (auto& p : sub_compaction_ps) {
      if (!p->ret.ok) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "DoSubCompactionGroup task failed: input/corruption error");
      }
      SubCompactionRet2DoSubCompactionReply(
          p->ret, response->add_do_sub_compaction_reply_list());
    }
    if (manager.first != LocalProcessIdentity().physical_node_id) {
      std::vector<spdk_env::BlockReturnExtent> extents;
      for (const auto& p : sub_compaction_ps) {
        extents.insert(extents.end(), p->ret.allocated_extents.begin(),
                       p->ret.allocated_extents.end());
      }
      if (!extents.empty()) {
        std::lock_guard lock(executor_outputs_mu_);
        auto& receipts = subwork_output_receipts_[manager];
        auto [it, inserted] = receipts.try_emplace(
            attempt, SubworkOutputReceipt{slot, storage_generation, {}});
        auto& receipt = it->second;
        if (receipt.storage_generation == storage_generation &&
            receipt.storage_slot == slot) {
          receipt.allocated_extents.insert(receipt.allocated_extents.end(),
                                           extents.begin(), extents.end());
        }
      }
    }
  }
}

Status RetryMissingSubcompactions(
    std::vector<char>* slot_filled, std::vector<SubCompactionRet>* ordered_rets,
    const std::function<Status(int, SubCompactionRet*)>& retry) {
  for (size_t task = 0; task < slot_filled->size(); ++task) {
    if ((*slot_filled)[task]) continue;
    const auto status = retry(static_cast<int>(task), &(*ordered_rets)[task]);
    if (!status.ok()) return status;
    (*slot_filled)[task] = 1;
  }
  return Status::OK();
}
void DBImpl::CleanupCompaction(CompactionState* compact, bool installed,
                               bool keep_pending_outputs) {
  mutex_.AssertHeld();
  if (compact->builder != nullptr) {
    // May happen if we get a shutdown call in the middle of compaction
    compact->builder->Abandon();
    delete compact->builder;
  } else {
    assert(compact->outfile == nullptr);
  }
  delete compact->outfile;
  if (!keep_pending_outputs) {
    for (const auto& out : compact->outputs) {
      pending_outputs_.erase(out.number);
      if (!installed && compact->storage_slot == options_.which_copy) {
        NoteAbandonedSstLocked(out.number);
      }
    }
  }
  delete compact;
}

void DBImpl::StartSstFilePrecreate() {
  if (sst_precreate_thread_.joinable()) {
    return;
  }
  sst_precreate_thread_ = std::thread([this] { SstPrecreateLoop(); });
}

void DBImpl::StopAndDrainSstFilePool() {
  {
    std::lock_guard<std::mutex> g(sst_file_pool_mu_);
    sst_precreate_exit_ = true;
  }
  sst_file_pool_cv_.notify_all();
  if (sst_precreate_thread_.joinable()) {
    sst_precreate_thread_.join();
  }
  std::deque<PrecreatedSstFile> leftover;
  {
    std::lock_guard<std::mutex> g(sst_file_pool_mu_);
    leftover.swap(sst_file_pool_);
  }
  for (auto& item : leftover) {
    if (item.file != nullptr) {
      CloseAndRemoveUnpublishedBlob(spdk_env_, item.file);
      delete item.file;
      mutex_.Lock();
      pending_outputs_.erase(item.number);
      mutex_.Unlock();
    }
  }
}

void DBImpl::DropPrecreatedSstForSlot(int slot) {
  std::deque<PrecreatedSstFile> dropped;
  {
    std::lock_guard<std::mutex> lock(sst_file_pool_mu_);
    for (auto it = sst_file_pool_.begin(); it != sst_file_pool_.end();) {
      const auto* meta =
          it->file != nullptr ? it->file->GetBlobMeta() : nullptr;
      if (meta != nullptr && meta->GetWhichCopy() == slot) {
        dropped.push_back(*it);
        it = sst_file_pool_.erase(it);
      } else {
        ++it;
      }
    }
  }
  sst_file_pool_cv_.notify_all();
  for (const auto& item : dropped) {
    CloseAndRemoveUnpublishedBlob(spdk_env_, item.file);
    delete item.file;
    MutexLock lock(&mutex_);
    pending_outputs_.erase(item.number);
  }
}

void DBImpl::SstPrecreateLoop() {
  constexpr size_t kSstFilePoolTarget = 8;
  while (true) {
    {
      std::unique_lock<std::mutex> lk(sst_file_pool_mu_);
      sst_file_pool_cv_.wait(lk, [this, kSstFilePoolTarget] {
        return sst_precreate_exit_ ||
               sst_file_pool_.size() < kSstFilePoolTarget;
      });
      if (sst_precreate_exit_) {
        return;
      }
      if (sst_file_pool_.size() >= kSstFilePoolTarget) {
        continue;
      }
    }
    if (shutting_down_.load(std::memory_order_acquire)) {
      return;
    }
    const int slot = spdk_env_->GetWhichCopy();
    auto& state = slot_copy_state_.at(slot);
    SlotActiveCopyGuard active(state);
    if (!active.acquired()) {
      std::unique_lock lock(sst_file_pool_mu_);
      sst_file_pool_cv_.wait_for(lock, std::chrono::milliseconds(50),
                                 [this] { return sst_precreate_exit_; });
      continue;
    }
    const auto generation = SlotRebindGeneration(slot);
    uint64_t file_number = 0;
    {
      mutex_.Lock();
      if (shutting_down_.load(std::memory_order_acquire)) {
        mutex_.Unlock();
        return;
      }
      file_number = versions_->NewFileNumber();
      if (!file_number) {
        mutex_.Unlock();
        return;
      }
      pending_outputs_.insert(file_number);
      mutex_.Unlock();
    }
    WritableFile* file = nullptr;
    const std::string fname = TableFileNameEasy(dbname_, file_number);
    Status s = slot_envs_.at(slot)->NewWritableFileWithEasyFileName(
        fname, &file, 0, true);
    if (!s.ok() || file == nullptr) {
      mutex_.Lock();
      pending_outputs_.erase(file_number);
      NoteAbandonedSstLocked(file_number);
      mutex_.Unlock();
      std::unique_lock<std::mutex> lk(sst_file_pool_mu_);
      sst_file_pool_cv_.wait_for(lk, std::chrono::milliseconds(50),
                                 [this] { return sst_precreate_exit_; });
      continue;
    }
    bool drop = false;
    {
      std::lock_guard<std::mutex> g(sst_file_pool_mu_);
      drop = sst_precreate_exit_ ||
             shutting_down_.load(std::memory_order_acquire) ||
             slot != spdk_env_->GetWhichCopy() ||
             SlotRebindGeneration(slot) != generation;
      if (!drop) {
        sst_file_pool_.push_back(PrecreatedSstFile{file_number, file});
      }
    }
    if (drop) {
      if (SlotRebindGeneration(slot) == generation) {
        CloseAndRemoveUnpublishedBlob(spdk_env_, file);
      }
      delete file;
      mutex_.Lock();
      pending_outputs_.erase(file_number);
      mutex_.Unlock();
    }
  }
}

bool DBImpl::TryConsumePrecreatedSst(::leveldb::CompactionState* compact) {
  int slot;
  {
    MutexLock lock(&mutex_);
    slot = options_.which_copy;
  }
  if (compact->storage_slot != slot) {
    return false;
  }
  PrecreatedSstFile item;
  for (;;) {
    {
      std::lock_guard<std::mutex> lock(sst_file_pool_mu_);
      if (sst_file_pool_.empty()) {
        return false;
      }
      item = sst_file_pool_.front();
      sst_file_pool_.pop_front();
    }
    sst_file_pool_cv_.notify_one();
    const int file_slot = item.file->GetBlobMeta()->GetWhichCopy();
    if (file_slot == slot) {
      break;
    }
    CloseAndRemoveUnpublishedBlob(spdk_env_, item.file);
    delete item.file;
    MutexLock lock(&mutex_);
    pending_outputs_.erase(item.number);
  }
  CompactionState::Output out;
  out.number = item.number;
  out.file_size = 0;
  out.smallest.Clear();
  out.largest.Clear();
  compact->outputs.push_back(out);
  compact->outfile = item.file;
  compact->builder =
      new TableBuilderAsyncWithDataBlockPool(options_, compact->outfile);
  return true;
}

Status DBImpl::OpenCompactionOutputFile(::leveldb::CompactionState* compact) {
  assert(compact != nullptr);
  assert(compact->builder == nullptr);
  if (TryConsumePrecreatedSst(compact)) {
    return Status::OK();
  }
  uint64_t file_number = 0;
  {
    mutex_.Lock();
    if (options_.which_copy != compact->storage_slot ||
        storage_failover_frozen_.load(std::memory_order_relaxed)) {
      mutex_.Unlock();
      return Status::IOError(
          "storage changed before opening compaction output");
    }
    file_number = versions_->NewFileNumber();
    if (!file_number) {
      mutex_.Unlock();
      return Status::Aborted("compaction output number unavailable");
    }
    pending_outputs_.insert(file_number);
    CompactionState::Output out;
    out.number = file_number;
    out.smallest.Clear();
    out.largest.Clear();
    compact->outputs.push_back(out);
    mutex_.Unlock();
  }
  assert(file_number > 0);

  // Make the output file
  std::string fname = TableFileNameEasy(dbname_, file_number);
  Status s = spdk_env_->NewWritableFileWithEasyFileName(
      fname, &compact->outfile, 0, true);
  if (!s.ok()) {
    compact->current_output()->deferred_reclaimed =
        spdk_env_->SupportsDeferredBlobPublish();
    compact->outfile = nullptr;
    return s;
  }
  const int file_slot = compact->outfile->GetBlobMeta()->GetWhichCopy();
  if (file_slot != compact->storage_slot) {
    AbandonOpenCompactionOutput(compact, spdk_env_);
    return Status::IOError("storage changed while opening compaction output");
  }
  compact->builder =
      new TableBuilderAsyncWithDataBlockPool(options_, compact->outfile);
  return s;
}

Status DBImpl::FinishCompactionOutputFile(::leveldb::CompactionState* compact,
                                          Iterator* input) {
  return FinishCompactionOutputFileOnEnv(compact, input, spdk_env_, dbname_);
}

void DBImpl::ReleaseCompactionReservation(Compaction* c, bool committed) {
  mutex_.AssertHeld();
  if (committed && enable_compaction_trace_ && c->reservation_job_id_ != 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "elsm_job job_id=", c->reservation_job_id_,
        " attempt=", c->reservation_attempt_, " shard=", c->planner_shard_id_,
        " owner=", self_compute_id_.load(std::memory_order_relaxed),
        " level=", c->level(), " phase=commit");
  }
  if (c->reservation_job_id_ != 0) {
    const uint32_t shard = c->planner_shard_id_;
    const std::string cursor = committed && shard < kPlannerShardCount
                                   ? versions_->ShardCursor(shard)
                                   : std::string();
    const Status s = PersistCompactionReleaseLocked(
        c->reservation_job_id_, c->reservation_attempt_, committed, shard,
        Slice(cursor));
    if (!s.ok() && (committed || !s.IsNotFound())) RecordBackgroundError(s);
  }
  NoteCompactionJobFinished(c);
}

void DBImpl::NoteCompactionJobFinished(Compaction* c) {
  mutex_.AssertHeld();
  const int level = c->level();
  doing_compaction[level]->fetch_sub(1);
  if (!c->is_l0_intra() && level + 1 < config::kNumLevels) {
    doing_compaction[level + 1]->fetch_sub(1);
  }
  versions_->BumpReservationGeneration();
  versions_->Finalize(versions_->current());
}

void DBImpl::SendAbortCompactionRpc(uint64_t job_id, uint64_t attempt,
                                    uint64_t authority_epoch,
                                    uint64_t membership_epoch) {
  AbortCompactionArg arg;
  arg.set_epoch(authority_epoch);
  arg.set_membership_epoch(membership_epoch);
  arg.set_job_id(job_id);
  arg.set_attempt(attempt);
  const auto call =
      XZ_GRPC_SYNC_CALL(grpc_to_db_manager_node, AbortCompaction, arg);
  if (!call->GetStatus()->ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "AbortCompaction RPC failed:", call->GetStatus()->error_message());
  }
}

bool DBImpl::WaitMainState::HoldCompactionLocked(
    PendingMainCommit&& pending, const std::map<int, SlotCopyState>& slots) {
  if (!waiting.load(std::memory_order_relaxed)) return false;
  auto* compact = pending.compact;
  assert(!compact->builder && !compact->outfile);
  pending.storage_generation =
      slots.at(compact->storage_slot).rebind_generation.load();
  commits.push_back(std::move(pending));
  // Freeze drains I/O before takeover can settle the queued outputs.
  compact->slot_guard = SlotCompactionGuard();
  return true;
}

bool DBImpl::HoldCompactionLocked(PendingMainCommit pending, BgWorkKind kind) {
  if (!wait_main_.HoldCompactionLocked(std::move(pending), slot_copy_state_))
    return false;
  FinishAdmittedBgWork(kind);
  background_work_finished_signal_.SignalAll();
  return true;
}

void DBImpl::AbortCompactionAttempt(CompactionState* compact, const Status& s,
                                    BgWorkKind admitted_kind) {
  AbandonOpenCompactionOutput(compact, spdk_env_);
  if (wait_main_.waiting.load(std::memory_order_acquire)) {
    MutexLock lock(&mutex_);
    if (HoldCompactionLocked({compact, {}, nullptr}, admitted_kind)) return;
  }
  Compaction* c = compact->compaction;
  const uint64_t job_id = c->reservation_job_id_;
  const uint64_t attempt = c->reservation_attempt_;
  ReclaimCompactionOutputFiles(spdk_env_, dbname_, compact->outputs,
                               compact->storage_slot);
  if (std::none_of(compact->outputs.begin(), compact->outputs.end(),
                   [](const auto& out) { return out.cleanup_uncertain; })) {
    ReclaimCompactionDataBlocks(spdk_env_, &compact->new_data_extents,
                                compact->storage_slot);
  }
  mutex_.Lock();
  const bool shutting_down = shutting_down_.load(std::memory_order_acquire);
  const bool storage_changed =
      storage_failover_frozen_.load(std::memory_order_relaxed) ||
      compact->storage_slot != options_.which_copy;
  const bool fail_closed =
      !shutting_down && ShouldFailClosedCompaction(storage_changed, s);
  if (!s.ok() && !shutting_down) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "compaction attempt aborted:", s.ToString(),
        " fail_closed=", fail_closed ? 1 : 0);
  }
  if (fail_closed) {
    RecordBackgroundError(s);
  }
  const uint32_t planner_shard_id = c->planner_shard_id_;
  CleanupCompaction(compact, false);
  if (type == kMain) {
    ReleaseCompactionReservation(c, false);
  } else {
    // Secondary must not AppendRelease on the never-opened local ledger
    // (that prints "compaction ledger is not open" and poisons bg_error
    // a second time). Authority token is returned via Abort RPC below.
    NoteCompactionJobFinished(c);
  }
  c->ReleaseInputs();
  if (type == kMain || job_id == 0) {
    FinishAdmittedBgWork(admitted_kind);
    if (!s.ok() && !fail_closed && !shutting_down) {
      MaybeScheduleCompaction();
    }
    background_work_finished_signal_.SignalAll();
    mutex_.Unlock();
    if (enable_compaction_trace_ && job_id != 0) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_job job_id=", job_id, " attempt=", attempt,
          " shard=", planner_shard_id,
          " owner=", self_compute_id_.load(std::memory_order_relaxed),
          " phase=abort");
    }
    delete c;
    return;
  }
  mutex_.Unlock();
  if (enable_compaction_trace_) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "elsm_job job_id=", job_id, " attempt=", attempt,
        " shard=", planner_shard_id,
        " owner=", self_compute_id_.load(std::memory_order_relaxed),
        " phase=abort");
  }
  const uint64_t authority_epoch =
      authority_epoch_.load(std::memory_order_acquire);
  SendAbortCompactionRpc(job_id, attempt, authority_epoch,
                         CurrentMembershipEpoch());
  delete c;
  mutex_.Lock();
  FinishAdmittedBgWork(admitted_kind);
  if (!s.ok() && !fail_closed &&
      !shutting_down_.load(std::memory_order_acquire)) {
    MaybeScheduleCompaction();
  }
  background_work_finished_signal_.SignalAll();
  mutex_.Unlock();
}
namespace {

void AddCompactionOutputFiles(CompactionState* compact) {
  Compaction* c = compact->compaction;
  for (const auto& out : compact->outputs) {
    if (!c->is_l0_intra()) {
      c->edit()->AddFile(c->output_level(), out.number, out.file_size,
                         out.smallest, out.largest);
      continue;
    }
    FileMetaData file;
    file.number = out.number;
    file.file_size = out.file_size;
    file.smallest = out.smallest;
    file.largest = out.largest;
    file.l0_run_id = compact->outputs.front().number;
    file.l0_tier = c->output_l0_tier();
    file.l0_order_min = c->input_l0_order_min();
    file.l0_order_max = c->input_l0_order_max();
    file.bloom_for_L0 = out.bloom_for_L0;
    c->edit()->AddFile(c->output_level(), file);
  }
}

}  // namespace

CompactionBlockSelection ClassifyCompactionBlocks(
    const std::vector<CompactionBlockBoundary>& boundaries, size_t round_count,
    const Comparator* user_cmp, bool reuse) {
  auto user_key_less = [user_cmp](const Slice& a, const Slice& b) {
    return a.size() >= 8 && b.size() >= 8 &&
           user_cmp->Compare(ExtractUserKey(a), ExtractUserKey(b)) < 0;
  };
  CompactionBlockSelection selection;
  selection.non_reused.resize(round_count);
  size_t open_blocks = 0;
  for (size_t i = 0; i < boundaries.size(); ++i) {
    const auto& boundary = boundaries[i];
    if (!boundary.starts_block) {
      --open_blocks;
      continue;
    }
    if (reuse && open_blocks == 0 && i + 1 < boundaries.size() &&
        boundary.block == boundaries[i + 1].block && boundary.key.size() >= 8 &&
        boundaries[i + 1].key.size() >= 8 &&
        (i == 0 || user_key_less(boundaries[i - 1].key, boundary.key)) &&
        (i + 2 == boundaries.size() ||
         user_key_less(boundaries[i + 1].key, boundaries[i + 2].key))) {
      selection.reused.push_back(boundary.block);
      selection.reuse_positions.push_back(i);
      ++i;
      continue;
    }
    ++open_blocks;
    selection.non_reused[boundary.round].push_back(boundary.block);
    selection.retired_offsets.insert(selection.retired_offsets.end(),
                                     boundary.block->offset.begin(),
                                     boundary.block->offset.end());
  }
  return selection;
}

namespace {
size_t LengthDelimitedWireBytes(size_t bytes) {
  return 1 + VarintLength(bytes) + bytes;
}

size_t BlockMetadataWireBytes(const DataBlockMeta& block) {
  size_t size = 0;
  for (const auto* field : {&block.offset, &block.size}) {
    if (!field->empty()) {
      size_t packed_size = 0;
      for (uint64_t value : *field) {
        packed_size += VarintLength(value);
      }
      size += LengthDelimitedWireBytes(packed_size);
    }
  }
  return LengthDelimitedWireBytes(size);
}
}  // namespace

Status PlanSubcompactionRanges(
    const std::vector<CompactionBlockBoundary>& boundaries,
    const std::vector<size_t>& reuse_positions, size_t round_count,
    size_t expected_count, size_t wire_limit, const InternalKeyComparator& icmp,
    std::vector<SubcompactionRange>* ranges) {
  ranges->clear();
  if (boundaries.size() == 2 * reuse_positions.size()) {
    return Status::OK();
  }

  struct ReuseGap {
    Slice first;
    Slice last;
  };
  std::vector<ReuseGap> gaps;
  for (size_t k = 0; k < reuse_positions.size(); ++k) {
    const size_t pos = reuse_positions[k];
    if (k > 0 && pos == reuse_positions[k - 1] + 2) {
      gaps.back().last = boundaries[pos + 1].key;
    } else {
      gaps.push_back({boundaries[pos].key, boundaries[pos + 1].key});
    }
  }

  struct Prefix {
    Slice key;
    uint64_t payload = 0;
    size_t started_wire = 0;
    size_t ended_wire = 0;
    size_t gap_wire = 0;
  };
  Prefix total;
  std::vector<Prefix> points;
  points.reserve(boundaries.size() - 2 * reuse_positions.size() + 1);
  std::vector<size_t> starts;
  size_t reuse_index = 0;
  size_t gap_index = 0;
  for (size_t i = 0; i < boundaries.size(); ++i) {
    if (reuse_index < reuse_positions.size() &&
        i == reuse_positions[reuse_index]) {
      ++reuse_index;
      ++i;
      continue;
    }
    const auto& boundary = boundaries[i];
    if (points.empty() || icmp.Compare(points.back().key, boundary.key) != 0) {
      while (gap_index < gaps.size() &&
             icmp.Compare(gaps[gap_index].last, boundary.key) < 0) {
        total.gap_wire +=
            LengthDelimitedWireBytes(gaps[gap_index++].first.size());
      }
      total.key = boundary.key;
      points.push_back(total);
    }
    const size_t wire_bytes = BlockMetadataWireBytes(*boundary.block);
    if (boundary.starts_block) {
      if (starts.empty() || starts.back() != points.size() - 1) {
        starts.push_back(points.size() - 1);
      }
      total.started_wire += wire_bytes;
      total.payload =
          std::accumulate(boundary.block->size.begin(),
                          boundary.block->size.end(), total.payload);
    } else {
      total.ended_wire += wire_bytes;
    }
  }
  while (gap_index < gaps.size()) {
    total.gap_wire += LengthDelimitedWireBytes(gaps[gap_index++].first.size());
  }
  points.front().key = Slice();
  points.front().gap_wire = 0;
  total.key = Slice();
  const size_t end = points.size();
  points.push_back(total);

  const size_t pieces = std::clamp(expected_count, size_t{1}, starts.size());
  std::vector<size_t> cuts{0};
  for (size_t p = 1; p < pieces; ++p) {
    const uint64_t target =
        total.payload / pieces * p + total.payload % pieces * p / pieces;
    auto after = std::lower_bound(starts.begin() + 1, starts.end(), target,
                                  [&points](size_t point, uint64_t bytes) {
                                    return points[point].payload < bytes;
                                  });
    if (after == starts.end() ||
        (after != starts.begin() + 1 && target - points[*(after - 1)].payload <
                                            points[*after].payload - target)) {
      --after;
    }
    if (*after > cuts.back()) {
      cuts.push_back(*after);
    }
  }
  cuts.push_back(end);

  constexpr size_t kFixedWireBytes = 3 * (1 + 10) + (1 + 1);
  constexpr size_t kMaxFrameBytes = 6;
  const size_t fixed_bytes = kFixedWireBytes + kMaxFrameBytes * round_count;
  const auto block_bytes = [&](size_t lo, size_t hi) {
    return points[hi].started_wire - points[lo].ended_wire;
  };
  const auto wire_bytes = [&](size_t lo, size_t hi) {
    size_t bytes = fixed_bytes + block_bytes(lo, hi) + points[hi].gap_wire -
                   points[lo].gap_wire;
    for (size_t point : {lo, hi}) {
      if (!points[point].key.empty()) {
        bytes += LengthDelimitedWireBytes(points[point].key.size());
      }
    }
    return bytes;
  };

  gap_index = 0;
  for (size_t i = 1; i < cuts.size(); ++i) {
    const size_t hi = cuts[i];
    for (size_t lo = cuts[i - 1]; lo < hi;) {
      size_t stop = hi;
      if (wire_bytes(lo, hi) > wire_limit) {
        stop = lo;
        for (size_t j = lo + 1; j < hi; ++j) {
          const size_t bytes = block_bytes(lo, j);
          if (fixed_bytes + bytes > wire_limit) {
            break;
          }
          if (bytes > 0 && block_bytes(j, hi) > 0 &&
              wire_bytes(lo, j) <= wire_limit) {
            stop = j;
          }
        }
        if (stop == lo) {
          ranges->clear();
          return Status::InvalidArgument(
              "subcompaction input exceeds wire limit");
        }
      }
      SubcompactionRange range{points[lo].key, points[stop].key, {}};
      while (gap_index < gaps.size() &&
             (range.upper.empty() ||
              icmp.Compare(gaps[gap_index].last, range.upper) < 0)) {
        const Slice first = gaps[gap_index++].first;
        if (range.lower.empty() || icmp.Compare(range.lower, first) < 0) {
          range.reuse_gap_starts.push_back(first.ToString());
        }
      }
      ranges->push_back(std::move(range));
      lo = stop;
    }
  }
  return Status::OK();
}

namespace {
Status CollectSubCompactionResult(
    SubCompactionRet&& sub_compaction_ret,
    std::vector<DataBlockMeta>& output_blocks,
    std::vector<spdk_env::BlockReturnExtent>* new_data_extents) {
  if (sub_compaction_ret.aborted) {
    return Status::Aborted("subcompaction aborted while frozen or paused");
  }
  if (!sub_compaction_ret.ok) {
    return Status::IOError("subcompaction failed");
  }
  new_data_extents->insert(new_data_extents->end(),
                           sub_compaction_ret.allocated_extents.begin(),
                           sub_compaction_ret.allocated_extents.end());
  const size_t output_begin = output_blocks.size();
  for (int i = 0; i < sub_compaction_ret.output_data_blocks.size(); ++i) {
    auto sub_block_cnt = sub_compaction_ret.output_data_blocks[i].size();
    std::vector<uint64_t> offset_list;
    std::vector<uint64_t> size_list;
    offset_list.reserve(sub_block_cnt);
    size_list.reserve(sub_block_cnt);
    for (auto& bh : sub_compaction_ret.output_data_blocks[i]) {
      offset_list.push_back(bh.offset());
      size_list.push_back(bh.size());
    }

    output_blocks.emplace_back(DataBlockMeta{
        .offset = std::move(offset_list),
        .size = std::move(size_list),
        .min_internal_key =
            std::move(sub_compaction_ret.min_max_internal_key[i].first),
        .max_internal_key =
            std::move(sub_compaction_ret.min_max_internal_key[i].second)});
  }
  for (const auto& chunk : sub_compaction_ret.rewritten_bloom_chunks) {
    if (chunk.block_begin >= chunk.block_end ||
        chunk.block_end > sub_compaction_ret.output_data_blocks.size()) {
      continue;
    }
    for (size_t i = chunk.block_begin; i < chunk.block_end; ++i) {
      output_blocks[output_begin + i].rewritten_bloom = chunk.bitmap;
    }
  }
  return Status::OK();
}

std::vector<spdk_env::BlockReturnExtent> SubcompactionBlockExtents(
    Env* env, const std::vector<std::vector<BlockHandle>>& handles,
    int storage_slot, uint64_t generation) {
  std::vector<uint64_t> blocks;
  for (const auto& list : handles) {
    for (const auto& handle : list) {
      blocks.push_back(handle.offset());
    }
  }
  if (blocks.empty()) return {};
  return env->GetBlockReturnExtents(std::move(blocks), storage_slot,
                                    generation);
}
}  // namespace

namespace {
struct DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg {
  DBImpl* owner;
  DbCompactionState* compact;
  TableCache* table_cache;
  const InternalKeyComparator* icmp;
  // Module 7: exec nodes for this job. Index 0 is always "this manager
  // runs locally" (nullptr); 1.. are the mesh peers in physical-id order
  // (main no longer special-cased to index 0). Owned by DBImpl.
  std::vector<high_parallel_client_type*>* exec_clients;
  uint64_t min_seq;
  BgWorkKind admitted_kind;
  // Module 7 (S5): shadow run -- stop after index+reuse+split digest, no
  // dispatch, no output, no install.
  bool shadow_only = false;
  uint64_t shadow_mirror_edit = 0;
};

Status LoadSstIndexBlocks(TableCache* table_cache, const FileMetaData* f,
                          std::vector<DataBlockMeta>* out, int storage_slot) {
  Status s;
  Iterator* it = table_cache->NewIndexBlockIterator(f->number, f->file_size, &s,
                                                    storage_slot);
  if (!s.ok()) {
    delete it;
    return s;
  }
  it->SeekToFirst();
  while (it->Valid()) {
    Slice v = it->value();
    uint32_t block_cnt = 0;
    if (!GetVarint32(&v, &block_cnt) || block_cnt == 0) {
      delete it;
      return Status::Corruption("LoadSstIndexBlocks: invalid block_cnt",
                                std::to_string(f->number));
    }
    out->emplace_back();
    DataBlockMeta& meta = out->back();
    for (uint32_t b = 0; b < block_cnt; ++b) {
      uint64_t offset = 0;
      uint32_t size = 0;
      if (!GetVarint64(&v, &offset) || !GetVarint32(&v, &size)) {
        delete it;
        return Status::Corruption("LoadSstIndexBlocks: truncated block entry",
                                  std::to_string(f->number));
      }
      meta.offset.push_back(offset);
      meta.size.push_back(size);
    }
    Slice min_internal_key;
    if (!GetLengthPrefixedSlice(&v, &min_internal_key)) {
      delete it;
      return Status::Corruption(
          "LoadSstIndexBlocks: truncated min_internal_key",
          std::to_string(f->number));
    }
    meta.max_internal_key = it->key().ToString();
    meta.min_internal_key = min_internal_key.ToString();
    it->Next();
  }
  s = it->status();
  delete it;
  return s;
}

struct IndexOpenTask {
  int round = 0;
  const FileMetaData* f = nullptr;
  std::vector<DataBlockMeta> blocks;
  Status status;
};

// Parallel footer+index on subCom1. CompactionWorkerBody already runs on
// that pool, so PostWork+Wait on per-helper Notify deadlocks once enough
// jobs/flushes occupy every worker (4-sub does not add threads; raising
// kMaxQueuedOrRunningCompaction or flush occupancy does). Steal with the
// job thread: unscheduled pumps exit without taking a file; Wait only for
// in-flight LoadSstIndexBlocks. Batch is heap-owned until every posted
// pump returns (ThreadPool has no cancel).
struct IndexOpenBatch {
  TableCache* table_cache = nullptr;
  int storage_slot = -1;
  IndexOpenTask* tasks = nullptr;
  size_t n = 0;
  std::atomic<size_t> next{0};
  std::atomic<size_t> finished{0};
  std::atomic<int> refs{0};
  bool probe_blobfs = false;
  my_signal::MySignal done;
};

void ReleaseIndexOpenBatch(IndexOpenBatch* b) {
  if (b->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    delete b;
  }
}

void IndexOpenPumpLoop(IndexOpenBatch* b) {
  compaction_io_probe::BlobfsIoOnThread tagged(b->probe_blobfs);
  for (;;) {
    const size_t i = b->next.fetch_add(1, std::memory_order_relaxed);
    if (i >= b->n) {
      break;
    }
    IndexOpenTask& t = b->tasks[i];
    t.status =
        LoadSstIndexBlocks(b->table_cache, t.f, &t.blocks, b->storage_slot);
    if (b->finished.fetch_add(1, std::memory_order_acq_rel) + 1 == b->n) {
      b->done.Notify();
    }
  }
}

void RunIndexOpenPump(void* arg) {
  auto* b = static_cast<IndexOpenBatch*>(arg);
  IndexOpenPumpLoop(b);
  ReleaseIndexOpenBatch(b);
}

}  // namespace

void DBImpl::DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThread(
    CompactionState* compact) {
  mutex_.AssertHeld();
  compact->storage_slot = options_.which_copy;
  compact->slot_guard = AcquireSlotCompactionGuard(compact->storage_slot);
  const auto& window = compact->compaction->window_protection_;
  const uint64_t snapshot_min_seq =
      snapshots_.empty() ? versions_->LastSequence()
                         : snapshots_.oldest()->sequence_number();
  const uint64_t effective_min_seq =
      window.preserve_tombstones
          ? std::min(snapshot_min_seq, window.window_min_cutoff)
          : snapshot_min_seq;
  compact->may_drop_bottom_tombstones =
      !compact->compaction->is_l0_intra() && !window.preserve_tombstones &&
      prepared_writer_generation_ == 0 &&
      IsBottomOutputInputLevel(compact->compaction->level());

  thread_pool.PostWork(
      [](void* arg) __attribute__((no_thread_safety_analysis)) {
        auto* work_arg = static_cast<
            DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg*>(
            arg);
        work_arg->owner->CompactionWorkerBody(arg);
      },

      new DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg{
          .owner = this,
          .compact = compact,
          .table_cache = table_cache_,
          .icmp = versions_->GetIcmp(),
          .exec_clients = &grpc_to_peer_compute_,
          .min_seq = effective_min_seq,
          .admitted_kind = pending_bg_kind_,
      });
}

// Module 7 (S5): test-only shadow planner. Runs ONLY when
// ELSMTREE_SHADOW_PLANNER=1 was set at Open and only on a kClient. It picks
// a job from this node's mirror exactly like PickCompaction would (as if
// this process owned every shard), then runs index+reuse+split in the
// shared worker to print a digest. It NEVER reserves, dispatches, writes
// output, or installs. Called with DBImpl::mutex_ held.
void DBImpl::MaybeShadowPlan() {
  if (!enable_shadow_planner_ || type != kClient) {
    return;
  }
  mutex_.AssertHeld();
  const uint64_t watermark = ordered_stream_ != nullptr
                                 ? ordered_stream_->AppliedWatermark()
                                 : versions_->latest_recovered_edit_id_;
  if (watermark == 0 || watermark == shadow_last_watermark_) {
    return;
  }
  if (shadow_pending_.load(std::memory_order_acquire) > 0) {
    return;  // previous state sweep still running: keep one batch in flight
  }
  if (versions_->current()->GetCompactionScore() < 1) {
    return;
  }
  const int level = versions_->current()->GetCompactionLevel();
  if (level < 0 || level + 1 >= config::kNumLevels) {
    return;
  }

  std::vector<CompactionSeed> seeds;
  EnumerateSeeds(level, versions_->current()->files_[level],
                 versions_->GetIcmp()->user_comparator(), &seeds);
  if (seeds.empty()) {
    return;
  }

  // Rank shards by debt exactly like PickCompactionForShard, but sweep EVERY
  // seed of every owned (shadow premise: all) shard so the offline pairing
  // can match main's actual job inputs regardless of cursor rotation.
  uint64_t shard_debt[kPlannerShardCount] = {};
  for (const CompactionSeed& seed : seeds) {
    if (level == 0) {
      shard_debt[seed.shard_id] += seed.files.size();
    } else {
      uint64_t bytes = 0;
      for (const FileMetaData* f : seed.files) {
        bytes += static_cast<uint64_t>(f->file_size);
      }
      shard_debt[seed.shard_id] += bytes;
    }
  }

  shadow_last_watermark_ = watermark;
  int posted = 0;
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    if (shard_debt[shard] == 0) {
      continue;
    }
    std::vector<CompactionSeed> shard_seeds;
    for (const CompactionSeed& seed : seeds) {
      if (seed.shard_id == shard) {
        shard_seeds.push_back(seed);
      }
    }
    std::sort(shard_seeds.begin(), shard_seeds.end(),
              [](const CompactionSeed& a, const CompactionSeed& b) {
                return a.largest_encoded < b.largest_encoded;
              });
    for (const CompactionSeed& seed : shard_seeds) {
      Compaction* c = versions_->BuildShadowCompaction(level, shard, seed);
      auto* shadow_arg =
          new DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg{
              .owner = this,
              .compact = new CompactionState(c),
              .table_cache = table_cache_,
              .icmp = versions_->GetIcmp(),
              .exec_clients = &grpc_to_peer_compute_,
              .min_seq = snapshots_.empty()
                             ? UINT64_MAX
                             : snapshots_.oldest()->sequence_number(),
              .admitted_kind = BgWorkKind::kCompaction,
              .shadow_only = true,
              .shadow_mirror_edit = watermark,
      };
      shadow_pending_.fetch_add(1, std::memory_order_acq_rel);
      thread_pool.PostWork(
          [](void* arg) {
            auto* work_arg = static_cast<
                DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg*>(
                arg);
            work_arg->owner->CompactionWorkerBody(arg);
          },
          shadow_arg);
      ++posted;
    }
  }
  if (posted > 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "elsm_shadow_batch wm=", watermark, " seeds=", posted);
  }
}

// Module 7 (S5): shared compaction worker body. Production jobs run it to
// completion; shadow runs (shadow_only) stop after the digest fill.
void DBImpl::CompactionWorkerBody(void* arg) {
  auto* work_arg = reinterpret_cast<
      DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThreadArg*>(
      arg);
  compaction_io_probe::Rec io_rec;
  if (!work_arg->shadow_only &&
      work_arg->admitted_kind == BgWorkKind::kCompaction &&
      work_arg->compact != nullptr &&
      work_arg->compact->compaction != nullptr) {
    Compaction* c = work_arg->compact->compaction;
    io_rec.job_id = c->reservation_job_id_;
    io_rec.level = c->level();
    io_rec.in0 = c->num_input_files(0);
    io_rec.in1 = c->num_input_files(1);
    io_rec.shard = c->planner_shard_id_;
    io_rec.on = compaction_io_probe::Enabled();
  }
  compaction_io_probe::Guard io_guard(&io_rec);
  uint64_t min_seq = work_arg->min_seq;
  Status job_status;
  Compaction* const compaction = work_arg->compact->compaction;
  const bool is_l0_intra = compaction->is_l0_intra();
  bool is_tiered_or_intra_l0 = is_l0_intra;
  if (compaction->level() == 0 && !is_l0_intra) {
    for (int i = 0; i < compaction->num_input_files(0); ++i) {
      if (compaction->input(0, i)->l0_tier > 0) {
        is_tiered_or_intra_l0 = true;
        break;
      }
    }
  }
  const bool fa_compact_l0 =
      !work_arg->shadow_only && compaction->level() == 0 &&
      ha_l0_compaction_drain_.load(std::memory_order_acquire);
  auto finish_before_dispatch = [&](const Status& status) {
    if (work_arg->shadow_only) {
      if (!status.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "shadow compaction planning failed:", status.ToString());
      }
      {
        MutexLock lock(&mutex_);
        delete work_arg->compact->compaction;
        delete work_arg->compact;
      }
      shadow_pending_.fetch_sub(1, std::memory_order_acq_rel);
    } else {
      this->AbortCompactionAttempt(work_arg->compact, status,
                                   work_arg->admitted_kind);
    }
    delete work_arg;
  };

  struct SubCompactionParallelArg {
    DBImpl* owner = nullptr;
    my_signal::MySignal* sg = nullptr;
    SubCompactionMeta* sub_compaction = nullptr;
    SubCompactionRet ret;
    uint64_t min_seq = 0;
    int n_local = 1;
  };
  const auto run_local_sub = [](void* arg) {
    auto* work = static_cast<SubCompactionParallelArg*>(arg);
    SetSubcompactIoTune(work->n_local);
    work->ret =
        work->owner->DoSubCompaction(work->sub_compaction, work->min_seq);
    work->sg->Notify();
  };

  std::vector<CompactionBlockBoundary> all_boundaries;
  std::vector<std::vector<DataBlockMeta>> round_blocks;
  size_t round_cnt = 0;
  size_t expect_sub_compaction_cnt = 0;
  std::vector<SubCompactionMeta> sub_compactions;
  size_t sub_compaction_cnt = 0;
  std::vector<
      std::unique_ptr<AsyncClientCallBaseWithType<DoSubCompactionGroupReply>>>
      grpc_group_sub_compaction_wait_list;
  std::vector<DataBlockMeta> output_blocks;
  output_blocks.reserve(8 * 2 * 1024 * 1024 / 4 / 1024);  // NOLINT
  my_signal::MySignal sg1;
#ifdef SUB_COMPACTION
  bool sg1_armed = false;
  bool local_subs_posted = false;
#endif
  std::vector<std::unique_ptr<SubCompactionParallelArg>>
      sub_compaction_parallel_arg_list;
  std::vector<DataBlockMeta*> data_blocks_new;
#ifndef SUB_COMPACTION
  std::vector<std::unique_ptr<AsyncClientCallBaseWithType<EmptyTestReply>>>
      empty_sub_compaction_wait_list;
#endif
  uint64_t node_we_can_use_cnt = work_arg->exec_clients->size() + 1;
  node_we_can_use_cnt = std::min<uint64_t>(
      node_we_can_use_cnt, static_cast<uint64_t>(this->active_client_cnt.load(
                               std::memory_order_acquire)));
  if (node_we_can_use_cnt < 1) {
    node_we_can_use_cnt = 1;
  }
#ifdef SUB_COMPACTION
  std::vector<int> available_nodes{0};
  const auto live_executors = SnapshotExecutorPeers();
  for (size_t i = 0; i < peer_compute_ids_.size(); ++i) {
    if (std::any_of(live_executors->begin(), live_executors->end(),
                    [&](const auto& peer) {
                      return peer.node_id == peer_compute_ids_[i];
                    })) {
      available_nodes.push_back(static_cast<int>(i) + 1);
    }
  }
  node_we_can_use_cnt =
      std::min<uint64_t>(node_we_can_use_cnt, available_nodes.size());
  int home_node = -1;
  if (!work_arg->shadow_only && compaction->level() == 0 &&
      compaction->num_input_files(0) > 0 && !is_tiered_or_intra_l0) {
    const FileMetaData* f = work_arg->compact->compaction->input(0, 0);
    if (FileMetaDataKeysValid(f)) {
      const Slice uk = f->smallest.user_key();
      const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
      const Comparator* cmp = BytewiseComparator();
      for (const auto& node : all_nodes) {
        const bool ge_min = node.min_user_key_include.empty() ||
                            cmp->Compare(node.min_user_key_include, uk) <= 0;
        const bool lt_max = node.max_user_key_not_include.empty() ||
                            cmp->Compare(uk, node.max_user_key_not_include) < 0;
        if (!ge_min || !lt_max) {
          continue;
        }
        if (node.physical_node_id == self) {
          home_node = 0;
        } else {
          for (size_t i = 1; i < available_nodes.size(); ++i) {
            if (peer_compute_ids_[available_nodes[i] - 1] ==
                node.physical_node_id) {
              home_node = static_cast<int>(i);
              break;
            }
          }
        }
        break;
      }
    }
  }
#endif
  std::vector<int> remote_dispatch_nodes;
  std::vector<int> remote_dispatch_counts;
  std::vector<int> remote_task_begins;

  {  // Load index metadata in round order. Each L0 round is a sorted run.
    std::vector<IndexOpenTask> index_tasks;
    index_tasks.reserve(compaction->num_input_files(0) +
                        compaction->num_input_files(1));
    int round = 0;
    if (compaction->level() == 0) {
      for (const auto& files : compaction->l0_input_runs()) {
        for (FileMetaData* file : files) {
          index_tasks.push_back({round, file, {}, Status::OK()});
        }
        ++round;
      }
    } else {
      for (int i = 0; i < compaction->num_input_files(0); ++i) {
        index_tasks.push_back(
            {round, compaction->input(0, i), {}, Status::OK()});
      }
      ++round;
    }
    if (compaction->num_input_files(1) != 0) {
      for (int i = 0; i < compaction->num_input_files(1); ++i) {
        index_tasks.push_back(
            {round, compaction->input(1, i), {}, Status::OK()});
      }
      ++round;
    }
    round_blocks.resize(round);

    const bool probe_blobfs = compaction_io_probe::t_blobfs_io > 0;
    auto load_one = [work_arg](IndexOpenTask* t) {
      t->status = LoadSstIndexBlocks(work_arg->table_cache, t->f, &t->blocks,
                                     work_arg->compact->storage_slot);
    };

    // Steal on this subCom1 job thread. Do not Wait for helper
    // Notify: those pumps may sit queued behind other compact/flush
    // bodies on the same pool.
    const uint32_t pool_n = this->thread_pool.GetWorkerCnt();
    const size_t n_open = index_tasks.size();
    if (n_open <= 1 || pool_n <= 1) {
      for (auto& t : index_tasks) {
        load_one(&t);
      }
    } else {
      auto* batch = new IndexOpenBatch;
      batch->table_cache = work_arg->table_cache;
      batch->storage_slot = work_arg->compact->storage_slot;
      batch->tasks = index_tasks.data();
      batch->n = n_open;
      batch->probe_blobfs = probe_blobfs;
      const uint32_t extras =
          std::min(pool_n - 1, static_cast<uint32_t>(n_open - 1));
      batch->refs.store(static_cast<int>(extras) + 1,
                        std::memory_order_relaxed);
      for (uint32_t h = 0; h < extras; ++h) {
        this->thread_pool.PostWork(&RunIndexOpenPump, batch);
      }
      IndexOpenPumpLoop(batch);
      batch->done.Wait();
      ReleaseIndexOpenBatch(batch);
    }

    for (auto& t : index_tasks) {
      if (!t.status.ok()) {
        job_status = t.status;
        break;
      }
      auto& dst = round_blocks[static_cast<size_t>(t.round)];
      if (is_l0_intra) {
        auto holder = std::atomic_load_explicit(&t.f->bloom_for_L0,
                                                std::memory_order_acquire);
        if (!holder) holder = versions_->LookupL0Bloom(t.f->number);
        for (auto& b : t.blocks) {
          b.source_file_number = t.f->number;
          b.source_bloom = holder;
        }
      }
      for (auto& b : t.blocks) {
        dst.push_back(std::move(b));
      }
    }
    round_cnt = round_blocks.size();
  }
  if (io_rec.on) {
    io_rec.idx_us = (compaction_io_probe::NowNs() - io_rec.t0_ns) / 1000ull;
  }

  if (!job_status.ok()) {
    finish_before_dispatch(job_status);
    return;
  }

  for (size_t round = 0; round < round_cnt; ++round) {
    for (auto& block : round_blocks[round]) {
      const Slice min = block.min_internal_key;
      const Slice max = block.max_internal_key;
      if (min.size() < 8 || max.size() < 8 ||
          work_arg->icmp->Compare(min, max) > 0) {
        finish_before_dispatch(
            Status::Corruption("invalid input block bounds"));
        return;
      }
      all_boundaries.push_back({&block, min, round, true});
      all_boundaries.push_back({&block, max, round, false});
    }
  }
  std::ranges::sort(all_boundaries, [work_arg](const auto& a, const auto& b) {
    const int cmp = work_arg->icmp->Compare(a.key, b.key);
    return cmp < 0 || (cmp == 0 && a.starts_block && !b.starts_block);
  });
#ifdef REUSE_DATA_BLOCK
  constexpr bool reuse = true;
#else
  constexpr bool reuse = false;
#endif
  auto selection = ClassifyCompactionBlocks(
      all_boundaries, round_cnt, work_arg->icmp->user_comparator(), reuse);
  const auto& data_blocks_to_move = selection.reused;
  const auto& data_block_not_move = selection.non_reused;
  auto& deleted_blocks_ret = selection.retired_offsets;

  if (io_rec.on) {
    io_rec.reuse_n = static_cast<int>(data_blocks_to_move.size());
    for (const DataBlockMeta* m : data_blocks_to_move) {
      compaction_io_probe::AccMetaPtr(&io_rec.reuse_pay, &io_rec.reuse_io, m);
    }
  }

#ifdef SUB_COMPACTION
  const auto manager = LocalProcessIdentity();
  const CompactionAttempt attempt{compaction->reservation_job_id_,
                                  compaction->reservation_attempt_};
  auto identify_batch = [&](SubcompactionGroupBatch* batch) {
    int task = batch->task_begin;
    for (auto& arg : *batch->arg.mutable_do_sub_compaction_arg_list()) {
      arg.set_job_id(attempt.first);
      arg.set_attempt(attempt.second);
      arg.set_task_id(task++);
      arg.set_manager_node_id(manager.physical_node_id);
      arg.set_manager_boot_inc(manager.boot_inc);
    }
  };
  expect_sub_compaction_cnt = node_we_can_use_cnt;
  if (compaction->level() == 0) {
    if (is_l0_intra) {
      expect_sub_compaction_cnt = std::max<size_t>(2, node_we_can_use_cnt);
    } else if (is_tiered_or_intra_l0) {
      expect_sub_compaction_cnt = std::max<size_t>(2, node_we_can_use_cnt * 2);
    } else {
      expect_sub_compaction_cnt = 2;
    }
  }
#else
  expect_sub_compaction_cnt = 1;
#endif

#ifdef SUB_COMPACTION
  // Post a local sub to subCom2. XzDK ctor/prefetch stay on that
  // worker (XzDKClient is TLS). Do not spawn threads. Call as soon
  // as this sub's data_blocks is filled when every sub is local
  // (single executor): later splits overlap prefetch. Multi-executor
  // jobs post after assign, still before waiting.
  auto post_one_local_sub = [&](SubCompactionMeta* sub, int n_local) {
    if (!sg1_armed) {
      sg1.Notify();
      sg1_armed = true;
    }
    auto* parg = new SubCompactionParallelArg{
        .owner = this,
        .sg = sg1.RegisterSubSignal(),
        .sub_compaction = sub,
        .min_seq = min_seq,
        .n_local = n_local,
    };
    sub_compaction_parallel_arg_list.emplace_back(parg);
    sub_compaction_parallel_worker.PostWork(run_local_sub, parg);
  };
#endif

  {
    std::vector<SubcompactionRange> ranges;
    job_status = PlanSubcompactionRanges(
        all_boundaries, selection.reuse_positions, round_cnt,
        expect_sub_compaction_cnt, kDoSubCompactionGroupMaxBytes,
        *work_arg->icmp, &ranges);
    if (!job_status.ok()) {
      finish_before_dispatch(job_status);
      return;
    }

    sub_compactions.reserve(ranges.size());
#ifdef SUB_COMPACTION
    sub_compaction_parallel_arg_list.reserve(ranges.size());
#endif
    std::vector<size_t> round_scan_index(round_cnt);
    for (auto& range : ranges) {
      auto& sub =
          sub_compactions.emplace_back(work_arg->compact->compaction->level());
      sub.output_level = compaction->output_level();
      sub.storage_slot = work_arg->compact->storage_slot;
      sub.preserve_tombstones = !work_arg->compact->may_drop_bottom_tombstones;
      sub.min_internal_key_include = range.lower.ToString();
      sub.max_internal_key_not_include = range.upper.ToString();
      sub.reuse_gap_starts = std::move(range.reuse_gap_starts);
      sub.data_blocks.resize(round_cnt);

      for (size_t r = 0; r < round_cnt; ++r) {
        const auto& blocks = data_block_not_move[r];
        auto before_lower = [&](const DataBlockMeta* block) {
          return !range.lower.empty() &&
                 work_arg->icmp->Compare(block->max_internal_key, range.lower) <
                     0;
        };
        size_t& first = round_scan_index[r];
        while (first < blocks.size() && before_lower(blocks[first])) {
          ++first;
        }
        for (size_t i = first; i < blocks.size(); ++i) {
          const auto* block = blocks[i];
          if (!range.upper.empty() &&
              work_arg->icmp->Compare(block->min_internal_key, range.upper) >=
                  0) {
            break;
          }
          if (i == first || !before_lower(block)) {
            sub.data_blocks[r].push_back({block->offset, block->size});
          }
        }
      }

#ifdef SUB_COMPACTION
      if (!work_arg->shadow_only && node_we_can_use_cnt == 1 &&
          home_node <= 0) {
        const int n_local =
            static_cast<int>(std::max(expect_sub_compaction_cnt, size_t{1}));
        post_one_local_sub(&sub, n_local);
        local_subs_posted = true;
      }
#endif
    }
    sub_compaction_cnt = sub_compactions.size();
  }

  if (fa_compact_l0) {
    thread_safe_print::FaTs(
        "compact_l0_enter", " inputs0=", compaction->num_input_files(0),
        " intra=", is_l0_intra, " reuse=", data_blocks_to_move.size(),
        " subtasks=", sub_compaction_cnt, " nodes=", node_we_can_use_cnt,
        " type=", static_cast<int>(type));
  }

  if (io_rec.on) {
    io_rec.subs = static_cast<int>(sub_compaction_cnt);
    for (const auto& sc : sub_compactions) {
      for (const auto& round : sc.data_blocks) {
        for (const auto& blk : round) {
          compaction_io_probe::AccMeta(&io_rec.r_pay, &io_rec.r_io, blk);
        }
      }
    }
  }

  // Test-only shadow planner: digest fill and print run only when
  // ELSMTREE_SHADOW_PLANNER=1 was set at Open. Formal rounds leave
  // the flag false, so this block is a single job-level check.
  if (this->enable_shadow_planner_) {
    CompactionPlanDigest plan_digest;
    {
      Compaction* shadowed = work_arg->compact->compaction;
      for (int which_level = 0; which_level < 2; ++which_level) {
        const int file_cnt = shadowed->num_input_files(which_level);
        for (int fi = 0; fi < file_cnt; ++fi) {
          plan_digest.input_files.push_back(
              shadowed->input(which_level, fi)->number);
        }
      }
    }
    SortDedup(&plan_digest.input_files);
    for (const auto& sc : sub_compactions) {
      plan_digest.ordered_boundaries.push_back(sc.max_internal_key_not_include);
    }
    for (const auto& per_round : data_block_not_move) {
      for (const DataBlockMeta* reused : per_round) {
        for (uint64_t off : reused->offset) {
          plan_digest.reuse_block_ids.push_back(off);
        }
      }
    }
    SortDedup(&plan_digest.reuse_block_ids);
    plan_digest.subtask_count = static_cast<uint32_t>(sub_compaction_cnt);
    if (work_arg->shadow_only) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_shadow mirror_edit=", work_arg->shadow_mirror_edit,
          " shard=", work_arg->compact->compaction->planner_shard_id_,
          " digest=", EncodePlanDigest(plan_digest));
    } else {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_plan job_id=",
          work_arg->compact->compaction->reservation_job_id_,
          " shard=", work_arg->compact->compaction->planner_shard_id_,
          " mirror_edit=", this->last_completed_client_edit_id_,
          " digest=", EncodePlanDigest(plan_digest));
    }
  }
  if (work_arg->shadow_only) {
    finish_before_dispatch(Status::OK());
    return;
  }

  int main_task_begin = 0;
  int main_task_count = 0;
  uint64_t sub_t0_ns = 0;
  {
#ifdef SUB_COMPACTION
    const uint64_t start_offset = this->subcompaction_assign_round_.fetch_add(
        1, std::memory_order_relaxed);
    int assign_nodes = static_cast<int>(node_we_can_use_cnt);
    uint64_t assign_offset = start_offset;
    const bool skip_local_executor = home_node < 0 && !is_tiered_or_intra_l0 &&
                                     type != kMain && assign_nodes > 1;
    if (home_node >= 0) {
      assign_nodes = 1;
      assign_offset = 0;
    } else if (skip_local_executor) {
      assign_nodes -= 1;
    }
    auto slices = AssignSubcompactionTasks(static_cast<int>(sub_compaction_cnt),
                                           assign_nodes, assign_offset);
    if (home_node >= 0) {
      for (auto& slice : slices) {
        slice.node_index = home_node;
      }
    } else if (skip_local_executor) {
      for (auto& slice : slices) {
        slice.node_index += 1;
      }
    }
    const bool has_remote_work =
        std::any_of(slices.begin(), slices.end(),
                    [](const auto& slice) { return slice.node_index != 0; });
    if (has_remote_work && type == kMain) {
      const Status hold = AcquireSubworkHold(
          manager.physical_node_id, attempt, work_arg->compact->storage_slot,
          compaction->input_version_->GcVtSeq());
      if (!hold.ok()) {
        AbortCompactionAttempt(work_arg->compact,
                               hold.IsAborted() ? Status::OK() : hold,
                               work_arg->admitted_kind);
        delete work_arg;
        return;
      }
    }
    for (auto& slice : slices) {
      slice.node_index = available_nodes[slice.node_index];
      if (slice.node_index == 0) {
        main_task_begin = slice.task_begin;
        main_task_count = slice.task_count;
        continue;
      }
      const int grpc_i = slice.node_index - 1;
      if (grpc_i < 0 ||
          grpc_i >= static_cast<int>(work_arg->exec_clients->size())) {
        continue;
      }
      auto* this_grpc_client =
          work_arg->exec_clients->at(static_cast<size_t>(grpc_i));
      if (this_grpc_client == nullptr) {
        if (job_status.ok()) {
          job_status = Status::IOError("DoSubCompactionGroup client is null");
        }
        continue;
      }
      std::vector<SubcompactionGroupBatch> batches;
      FillSubcompactionGroupBatches(sub_compactions, min_seq, slice.task_begin,
                                    slice.task_count,
                                    kDoSubCompactionGroupMaxBytes, &batches);
      for (auto& batch : batches) {
        identify_batch(&batch);
        grpc_group_sub_compaction_wait_list.emplace_back(
            XZ_GRPC_ASYNC_CALL_NO_DEADLINE(this_grpc_client,
                                           DoSubCompactionGroup, batch.arg));
        remote_dispatch_nodes.push_back(slice.node_index);
        remote_dispatch_counts.push_back(batch.task_count);
        remote_task_begins.push_back(batch.task_begin);
      }
      if (slice.node_index <
          static_cast<int>(this->subcompaction_dispatched_.size())) {
        this->subcompaction_dispatched_[slice.node_index]->fetch_add(
            static_cast<uint64_t>(slice.task_count), std::memory_order_relaxed);
      }
    }
    if (type != kMain && this->enable_compaction_trace_) {
      // Module 7 (S6): owner dispatch evidence -- physical ids of the
      // peers that received subtasks (empty when all ran locally).
      std::string peers;
      for (int remote_node : remote_dispatch_nodes) {
        if (remote_node >= 1 &&
            remote_node < static_cast<int>(peer_compute_ids_.size()) + 1) {
          peers += std::to_string(
              peer_compute_ids_[static_cast<size_t>(remote_node - 1)]);
          peers.push_back(':');
        }
      }
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_job job_id=",
          work_arg->compact->compaction->reservation_job_id_,
          " shard=", work_arg->compact->compaction->planner_shard_id_,
          " owner=", versions_->self_node_id_.load(std::memory_order_relaxed),
          " phase=dispatch peers=", peers);
    }
    if (main_task_count > 0 &&
        0 < static_cast<int>(this->subcompaction_dispatched_.size())) {
      this->subcompaction_dispatched_[0]->fetch_add(
          static_cast<uint64_t>(main_task_count), std::memory_order_relaxed);
    }
    if (local_subs_posted) {
      main_task_begin = 0;
      main_task_count =
          static_cast<int>(sub_compaction_parallel_arg_list.size());
    }
#else
    main_task_begin = 0;
    main_task_count = static_cast<int>(sub_compaction_cnt);
#endif
  }

  if (io_rec.on) {
    io_rec.plan_us = (compaction_io_probe::NowNs() - io_rec.t0_ns) / 1000ull;
    sub_t0_ns = compaction_io_probe::NowNs();
  }
  {
    {
#ifdef SUB_COMPACTION
      if (!local_subs_posted) {
        sub_compaction_parallel_arg_list.reserve(
            static_cast<size_t>(main_task_count));
        for (int i = 0; i < main_task_count; ++i) {
          post_one_local_sub(
              &sub_compactions[static_cast<size_t>(main_task_begin + i)],
              main_task_count);
        }
        local_subs_posted = main_task_count > 0;
      }
#else
      for (int i = 0; i < main_task_count; ++i) {
        my_signal::MySignal sgx;
        sgx.Notify();
        auto* arg = new SubCompactionParallelArg{
            .owner = this,
            .sg = sgx.RegisterSubSignal(),
            .sub_compaction =
                &sub_compactions[static_cast<size_t>(main_task_begin + i)],
            .min_seq = min_seq,
            .n_local = main_task_count,
        };
        sub_compaction_parallel_arg_list.emplace_back(arg);
        sub_compaction_parallel_worker.PostWork(run_local_sub, arg);
        sgx.Wait();
      }
#endif
    }

    {
      std::vector<SubCompactionRet> ordered_rets(sub_compaction_cnt);
      std::vector<char> slot_filled(sub_compaction_cnt, 0);
      auto place_ret = [&](int task_index, SubCompactionRet&& ret) {
        if (task_index < 0 ||
            task_index >= static_cast<int>(sub_compaction_cnt)) {
          if (job_status.ok()) {
            job_status =
                Status::Corruption("subcompaction result index out of range");
          }
          return;
        }
        ordered_rets[static_cast<size_t>(task_index)] = std::move(ret);
        slot_filled[static_cast<size_t>(task_index)] = 1;
      };

      if (main_task_count > 0) {
#ifdef SUB_COMPACTION
        sg1.Wait();
#endif
        for (int i = 0; i < main_task_count; ++i) {
          SubCompactionParallelArg* parg =
              sub_compaction_parallel_arg_list[static_cast<size_t>(i)].get();
          place_ret(main_task_begin + i, std::move(parg->ret));
        }
        if (0 < static_cast<int>(this->subcompaction_completed_.size())) {
          this->subcompaction_completed_[0]->fetch_add(
              static_cast<uint64_t>(main_task_count),
              std::memory_order_relaxed);
        }
      }

      if (this->storage_failover_frozen_.load(std::memory_order_relaxed) ||
          not_compact_mode.load(std::memory_order_relaxed) ||
          XzGrpcShutdownRequested()) {
        for (auto& call : grpc_group_sub_compaction_wait_list) {
          call->TryCancel();
        }
      }
      std::set<int> unavailable_nodes;
      for (int i = 0; i < grpc_group_sub_compaction_wait_list.size(); ++i) {
        DoSubCompactionGroupReply group_reply;
        if (this->storage_failover_frozen_.load(std::memory_order_relaxed) ||
            not_compact_mode.load(std::memory_order_relaxed) ||
            XzGrpcShutdownRequested()) {
          grpc_group_sub_compaction_wait_list[i]->TryCancel();
        }
        grpc_group_sub_compaction_wait_list[i]->Wait();
        grpc_group_sub_compaction_wait_list[i]->GetReplyMove(group_reply);
        const int node = i < static_cast<int>(remote_dispatch_nodes.size())
                             ? remote_dispatch_nodes[static_cast<size_t>(i)]
                             : -1;
        const int ntasks = i < static_cast<int>(remote_dispatch_counts.size())
                               ? remote_dispatch_counts[static_cast<size_t>(i)]
                               : -1;
        const int reply_cnt = group_reply.do_sub_compaction_reply_list_size();
        const grpc::Status& rpc_st =
            *grpc_group_sub_compaction_wait_list[i]->GetStatus();
        if (!rpc_st.ok() || group_reply.executor_unavailable()) {
          unavailable_nodes.insert(node);
          if (node >= 1 &&
              node < static_cast<int>(subcompaction_completed_.size())) {
            subcompaction_completed_[node]->fetch_add(
                static_cast<uint64_t>(ntasks), std::memory_order_relaxed);
          }
          continue;
        }
        const int task_begin = i < static_cast<int>(remote_task_begins.size())
                                   ? remote_task_begins[static_cast<size_t>(i)]
                                   : -1;
        if (i < remote_dispatch_nodes.size()) {
          if (node >= 0 &&
              node < static_cast<int>(this->subcompaction_completed_.size())) {
            this->subcompaction_completed_[node]->fetch_add(
                static_cast<uint64_t>(ntasks), std::memory_order_relaxed);
          }
          if (task_begin >= 0 && reply_cnt != ntasks && job_status.ok()) {
            job_status =
                Status::Corruption("DoSubCompactionGroup reply count mismatch");
          }
        }
        int j = 0;
        for (const auto& r : group_reply.do_sub_compaction_reply_list()) {
          if (j >= ntasks) break;
          SubCompactionRet ret;
          DoSubCompactionReply2SubCompactionRet(r, ret);
          place_ret(task_begin + j, std::move(ret));
          ++j;
        }
      }

#ifdef SUB_COMPACTION
      if (job_status.ok() && !unavailable_nodes.empty()) {
        const auto can_retry = [&] {
          return !storage_failover_frozen_.load(std::memory_order_acquire) &&
                 !shutting_down_.load(std::memory_order_acquire) &&
                 !not_compact_mode.load(std::memory_order_relaxed) &&
                 !XzGrpcShutdownRequested();
        };
        job_status = RetryMissingSubcompactions(
            &slot_filled, &ordered_rets, [&](int task, SubCompactionRet* ret) {
              const auto live = SnapshotExecutorPeers();
              for (int node : available_nodes) {
                if (!can_retry())
                  return Status::Aborted("subcompaction attempt stopped");
                if (node == 0 || unavailable_nodes.contains(node)) continue;
                const auto id = peer_compute_ids_[node - 1];
                if (std::none_of(
                        live->begin(), live->end(),
                        [&](const auto& peer) { return peer.node_id == id; })) {
                  continue;
                }
                std::vector<SubcompactionGroupBatch> batches;
                FillSubcompactionGroupBatches(sub_compactions, min_seq, task, 1,
                                              kDoSubCompactionGroupMaxBytes,
                                              &batches);
                identify_batch(&batches.front());
                auto* client =
                    work_arg->exec_clients->at(static_cast<size_t>(node - 1));
                auto call = XZ_GRPC_ASYNC_CALL_NO_DEADLINE(
                    client, DoSubCompactionGroup, batches.front().arg);
                call->Wait();
                if (!call->GetStatus()->ok() ||
                    call->GetReplyConstRef().executor_unavailable()) {
                  unavailable_nodes.insert(node);
                  continue;
                }
                const auto& reply = call->GetReplyConstRef();
                if (reply.do_sub_compaction_reply_list_size() != 1) {
                  return Status::Corruption(
                      "DoSubCompactionGroup retry reply count mismatch");
                }
                DoSubCompactionReply2SubCompactionRet(
                    reply.do_sub_compaction_reply_list(0), *ret);
                return Status::OK();
              }
              if (!can_retry())
                return Status::Aborted("subcompaction attempt stopped");
              my_signal::MySignal done;
              done.Notify();
              SubCompactionParallelArg local{
                  .owner = this,
                  .sg = done.RegisterSubSignal(),
                  .sub_compaction = &sub_compactions[task],
                  .min_seq = min_seq,
              };
              sub_compaction_parallel_worker.PostWork(run_local_sub, &local);
              done.Wait();
              *ret = std::move(local.ret);
              return Status::OK();
            });
      }
#endif

      for (size_t t = 0; t < sub_compaction_cnt; ++t) {
        if (slot_filled[t] == 0) {
          if (job_status.ok()) {
            job_status = Status::IOError("missing subcompaction result");
          }
          continue;
        }
        Status collect_status = CollectSubCompactionResult(
            std::move(ordered_rets[t]), output_blocks,
            &work_arg->compact->new_data_extents);
        if (!collect_status.ok() && job_status.ok()) {
          job_status = collect_status;
        }
      }
    }
  }  // ts_core: data-block read/merge/write as one interval
  if (io_rec.on && sub_t0_ns != 0) {
    io_rec.sub_us = (compaction_io_probe::NowNs() - sub_t0_ns) / 1000ull;
  }

  if (io_rec.on) {
    for (const auto& blk : output_blocks) {
      compaction_io_probe::AccSizesBlk(&io_rec.w_pay, &io_rec.w_io, blk.size);
    }
  }

  {
#ifndef SUB_COMPACTION
    for (int i = 0; i < empty_sub_compaction_wait_list.size(); ++i) {
      EmptyTestReply reply;
      empty_sub_compaction_wait_list[i]->Wait();
      empty_sub_compaction_wait_list[i]->GetReplyMove(reply);
      if (!empty_sub_compaction_wait_list[i]->GetStatus()->ok() &&
          job_status.ok()) {
        job_status = Status::IOError("EmptyTest RPC failed");
      }
    }
#endif
  }

  if (!job_status.ok()) {
    this->AbortCompactionAttempt(
        work_arg->compact, job_status.IsAborted() ? Status::OK() : job_status,
        work_arg->admitted_kind);
    delete work_arg;
    return;
  }

  for (const auto& block : output_blocks) {
    if (block.min_internal_key.size() < 8 ||
        block.max_internal_key.size() < 8 ||
        internal_comparator_.Compare(block.min_internal_key,
                                     block.max_internal_key) > 0) {
      job_status = Status::Corruption("invalid output block bounds");
      break;
    }
  }
  if (job_status.ok()) {
    data_blocks_new.reserve(data_blocks_to_move.size() + output_blocks.size());
    auto reused = data_blocks_to_move.begin();
    for (auto& output : output_blocks) {
      while (reused != data_blocks_to_move.end() &&
             internal_comparator_.Compare((*reused)->min_internal_key,
                                          output.min_internal_key) < 0) {
        data_blocks_new.push_back(*reused++);
      }
      data_blocks_new.push_back(&output);
    }
    data_blocks_new.insert(data_blocks_new.end(), reused,
                           data_blocks_to_move.end());
    for (size_t i = 1; i < data_blocks_new.size(); ++i) {
      const int cmp =
          internal_comparator_.Compare(data_blocks_new[i - 1]->max_internal_key,
                                       data_blocks_new[i]->min_internal_key);
      if (cmp >= 0) {
        job_status = Status::Corruption("overlapping compaction output blocks");
        break;
      }
    }
  }
  if (!job_status.ok()) {
    this->AbortCompactionAttempt(work_arg->compact, job_status,
                                 work_arg->admitted_kind);
    delete work_arg;
    return;
  }

  {
    const uint64_t sst_t0_ns = io_rec.on ? compaction_io_probe::NowNs() : 0;
    Status write_status;
    {
      write_status = WriteCompactionOutputTables(
          work_arg->compact, data_blocks_new,
          work_arg->compact->compaction->MaxOutputFileSize(),
          this->options_.block_size,
          [this](::leveldb::CompactionState* compact) {
            return this->OpenCompactionOutputFile(compact);
          },
          [this](::leveldb::CompactionState* compact, Iterator* input) {
            return this->FinishCompactionOutputFile(compact, input);
          });
    }
    if (io_rec.on) {
      io_rec.sst_us = (compaction_io_probe::NowNs() - sst_t0_ns) / 1000ull;
    }
    if (!write_status.ok() && job_status.ok()) {
      job_status = write_status;
    }

    if (!job_status.ok()) {
      this->AbortCompactionAttempt(work_arg->compact, job_status,
                                   work_arg->admitted_kind);
      delete work_arg;
      return;
    }

    compaction->AddInputDeletions(compaction->edit());
    AddCompactionOutputFiles(work_arg->compact);
  }

  StagingHandle gc_staging;
  std::shared_ptr<VersionBlockGcSlot> gc_slot;
  if (!deleted_blocks_ret.empty()) {
    std::sort(deleted_blocks_ret.begin(), deleted_blocks_ret.end());
    deleted_blocks_ret.erase(
        std::unique(deleted_blocks_ret.begin(), deleted_blocks_ret.end()),
        deleted_blocks_ret.end());
    const int slot = work_arg->compact->storage_slot;
    gc_slot = GetOrCreateGcSlot(spdk_env_->GetPoolIncarnation(slot), slot);
    const uint64_t job_id = compaction->reservation_job_id_;
    const uint64_t attempt = compaction->reservation_attempt_;
    const uint64_t attempt_id = CompactionGcAttemptId(job_id, attempt);
    Status staged =
        gc_slot == nullptr || attempt_id == 0
            ? Status::IOError("compaction GC slot or attempt unavailable")
            : gc_slot->StageRetiredBlocks(
                  attempt_id, VersionBlockGcSlot::StagingName(job_id, attempt),
                  deleted_blocks_ret, spdk_env_->GetDataBlockCount(slot),
                  &gc_staging);
    if (!staged.ok()) {
      AbortCompactionAttempt(work_arg->compact, staged,
                             work_arg->admitted_kind);
      delete work_arg;
      return;
    }
  }

  auto log_l0_done = [&] {
    if (fa_compact_l0) {
      thread_safe_print::FaTs(
          "compact_l0_done", " inputs0=", compaction->num_input_files(0),
          " outputs=", work_arg->compact->outputs.size(),
          " intra=", is_l0_intra, " reuse=", data_blocks_to_move.size(),
          " subtasks=", sub_compaction_cnt, " ok=", 1,
          " type=", static_cast<int>(type));
    }
  };

  {
    if (this->type == kMain) {
      // main manager: in-process authoritative install (unchanged).
      work_arg->compact->compaction->auth_commit_start_us_ = AuthSteadyUs();
      log_l0_done();
      this->EnqueuePendingEdit(new LazyAppendLogArg{
          .edit = new VersionEdit{std::move(
              *work_arg->compact->compaction->edit())},
          .compact_mem_table_callback_arg = nullptr,
          .compaction_callback_arg =
              new CompactionCallBackArg{
                  .c = work_arg->compact->compaction,
                  .cs = work_arg->compact,
                  .background_compaction_scheduled_cnt =
                      &this->background_compaction_scheduled_cnt_,
                  .admitted_kind = work_arg->admitted_kind},
          .signal = nullptr,
          .compaction_install = true,
          .gc_staging = std::move(gc_staging),
          .gc_slot = std::move(gc_slot)});
      this->mutex_.Lock();
      this->MaybeScheduleCompaction();
      this->mutex_.Unlock();
      io_rec.ok = 1;
    } else {
      // Module 7 (S3): non-main manager must NOT install locally. The
      // Authority (on main) is the truth: Commit RPC carries the
      // Prepared payload and main writes the MANIFEST + outbox.
      Compaction* c = work_arg->compact->compaction;
      CommitCompactionArg commit_arg;
      commit_arg.set_epoch(
          this->authority_epoch_.load(std::memory_order_acquire));
      commit_arg.set_membership_epoch(this->CurrentMembershipEpoch());
      commit_arg.set_storage_slot(work_arg->compact->storage_slot);
      commit_arg.set_job_id(c->reservation_job_id_);
      commit_arg.set_attempt(c->reservation_attempt_);
      VersionEditLight vel_light;
      vel_light.deleted_files_ = c->edit()->deleted_files_;
      vel_light.new_files_ = c->edit()->new_files_;
      VersionEditLightToPb(vel_light, commit_arg.mutable_vel(), true);
      commit_arg.set_shard_id(c->planner_shard_id_);
      commit_arg.set_cursor(this->versions_->ShardCursor(c->planner_shard_id_));
      if (gc_slot != nullptr) {
        auto* staging = commit_arg.mutable_gc_staging();
        staging->set_attempt_id(gc_staging.staging_name);
        staging->set_chunk_count(gc_staging.chunk_count);
        staging->set_block_count(gc_staging.block_count);
        staging->set_pool_incarnation(gc_staging.pool_incarnation);
        staging->set_slot_id(gc_staging.slot_id);
        staging->set_db_incarnation(gc_staging.db_incarnation);
      }
      if (this->enable_compaction_trace_) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_job job_id=", c->reservation_job_id_,
            " shard=", c->planner_shard_id_, " owner=",
            this->versions_->self_node_id_.load(std::memory_order_relaxed),
            " phase=commit");
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_job job_id=", c->reservation_job_id_,
            " attempt=", c->reservation_attempt_,
            " shard=", c->planner_shard_id_, " owner=",
            this->versions_->self_node_id_.load(std::memory_order_relaxed),
            " level=", c->level(), " phase=commit");
      }
      if (wait_main_.waiting.load(std::memory_order_acquire)) {
        MutexLock lock(&mutex_);
        HoldCompactionLocked(
            {work_arg->compact, std::move(gc_staging), std::move(gc_slot)},
            work_arg->admitted_kind);
        delete work_arg;
        return;
      }
      CommitCompactionReply commit_reply;
      c->auth_commit_start_us_ = AuthSteadyUs();
      const auto commit_start = std::chrono::steady_clock::now();
      // NOTE: this worker body runs WITHOUT DBImpl::mutex_ (the main
      // branch above locks/unlocks explicitly). The Commit RPC needs no
      // lock juggling; the post-commit cleanup takes the lock itself.
      const auto call = XZ_GRPC_SYNC_CALL(this->grpc_to_db_manager_node,
                                          CommitCompaction, commit_arg);
      const bool commit_delivered = call->GetStatus()->ok();
      if (commit_delivered) call->GetReplyMove(commit_reply);
      if (this->enable_compaction_trace_) {
        this->elsm_commit_rpc_count_.fetch_add(1, std::memory_order_relaxed);
        this->elsm_commit_rpc_micros_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - commit_start)
                    .count()),
            std::memory_order_relaxed);
      }
      const auto outcome =
          ClassifyMainReply(commit_delivered, commit_reply.status());
      if (outcome != MainReply::kRejected) {
        MutexLock lock(&mutex_);
        if (outcome == MainReply::kWaitMain)
          EnterWaitMainLocked(commit_arg.epoch());
        if (HoldCompactionLocked(
                {work_arg->compact, std::move(gc_staging), std::move(gc_slot)},
                work_arg->admitted_kind)) {
          delete work_arg;
          return;
        }
        EmitAuthJobTiming(
            this, c, this->self_compute_id_.load(std::memory_order_relaxed));
        log_l0_done();
        // Mirror main's apply path ownership exactly:
        // CleanupCompaction erases the outputs from pending_outputs_
        // and DELETES the CompactionState; only the Compaction* is
        // deleted by the caller afterwards. Deleting work_arg->compact
        // here would be a double free + use-after-free.
        this->CleanupCompaction(work_arg->compact, true);
        this->NoteCompactionJobFinished(c);
        c->ReleaseInputs();
        this->FinishAdmittedBgWork(work_arg->admitted_kind);
        this->background_work_finished_signal_.SignalAll();
        this->MaybeScheduleCompaction();
        delete c;
        io_rec.ok = 1;
        if (this->enable_compaction_trace_) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "elsm_job phase=collect");
        }
      } else {
        if (gc_slot != nullptr) {
          Status cleanup =
              gc_slot->CleanupUnsealedStaging(gc_staging.staging_name);
          if (!cleanup.ok()) {
            MutexLock lock(&mutex_);
            RecordBackgroundError(cleanup);
          }
        }
        const auto& error = commit_reply.status();
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "elsm_job commit failed:", error);
        const bool stale_epoch = IsStaleEpochStatus(error);
        if (stale_epoch) {
          this->versions_->membership_confirmed_.store(
              false, std::memory_order_release);
          this->elsm_stale_epoch_.fetch_add(1, std::memory_order_relaxed);
        }
        ReclaimCompactionOutputFiles(this->spdk_env_, this->dbname_,
                                     work_arg->compact->outputs,
                                     work_arg->compact->storage_slot);
        ReclaimCompactionDataBlocks(this->spdk_env_,
                                    &work_arg->compact->new_data_extents,
                                    work_arg->compact->storage_slot);
        const uint64_t job_id = c->reservation_job_id_;
        const uint64_t attempt = c->reservation_attempt_;
        this->mutex_.Lock();
        this->CleanupCompaction(work_arg->compact, false);
        this->NoteCompactionJobFinished(c);
        c->ReleaseInputs();
        this->mutex_.Unlock();
        delete c;
        // Stale-epoch Commit is fenced on Authority; Abort RPC
        // would be fenced too. Leave the reservation for watchdog.
        if (!stale_epoch) {
          const uint64_t authority_epoch =
              this->authority_epoch_.load(std::memory_order_acquire);
          this->SendAbortCompactionRpc(job_id, attempt, authority_epoch,
                                       this->CurrentMembershipEpoch());
        }
        this->mutex_.Lock();
        this->FinishAdmittedBgWork(work_arg->admitted_kind);
        if (!stale_epoch &&
            !this->shutting_down_.load(std::memory_order_acquire)) {
          this->MaybeScheduleCompaction();
        }
        this->background_work_finished_signal_.SignalAll();
        this->mutex_.Unlock();
      }
    }
  }

  delete work_arg;
}
class DataBlockInterator : public Iterator {
 public:
  DataBlockInterator(std::vector<DataBlockMetaLight>* data_blocks, Env* env)
      : data_blocks(data_blocks),
        data_block_cnt(data_blocks->size()),
        env(env) {
    dma_buffer.resize(data_block_cnt);
    buffer_size.resize(data_block_cnt);
    data_block_read_signal.reserve(data_block_cnt);
    my_signal::MySignal* signal = nullptr;
    for (int i = 0; i < data_block_cnt; ++i) {
      data_block_read_signal.emplace_back(
          std::make_unique<my_signal::MySignal>());
      signal = data_block_read_signal.back().get();

      std::vector<BlockHandle> block_handle_list;
      for (int j = 0; j < (*data_blocks)[i].offset.size(); ++j) {
        BlockHandle bh;
        bh.set_offset((*data_blocks)[i].offset[j]);
        bh.set_size((*data_blocks)[i].size[j]);
        block_handle_list.push_back(bh);
      }

      env->AllocateDmaBufferAndReadFromDataBlockAsync(
          signal->HoldDataUntilWaitOK(std::move(block_handle_list)),
          &dma_buffer[i], &buffer_size[i], signal);
    }
  }

  ~DataBlockInterator() override {
    for (int i = 0; i < data_block_cnt; ++i) {
      env->FreeDmaBuffer(dma_buffer[i]);
    }
  }

  [[nodiscard]] bool Valid() const override {
    return (index >= 0 && index < data_blocks->size());
  }

  void SeekToFirst() override { index = 0; }

  void SeekToLast() override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "seek to last not supported");
  }

  void Seek(const Slice& /*target*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr("seek not supported");
  }

  void Next() override { index++; }

  void Prev() override {
    thread_safe_print::ThreadSafePrintLineToStdErr("prev not supported");
  }

  [[nodiscard]] Slice key() const override { return {}; }

  [[nodiscard]] Slice value() override {
#ifndef TEST_TD_RW_BREAKDOWN
    data_block_read_signal[index]->Wait();
#endif
    Slice ret{dma_buffer[index], buffer_size[index]};
    return ret;
  }

  [[nodiscard]] Status status() const override { return Status::OK(); }

  std::vector<DataBlockMetaLight>* data_blocks;
  std::vector<std::unique_ptr<my_signal::MySignal>> data_block_read_signal;
  std::vector<char*> dma_buffer;
  std::vector<uint64_t> buffer_size;
  Env* env;
  uint64_t data_block_cnt;
  int index = 0;
};  // class DataBlockInterator

#ifdef USE_OPT_NVMF_COMPACTION
struct XzdkOutputBlockSlab {
  static constexpr uint64_t kSlabBlocks = 128;

  ~XzdkOutputBlockSlab() { ReturnUnused(); }

  XzdkOutputBlockSlab(Env* env, int storage_slot, uint64_t generation)
      : env_(env), storage_slot_(storage_slot), generation_(generation) {}
  XzdkOutputBlockSlab(const XzdkOutputBlockSlab&) = delete;
  XzdkOutputBlockSlab& operator=(const XzdkOutputBlockSlab&) = delete;
  XzdkOutputBlockSlab(XzdkOutputBlockSlab&&) = delete;
  XzdkOutputBlockSlab& operator=(XzdkOutputBlockSlab&&) = delete;

  void Take(uint64_t n, std::vector<uint64_t>* out) {
    out->clear();
    if (n == 0) {
      return;
    }
    EnsureHave(n);
    assert(remaining_.size() - next_ >= n);
    out->assign(remaining_.begin() + next_, remaining_.begin() + next_ + n);
    next_ += n;
  }

  void Peek(uint64_t n, std::vector<uint64_t>* out) {
    out->clear();
    if (n == 0) {
      return;
    }
    EnsureHave(n);
    out->assign(remaining_.begin() + next_, remaining_.begin() + next_ + n);
  }

  void Consume(uint64_t n) {
    if (n == 0) {
      return;
    }
    assert(remaining_.size() - next_ >= n);
    next_ += n;
  }

  void ReturnUnused() {
    if (env_ == nullptr || next_ >= remaining_.size()) {
      remaining_.clear();
      next_ = 0;
      return;
    }
    std::vector<uint64_t> leftover(remaining_.begin() + next_,
                                   remaining_.end());
    remaining_.clear();
    next_ = 0;
    env_->ReturnDataBlockExtents(
        env_->GetBlockReturnExtents(std::move(leftover), storage_slot_,
                                    generation_),
        storage_slot_);
  }

 private:
  void EnsureHave(uint64_t n) {
    uint64_t have = (next_ < remaining_.size()) ? remaining_.size() - next_ : 0;
    if (have >= n) {
      return;
    }
    if (next_ > 0) {
      remaining_.erase(remaining_.begin(), remaining_.begin() + next_);
      next_ = 0;
      have = remaining_.size();
      if (have >= n) {
        return;
      }
    }
    std::vector<uint64_t> more;
    env_->AllocateDataBlock(std::max(n - have, kSlabBlocks), more,
                            storage_slot_);
    remaining_.insert(remaining_.end(), more.begin(), more.end());
  }

  Env* const env_;
  const int storage_slot_;
  const uint64_t generation_;
  std::vector<uint64_t> remaining_;
  uint64_t next_ = 0;
};

struct XzdkBlockWriter {
  XzdkBlockWriter(spdk_env::XzDK* xzdk,
                  const std::shared_ptr<my_signal::MySignal>& parent, Env* env,
                  int storage_slot)
      : xzdk_(xzdk), parent_(parent), env_(env), storage_slot_(storage_slot) {}

  ~XzdkBlockWriter() {
    for (const auto& wait : write_waits_) {
      spdk_env::UnregisterXzdkIoWait(wait.first, wait.second);
    }
  }

  void RememberWriteWait(const std::string& dest_ip, my_signal::MySignal* sg) {
    if (sg == nullptr || dest_ip.empty()) {
      return;
    }
    for (const auto& e : write_waits_) {
      if (e.second == sg && e.first == dest_ip) {
        return;
      }
    }
    spdk_env::RegisterXzdkIoWait(dest_ip, sg,
                                 spdk_env::XzdkIoWaitKind::kCompaction);
    write_waits_.emplace_back(dest_ip, sg);
  }

  [[nodiscard]] bool HasUnreachableDest() const {
    for (const auto& wait : write_waits_) {
      if (xz_rdma::XzSockWrapper::ServerUnreachable(wait.first)) {
        return true;
      }
    }
    return false;
  }

  static uint64_t PadToDataBlock(uint64_t n) {
    const uint64_t u = spdk_env::kBytesPreDataBlock;
    return ((n + u - 1) / u) * u;
  }

  void PadTail(spdk_env::XzDKClient::Memory& memory, uint64_t actual,
               uint64_t padded) {
    if (padded > actual) {
      std::memset(memory.data + actual, 0, padded - actual);
    }
  }

  void Add(const std::string& node, uint64_t lba, uint64_t nbytes,
           const char* dma, my_signal::MySignal* sg) {
    if (nbytes == 0) {
      sg->Notify();
      return;
    }
    const uint64_t padded = PadToDataBlock(nbytes);
    auto memory = xzdk_->AllocateMemory(padded);
    if (memory.data == nullptr || memory.size < padded) {
      if (memory.data != nullptr) {
        xzdk_->FreeMemory(memory);
      }
      memory = xzdk_->AllocateMemory(padded);
      if (memory.data == nullptr || memory.size < padded) {
        if (memory.data != nullptr) {
          xzdk_->FreeMemory(memory);
        }
        sg->FailNotify();
        return;
      }
    }
    CopyInto(memory, dma, nbytes);
    PadTail(memory, nbytes, padded);
    SendOne(node, lba, padded, memory, sg);
  }

  [[nodiscard]] bool HasPreparedInplace() const { return prepared_inplace_; }

  bool PrepareInplace(BlockBuilderWithDmaBuffer* bb, XzdkOutputBlockSlab* slab,
                      uint64_t max_raw_bytes) {
    assert(bb != nullptr);
    assert(slab != nullptr);
    assert(!prepared_inplace_);
    assert(prepared_n_ == 0);
    const uint64_t max_padded = PadToDataBlock(max_raw_bytes);
    const uint64_t n = max_padded / spdk_env::kBytesPreDataBlock;
    if (n == 0) {
      return false;
    }
    std::vector<uint64_t> blocks;
    slab->Peek(n, &blocks);
    if (blocks.size() != n || !BlocksConsecutiveSameNode(blocks)) {
      return false;
    }
    std::string* node = nullptr;
    uint64_t lba = 0;
    env_->GetBlockMetaInCopy(blocks[0], &node, &lba, storage_slot_);
    if (node == nullptr) {
      return false;
    }
    auto memory = xzdk_->AllocateMemory(max_padded);
    if (memory.data == nullptr || memory.size < max_padded) {
      if (memory.data != nullptr) {
        xzdk_->FreeMemory(memory);
      }
      return false;
    }
    bb->SetExternalBuffer(memory.data, memory.size);
    prepared_blocks_ = std::move(blocks);
    prepared_memory_ = memory;
    prepared_n_ = n;
    prepared_inplace_ = true;
    prepared_node_ = *node;
    prepared_lba_ = lba;
    slab_ = slab;
    return true;
  }

  void CommitInplace(uint64_t nbytes, my_signal::MySignal* sg,
                     std::vector<uint64_t>* used_blocks) {
    assert(prepared_inplace_);
    assert(slab_ != nullptr);
    if (nbytes == 0) {
      sg->Notify();
      used_blocks->clear();
      AbandonPrepared();
      return;
    }
    const uint64_t padded = PadToDataBlock(nbytes);
    const uint64_t used_n = padded / spdk_env::kBytesPreDataBlock;
    assert(used_n > 0 && used_n <= prepared_blocks_.size());
    assert(padded <= prepared_memory_.size);
    used_blocks->assign(prepared_blocks_.begin(),
                        prepared_blocks_.begin() + used_n);
    slab_->Consume(used_n);
    auto memory = prepared_memory_;
    PadTail(memory, nbytes, padded);
    SendOne(prepared_node_, prepared_lba_, padded, memory, sg);
    prepared_memory_ = {};
    ClearPrepared();
  }

  void AbandonPrepared() {
    if (prepared_memory_.data != nullptr) {
      xzdk_->FreeMemory(prepared_memory_);
      prepared_memory_ = {};
    }
    ClearPrepared();
  }

 private:
  void ClearPrepared() {
    prepared_blocks_.clear();
    prepared_n_ = 0;
    prepared_inplace_ = false;
    prepared_node_.clear();
    prepared_lba_ = 0;
    slab_ = nullptr;
  }

  bool BlocksConsecutiveSameNode(const std::vector<uint64_t>& blocks) const {
    if (blocks.empty()) {
      return false;
    }
    std::string* node0 = nullptr;
    uint64_t lba0 = 0;
    env_->GetBlockMetaInCopy(blocks[0], &node0, &lba0, storage_slot_);
    if (node0 == nullptr) {
      return false;
    }
    const uint64_t lba_step =
        spdk_env::kBytesPreDataBlock / spdk_env::kBytesPreLogicBlock;
    for (size_t i = 1; i < blocks.size(); ++i) {
      std::string* node = nullptr;
      uint64_t lba = 0;
      env_->GetBlockMetaInCopy(blocks[i], &node, &lba, storage_slot_);
      if (node != node0 || lba != lba0 + i * lba_step) {
        return false;
      }
    }
    return true;
  }

  void CopyInto(spdk_env::XzDKClient::Memory& memory, const char* dma,
                uint64_t nbytes) {
    rte_memcpy(memory.data, dma, nbytes);
  }

  void SendOne(const std::string& node, uint64_t lba, uint64_t nbytes,
               spdk_env::XzDKClient::Memory memory, my_signal::MySignal* live) {
    if (live == nullptr) {
      xzdk_->FreeMemory(memory);
      return;
    }
    const std::string& dest_ip =
        my_config::g_xz_config.GetStorageNodeIpMap().at(node);
    if (xz_rdma::XzSockWrapper::ServerUnreachable(dest_ip)) {
      live->FailNotify();
      xzdk_->FreeMemory(memory);
      return;
    }
    RememberWriteWait(dest_ip, parent_.get());
    spdk_env::XzDKClient* client = nullptr;
    try {
      client = GetClient(dest_ip, my_config::g_xz_config.GetXzOtherSockPort(),
                         xzdk_);
    } catch (const std::exception& e) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "xzdk write GetClient failed", dest_ip, e.what());
      live->FailNotify();
      xzdk_->FreeMemory(memory);
      return;
    }

    const auto each_head_size = sizeof(spdk_env::WriteBlocksArg);
    const uint64_t cmd_bytes = each_head_size + sizeof(spdk_env::WriteTask);

    struct SendArg {
      std::atomic<uint64_t> left_use_cnt{0};
      std::vector<spdk_env::XzIbvSendRequestWrap> tasks;
      std::vector<spdk_env::XzDKClient::Memory> m;
      spdk_env::XzDK* xzdk = nullptr;
      std::weak_ptr<my_signal::MySignal> parent;
      my_signal::MySignal* signal = nullptr;
      void FreeOnce() {
        if (left_use_cnt.fetch_sub(1) == 1) {
          for (auto& mm : m) {
            xzdk->FreeMemory(mm);
          }
          delete this;
        }
      }
    };

    auto* send_arg = new SendArg{
        .left_use_cnt = 1,
        .xzdk = xzdk_,
        .parent = parent_,
        .signal = live,
    };

    struct spdk_env::WriteBlocksArg arg;
    arg.who_am_i = spdk_env::GetWhoAmI();
    arg.block_cnt = 1;
    auto m = xzdk_->AllocateMemory(cmd_bytes);
    if (m.data == nullptr || m.size < cmd_bytes) {
      if (m.data != nullptr) {
        xzdk_->FreeMemory(m);
      }
      delete send_arg;
      live->FailNotify();
      xzdk_->FreeMemory(memory);
      return;
    }
    arg.ToBuffer(m.data);
    spdk_env::WriteTask write_task;
    write_task.lba_offset = lba;
    write_task.to_write_bytes = nbytes;
    write_task.remote_buffer_addr = reinterpret_cast<uint64_t>(memory.data);
    write_task.remote_buffer_rkey = memory.GetRKey();
    write_task.ret_signal_addr = reinterpret_cast<uint64_t>(live);
    rte_memcpy(m.data + each_head_size, &write_task, sizeof(write_task));
    send_arg->m.push_back(m);

    auto t = spdk_env::XzDKClient::BuildOneSendRequest(
        m, [](void* a) { static_cast<SendArg*>(a)->FreeOnce(); }, send_arg,
        [](void* arg, ibv_wc_status) {
          auto* send = static_cast<SendArg*>(arg);
          if (const auto parent = send->parent.lock()) {
            send->signal->FailNotify();
          }
          send->FreeOnce();
        });
    send_arg->tasks.emplace_back(std::move(t));
    compaction_io_probe::AccXzWrite(nbytes, cmd_bytes);
    compaction_io_probe::AccWrpc();
    struct PayloadHold {
      spdk_env::XzDKClient::Memory mem;
      spdk_env::XzDK* xzdk;
      my_signal::MySignal* signal;
    };
    auto* hold = new PayloadHold{.mem = memory, .xzdk = xzdk_, .signal = live};
    parent_->RegisterCleanupFn(
        [](void* a) {
          auto* h = static_cast<PayloadHold*>(a);
          if (h->signal->Failed()) h->xzdk->WaitIfRetiring();
          h->xzdk->FreeMemory(h->mem);
          delete h;
        },
        hold);
    client->SendRequest(send_arg->tasks);
  }

  spdk_env::XzDK* xzdk_;
  std::shared_ptr<my_signal::MySignal> parent_;
  Env* const env_;
  const int storage_slot_;
  std::vector<std::pair<std::string, my_signal::MySignal*>> write_waits_;
  XzdkOutputBlockSlab* slab_ = nullptr;
  std::vector<uint64_t> prepared_blocks_;
  spdk_env::XzDKClient::Memory prepared_memory_{};
  uint64_t prepared_n_ = 0;
  bool prepared_inplace_ = false;
  std::string prepared_node_;
  uint64_t prepared_lba_ = 0;
};
#endif

void DBImpl::MakeSubSignalAndFlushDataBlockToPool(
    std::vector<std::pair<std::string, std::string>>& min_max_internal_key,
    std::vector<std::vector<BlockHandle>>& all_handles,
    leveldb::BlockBuilder& bb, my_signal::MySignal& signal_for_data_block_write,
    std::string&& min_internal_key, std::string&& max_internal_key,
    int storage_slot
#ifdef USE_OPT_NVMF_COMPACTION
    ,
    XzdkBlockWriter* block_writer, XzdkOutputBlockSlab* output_block_slab
#endif
) {
  min_max_internal_key.emplace_back(std::move(min_internal_key),
                                    std::move(max_internal_key));
  Slice raw_data_block = bb.Finish();

  auto raw_block_size = raw_data_block.size();
  auto new_block_cnt = (raw_block_size + spdk_env::kBytesPreDataBlock - 1) /
                       spdk_env::kBytesPreDataBlock;

  std::vector<BlockHandle> block_handle_list;
  block_handle_list.resize(new_block_cnt);
  int64_t left_size = raw_block_size;  // NOLINT
  int64_t current_size = 0;
  std::vector<uint64_t> blocks_in_data_block_pool;
#ifdef USE_OPT_NVMF_COMPACTION
  assert(output_block_slab != nullptr);
  const bool inplace =
      block_writer != nullptr && block_writer->HasPreparedInplace();
  if (inplace) {
    auto* sg = signal_for_data_block_write.RegisterSubSignalLocked();
    block_writer->CommitInplace(raw_block_size, sg, &blocks_in_data_block_pool);
    assert(blocks_in_data_block_pool.size() ==
           static_cast<size_t>(new_block_cnt));
  } else {
    output_block_slab->Take(new_block_cnt, &blocks_in_data_block_pool);
  }
#else
  spdk_env_->AllocateDataBlock(new_block_cnt, blocks_in_data_block_pool,
                               storage_slot);
#endif

#ifdef USE_OPT_NVMF_COMPACTION
  std::vector<const char*> dma_buffer_list;
  std::vector<my_signal::MySignal*> signal_list;
  std::vector<uint64_t> block_size_list;
  if (!inplace) {
    dma_buffer_list.reserve(new_block_cnt);
    signal_list.reserve(new_block_cnt);
    block_size_list.reserve(new_block_cnt);
  }
#endif

  for (int i = 0; i < new_block_cnt; ++i) {
    auto block_size =
        std::min(left_size, static_cast<int64_t>(spdk_env::kBytesPreDataBlock));
    auto which_block = blocks_in_data_block_pool[i];

#ifndef USE_OPT_NVMF_COMPACTION
    auto* sg = signal_for_data_block_write.RegisterSubSignal();
    const char* dma_buffer = raw_data_block.data() + current_size;
    spdk_env_->WriteToDataBlockFromDmaBufferAsync(which_block, dma_buffer,
                                                  block_size, sg, storage_slot);
#else
    if (!inplace) {
      auto* sg = signal_for_data_block_write.RegisterSubSignalLocked();
      dma_buffer_list.push_back(raw_data_block.data() + current_size);
      signal_list.push_back(sg);
      block_size_list.push_back(block_size);
    }
#endif

    block_handle_list[i].set_offset(which_block);
    block_handle_list[i].set_size(block_size);
    left_size -= block_size;
    current_size += block_size;
  }

#ifdef USE_OPT_NVMF_COMPACTION
  if (!inplace) {
    struct MiniTask {
      std::string* storage_node_name;
      uint64_t lba_offset;
      uint64_t block_size_byte;
      const char* dma_buffer;
      my_signal::MySignal* signal;
    };
    std::map<std::string, std::vector<MiniTask>> tasks_per_storage_node;
    for (int i = 0; i < new_block_cnt; ++i) {
      MiniTask task{};
      auto which_block = blocks_in_data_block_pool[i];
      spdk_env_->GetBlockMetaInCopy(which_block, &task.storage_node_name,
                                    &task.lba_offset, storage_slot);
      task.dma_buffer = dma_buffer_list[i];
      task.signal = signal_list[i];
      task.block_size_byte = block_size_list[i];
      tasks_per_storage_node[*task.storage_node_name].push_back(task);
    }

    TEST_OP_W_BK_W(
        //
        auto start_time = std::chrono::high_resolution_clock::now();
        uint64_t total_write_bytes = 0;
        //
    )

    auto maybe_group_tasks = [](std::vector<MiniTask>& tasks) {
      std::vector<MiniTask> new_tasks;
      for (auto& task : tasks) {
        if (new_tasks.empty()) {
          new_tasks.push_back(task);
        } else {
          auto& last_task = new_tasks.back();
          if ((last_task.block_size_byte % spdk_env::kBytesPreLogicBlock ==
               0) &&
              (last_task.lba_offset + (last_task.block_size_byte /
                                       spdk_env::kBytesPreLogicBlock) ==
               task.lba_offset) &&
              last_task.dma_buffer + last_task.block_size_byte ==
                  task.dma_buffer) {
            last_task.block_size_byte += task.block_size_byte;
            task.signal->Notify();
          } else {
            new_tasks.push_back(task);
          }
        }
      }
      std::swap(tasks, new_tasks);
    };

    for (auto& [storage_node_name, write_tasks] : tasks_per_storage_node) {
      maybe_group_tasks(write_tasks);
      assert(block_writer != nullptr);
      for (auto& task : write_tasks) {
        block_writer->Add(storage_node_name, task.lba_offset,
                          task.block_size_byte, task.dma_buffer, task.signal);
      }
    }
  }

  if (!inplace) {
#endif

    struct FreeDmaBufferArg {
      char* dma_buffer;
    };
    auto* argf = new FreeDmaBufferArg{
        .dma_buffer = bb.ReleaseDmaBufferOwnership(),
    };
    signal_for_data_block_write.RegisterWaitFn(
        [](void* arg) {
          auto* free_arg = static_cast<FreeDmaBufferArg*>(arg);
          spdk_env::DistributedEnvClient::FreeDmaBuffer(free_arg->dma_buffer);
          delete free_arg;
        },
        (void*)argf);

#ifdef USE_OPT_NVMF_COMPACTION
  } else {
    bb.ReleaseDmaBufferOwnership();
  }
#endif

  all_handles.push_back(std::move(block_handle_list));
  bb.Reset();
}

SubCompactionRet DBImpl::DoSubCompaction(void* arg, uint64_t min_seq) {
  std::vector<std::vector<BlockHandle>> all_handles;
  std::vector<std::pair<std::string, std::string>> min_max_internal_key;

  auto* subcompaction = static_cast<SubCompactionMeta*>(arg);
  const int storage_slot = subcompaction->storage_slot;
  bool current_slot;
  {
    MutexLock lock(&mutex_);
    current_slot = storage_slot == options_.which_copy;
  }

  if (!current_slot ||
      storage_failover_frozen_.load(std::memory_order_relaxed) ||
      not_compact_mode.load(std::memory_order_relaxed)) {
    thread_safe_print::ThreadSafePrintLine(
        "DoSubCompaction: skip while storage frozen or compaction paused");
    SubCompactionRet ret;
    ret.ok = false;
    ret.aborted = true;
    return ret;
  }

  // Validate and take stable copies before constructing any iterator.  The
  // XzDK iterator constructor may allocate buffers and start RDMA prefetches.
  SubcompactionBoundState bounds;
  Status bound_st = InitSubcompactionBounds(
      subcompaction->min_internal_key_include,
      subcompaction->max_internal_key_not_include, &bounds);
  if (!bound_st.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "DoSubCompaction: malformed boundary internal key");
    SubCompactionRet ret;
    ret.ok = false;
    return ret;
  }
  const auto& gap_starts = subcompaction->reuse_gap_starts;
  if (!ValidateReuseGapStarts(gap_starts, internal_comparator_)) {
    SubCompactionRet ret;
    ret.ok = false;
    return ret;
  }

  compaction_io_probe::ScopeXz xz_io_scope;

  const size_t round_cnt =
      std::ranges::count_if(subcompaction->data_blocks,
                            [](const auto& round) { return !round.empty(); });
  const bool wide_merge = round_cnt >= 8;
  const SubcompactIoTune saved_tune = t_subcompact_io_tune;
  if (wide_merge) {
    t_subcompact_io_tune = {8, 2, 1, false};
  }
  auto restore_tune = gsl::finally([&] {
    if (wide_merge) {
      t_subcompact_io_tune = saved_tune;
    }
  });

#ifdef USE_OPT_NVMF_COMPACTION
  std::vector<DataBlockIteratorWithXzDk*> datablocks_pre_round;
#else
  std::vector<DataBlockInterator*> datablocks_pre_round;
#endif

  datablocks_pre_round.reserve(round_cnt);

  for (auto& round : subcompaction->data_blocks) {
    if (!round.empty()) {
#ifdef USE_OPT_NVMF_COMPACTION
      datablocks_pre_round.emplace_back(new DataBlockIteratorWithXzDk(
          &round, &xzdk, spdk_env_, this, storage_slot));
      if (!datablocks_pre_round.back()->Ok()) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "DoSubCompaction: XzDK AllocateMemory failed");
        for (auto* it : datablocks_pre_round) {
          delete it;
        }
        SubCompactionRet ret;
        ret.ok = false;
        return ret;
      }
#else
      datablocks_pre_round.emplace_back(
          new DataBlockInterator(&round, spdk_env_));
#endif
    }
  }

#ifdef USE_OPT_NVMF_COMPACTION
  for (auto* it : datablocks_pre_round) {
    if (it != nullptr) {
      it->AttachPrefetchOnThisThread();
    }
  }
#endif

  std::vector<Iterator*> two_level_iterator;
  two_level_iterator.reserve(round_cnt);
  for (int i = 0; i < round_cnt; ++i) {
    auto* ti = NewTwoLevelIterator(
        datablocks_pre_round[i],
        [](void* arg, const ReadOptions&, const Slice& args) -> Iterator* {
          const char* block_data_from_dma_buffer = args.data();
          uint64_t block_size = args.size();
          BlockContents bc;
          bc.cachable = false;
          bc.heap_allocated = false;
          bc.data = Slice{block_data_from_dma_buffer, block_size};

          auto* block = new Block(bc);
          auto* comparator = static_cast<const InternalKeyComparator*>(arg);
          auto* iterator = block->NewIterator(comparator);
          iterator->RegisterCleanup(
              [](void* arg1, void* /*arg2*/) {
                auto* block = static_cast<Block*>(arg1);
                delete block;
              },
              block, nullptr);

          return iterator;
        },
        const_cast<InternalKeyComparator*>(&internal_comparator_),
        ReadOptions(), this, spdk_env_, storage_slot, &internal_comparator_);

    two_level_iterator.emplace_back(ti);
  }

  auto* merge_iterator =
      NewMergingIterator(&internal_comparator_, two_level_iterator.data(),
                         static_cast<int>(two_level_iterator.size()));

  leveldb::BlockBuilderWithDmaBuffer bb_fast(&options_);

  std::string min_internal_key_of_bb;
  const uint64_t allocator_generation =
      spdk_env_->GetAllocatorGeneration(storage_slot);

#ifdef USE_OPT_NVMF_COMPACTION
  auto write_signals = std::make_shared<my_signal::MySignal>();
  auto& signal_for_data_block_write = *write_signals;
  XzdkBlockWriter block_writer(&xzdk, write_signals, spdk_env_, storage_slot);
  XzdkOutputBlockSlab output_block_slab(spdk_env_, storage_slot,
                                        allocator_generation);
#else
  my_signal::MySignal signal_for_data_block_write;
#endif
  signal_for_data_block_write.Notify();

  std::vector<SubcompactionBloomChunk> rewritten_bloom_chunks;
  std::vector<std::string> chunk_user_keys;
  uint32_t chunk_block_begin = 0;
  uint64_t chunk_bytes = 0;
  size_t reply_bloom_budget = kMaxWireL0BloomBytesPerEdit;
  const auto finalize_bloom_chunk = [&] {
    const auto block_end = static_cast<uint32_t>(all_handles.size());
    if (block_end > chunk_block_begin && !chunk_user_keys.empty()) {
      if (auto bitmap = L0BloomBitmap::BuildFromKeys(chunk_user_keys)) {
        SubcompactionBloomChunk chunk{chunk_block_begin, block_end,
                                      std::move(bitmap)};
        const size_t charge = chunk.WireBytesUpperBound();
        if (charge <= reply_bloom_budget) {
          rewritten_bloom_chunks.push_back(std::move(chunk));
          reply_bloom_budget -= charge;
        } else {
          reply_bloom_budget = 0;
        }
      }
    }
    chunk_user_keys.clear();
    chunk_block_begin = block_end;
    chunk_bytes = 0;
  };

  const auto flush_data_block = [&]<bool collect_bloom>() {
    size_t flushed_block_bytes = 0;
    if constexpr (collect_bloom) {
      flushed_block_bytes = bb_fast.CurrentSizeEstimate();
    }
    MakeSubSignalAndFlushDataBlockToPool(
        min_max_internal_key, all_handles, bb_fast, signal_for_data_block_write,
        std::move(min_internal_key_of_bb), bb_fast.MoveMaxInternalKey(),
        storage_slot
#ifdef USE_OPT_NVMF_COMPACTION
        ,
        &block_writer, &output_block_slab
#endif
    );
    if constexpr (collect_bloom) {
      chunk_bytes += flushed_block_bytes;
      if (chunk_bytes >= options_.max_file_size) finalize_bloom_chunk();
    }
  };

  const Comparator* user_cmp = internal_comparator_.user_comparator();
  const bool bytewise = UserComparatorIsBytewise(user_cmp);
  const bool allow_bottom_tombstone_elision =
      IsBottomOutputInputLevel(subcompaction->input_level) &&
      !subcompaction->preserve_tombstones;
  TombstoneGcState gc_state;
  gc_state.lower_reached = !bounds.has_lower;
  size_t gap_idx = 0;

  const bool probe_xz = compaction_io_probe::t_xz_io > 0;
  const uint64_t merge_t0_ns = probe_xz ? compaction_io_probe::NowNs() : 0;
  merge_iterator->SeekToFirst();

  const bool collect_bloom = subcompaction->output_level == 0 && bytewise;
  const auto merge_blocks = [&]<bool collect_bloom>() {
    while (merge_iterator->Valid()) {
      if (GSL_UNLIKELY(
              storage_failover_frozen_.load(std::memory_order_relaxed) ||
              not_compact_mode.load(std::memory_order_relaxed))) {
        break;
      }
      if (!merge_iterator->status().ok()) {
        break;
      }
      auto key = merge_iterator->key();

      ParsedInternalKey parsed_key;
      if (!ParseInternalKey(key, &parsed_key)) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "DoSubCompaction: malformed current internal key");
        return false;
      }

      const KeyDecision decision = DecideTombstoneGc(
          &gc_state, bounds, key, parsed_key, user_cmp, bytewise,
          internal_comparator_, allow_bottom_tombstone_elision, min_seq);
      if (decision == KeyDecision::kStopUpper) {
        break;
      }
      const bool keep = (decision == KeyDecision::kKeep);

      size_t delta_size = 0;
      if (keep) {
        bool block_empty = bb_fast.empty();
        if (ShouldFlushAcrossReuseGap(key, gap_starts, bytewise,
                                      internal_comparator_, block_empty,
                                      &gap_idx)) {
          flush_data_block.template operator()<collect_bloom>();
          block_empty = true;
        }
        // Read the value only after parse/range/GC checks.  In particular, the
        // exclusive upper-bound record and everything after it are untouched.
        auto value = merge_iterator->value();
        if (block_empty) {
          min_internal_key_of_bb = key.ToString();
#ifdef USE_OPT_NVMF_COMPACTION
          block_writer.PrepareInplace(&bb_fast, &output_block_slab,
                                      options_.block_size + 65536);
#endif
        }
        auto last_size = bb_fast.CurrentSizeEstimate();
        if constexpr (collect_bloom) {
          if (reply_bloom_budget != 0 &&
              (chunk_user_keys.empty() ||
               Slice(chunk_user_keys.back()) != parsed_key.user_key)) {
            chunk_user_keys.emplace_back(parsed_key.user_key.data(),
                                         parsed_key.user_key.size());
          }
        }
        bb_fast.Add(key, value);
        auto current_size = bb_fast.CurrentSizeEstimate();
        delta_size = current_size - last_size;
      }
      if (!bb_fast.empty() &&
          bb_fast.CurrentSizeEstimate() + delta_size > options_.block_size) {
        flush_data_block.template operator()<collect_bloom>();
      }

      merge_iterator->Next();
    }
    return true;
  };
  const bool keys_valid = collect_bloom ? merge_blocks.operator()<true>()
                                        : merge_blocks.operator()<false>();
  if (!keys_valid) {
    delete merge_iterator;
#ifdef USE_OPT_NVMF_COMPACTION
    if (bb_fast.uses_external_buffer()) {
      bb_fast.Reset();
    }
    block_writer.AbandonPrepared();
#endif
    signal_for_data_block_write.Wait();
    spdk_env_->ReturnDataBlockExtents(
        SubcompactionBlockExtents(spdk_env_, all_handles, storage_slot,
                                  allocator_generation),
        storage_slot);
    SubCompactionRet ret;
    ret.ok = false;
    return ret;
  }

  if (probe_xz) {
    const uint64_t merge_wall_us =
        (compaction_io_probe::NowNs() - merge_t0_ns) / 1000ull;
    const uint64_t cpu_us =
        merge_wall_us > compaction_io_probe::t_rwait_us
            ? merge_wall_us - compaction_io_probe::t_rwait_us
            : 0;
    compaction_io_probe::AccMergeCpu(cpu_us);
  }

  const Status iterator_status = merge_iterator->status();
  const bool frozen_now =
      storage_failover_frozen_.load(std::memory_order_relaxed);
  const bool abort_now =
      frozen_now || not_compact_mode.load(std::memory_order_relaxed);
  if (!iterator_status.ok() || abort_now) {
    if (!iterator_status.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "DoSubCompaction: input iterator failed: ",
          iterator_status.ToString());
    } else {
      thread_safe_print::ThreadSafePrintLine(
          "DoSubCompaction: abort while storage frozen or compaction paused");
    }
    delete merge_iterator;
#ifdef USE_OPT_NVMF_COMPACTION
    if (bb_fast.uses_external_buffer()) {
      bb_fast.Reset();
    }
    block_writer.AbandonPrepared();
    if (block_writer.HasUnreachableDest()) {
      xzdk.WaitIfRetiring();
      spdk_env::DropUnreachableClients();
    }
#endif
    signal_for_data_block_write.Wait();
    spdk_env_->ReturnDataBlockExtents(
        SubcompactionBlockExtents(spdk_env_, all_handles, storage_slot,
                                  allocator_generation),
        storage_slot);
    SubCompactionRet ret;
    ret.ok = false;
    ret.aborted = iterator_status.ok() && abort_now;
    return ret;
  }

  if (collect_bloom) {
    if (!bb_fast.empty()) flush_data_block.operator()<true>();
    finalize_bloom_chunk();
  } else if (!bb_fast.empty()) {
    flush_data_block.operator()<false>();
  }

  delete merge_iterator;

#ifdef USE_OPT_NVMF_COMPACTION
  {
    const uint64_t drain_t0_ns = probe_xz ? compaction_io_probe::NowNs() : 0;
    signal_for_data_block_write.Wait();
    if (probe_xz) {
      compaction_io_probe::AccWdrain(
          (compaction_io_probe::NowNs() - drain_t0_ns) / 1000ull);
    }
  }
#else
  {
    const uint64_t drain_t0_ns = probe_xz ? compaction_io_probe::NowNs() : 0;
    signal_for_data_block_write.Wait();
    if (probe_xz) {
      compaction_io_probe::AccWdrain(
          (compaction_io_probe::NowNs() - drain_t0_ns) / 1000ull);
    }
  }
#endif

#ifndef NDEBUG
  assert(subcompaction->min_internal_key_include == bounds.raw_lower_bound);
  assert(subcompaction->max_internal_key_not_include == bounds.raw_upper_bound);
#endif

  SubCompactionRet ret;
  if (signal_for_data_block_write.Failed() ||
      std::ranges::any_of(
          *signal_for_data_block_write.GetSubSignalList(),
          [](const auto& signal) { return signal->Failed(); })) {
    spdk_env_->ReturnDataBlockExtents(
        SubcompactionBlockExtents(spdk_env_, all_handles, storage_slot,
                                  allocator_generation),
        storage_slot);
    ret.ok = false;
    return ret;
  }
  ret.allocated_extents = SubcompactionBlockExtents(
      spdk_env_, all_handles, storage_slot, allocator_generation);
  if (!all_handles.empty() && ret.allocated_extents.empty()) {
    ret.ok = false;
    return ret;
  }
  ret.output_data_blocks = std::move(all_handles);
  ret.min_max_internal_key = std::move(min_max_internal_key);
  ret.rewritten_bloom_chunks = std::move(rewritten_bloom_chunks);

  return ret;
}  // SubCompactionRet DBImpl::DoSubCompaction(void* arg)
namespace {
thread_local std::vector<leveldb::DataBlockIteratorWithXzDk*> t_xzdk_iters;

void RegisterXzdkPrefetchIter(leveldb::DataBlockIteratorWithXzDk* p) {
  t_xzdk_iters.push_back(p);
}

void UnregisterXzdkPrefetchIter(leveldb::DataBlockIteratorWithXzDk* p) {
  auto& v = t_xzdk_iters;
  v.erase(std::remove(v.begin(), v.end(), p), v.end());
}
}  // namespace

DataBlockIteratorWithXzDk::DataBlockIteratorWithXzDk(
    std::vector<DataBlockMetaLight>* data_blocks, spdk_env::XzDK* xzdk,
    Env* env, DBImpl* owner, int storage_slot)
    : data_blocks(data_blocks),
      data_block_cnt(data_blocks->size()),
      xzdk(xzdk),
      env(env),
      owner_(owner) {
  head_read_batch = t_subcompact_io_tune.head_read_batch;
  max_read_batch = t_subcompact_io_tune.head_read_batch;
  prefetch_windows = t_subcompact_io_tune.prefetch_windows;
  ctor_prefetch_windows = t_subcompact_io_tune.ctor_prefetch_windows;
  prefetch_siblings_ = t_subcompact_io_tune.prefetch_siblings;
  signal_list.reserve(data_block_cnt);
  buffer_list.resize(data_block_cnt);
  signal_list_waited.reserve(data_block_cnt);
  signal_list_completed_.reserve(data_block_cnt);
  memory_task_list.resize(data_block_cnt);
  logical_phys_need_.assign(static_cast<size_t>(data_block_cnt), 0);
  logical_phys_have_.assign(static_cast<size_t>(data_block_cnt), 0);

  who_am_i_ = spdk_env::GetWhoAmI();

  io_fail_sg_ = std::make_shared<my_signal::MySignal>();
  io_fail_sg_->Notify();

  auto remember_wait_ip = [this](const std::string& ip) {
    if (!ip.empty() &&
        std::find(wait_ips_.begin(), wait_ips_.end(), ip) == wait_ips_.end()) {
      wait_ips_.push_back(ip);
    }
  };

  TEST_NVMEOF_RW_BK_W(std::stringstream ss;
                      auto start = std::chrono::high_resolution_clock::now();
                      uint64_t total_4k_block_cnt = 0;)

  for (int logical = 0; logical < static_cast<int>(data_block_cnt); ++logical) {
    const auto& block_meta = data_blocks->at(logical);
    const auto& offset_list = block_meta.offset;
    const auto& size_list = block_meta.size;

    auto* this_block_main_signal = io_fail_sg_->RegisterSubSignal();
    signal_list.push_back(this_block_main_signal);
    signal_list_waited.emplace_back(false);
    signal_list_completed_.emplace_back(false);
    this_block_main_signal->Notify();

    logical_phys_need_[static_cast<size_t>(logical)] =
        static_cast<uint32_t>(offset_list.size());
    buffer_list[static_cast<size_t>(logical)].resize(offset_list.size());

    for (size_t p = 0; p < offset_list.size(); ++p) {
      uint64_t which_block = offset_list[p];
      uint64_t block_byte_size = size_list[p];
      assert(block_byte_size <= spdk_env::kBytesPreDataBlock);

      std::string* which_storage_node = nullptr;
      uint64_t lba_offset = 0;
      uint64_t lba_cnt = 0;
      env->GetBlockMetaInCopy(which_block, &which_storage_node, &lba_offset,
                              storage_slot);

      lba_cnt = (block_byte_size + spdk_env::kBytesPreLogicBlock - 1) /
                spdk_env::kBytesPreLogicBlock;

      auto* s = this_block_main_signal->RegisterSubSignal();
      sub_to_coord_[s] = SegmentCoord{logical, static_cast<uint32_t>(p)};
      read_tasks[*which_storage_node].emplace_back(lba_offset, lba_cnt,
                                                   (uint64_t)(s));

      const std::string& this_storage_node_ip =
          my_config::g_xz_config.GetStorageNodeIpMap().at(*which_storage_node);
      remember_wait_ip(this_storage_node_ip);
    }
    TEST_NVMEOF_RW_BK_W(total_4k_block_cnt += offset_list.size();)
  }

  for (const auto& ip : wait_ips_) {
    spdk_env::RegisterXzdkIoWait(ip, io_fail_sg_.get(),
                                 spdk_env::XzdkIoWaitKind::kCompaction);
    registered_waits_.emplace_back(ip, io_fail_sg_.get());
  }
  if (io_fail_sg_->Failed() ||
      std::ranges::any_of(wait_ips_,
                          xz_rdma::XzSockWrapper::ServerUnreachable)) {
    alloc_ok_ = false;
    status_ = Status::IOError("xzdk target unreachable");
    return;
  }

  // Resolve one XzDK client per storage node. Packing DMA is lazy: ctor
  // only packs ctor_prefetch_windows (B1). Remaining windows pack on
  // PrefetchAhead / value so merge is not blocked behind whole-file DMA.
  for (const auto& task_to_each_node : read_tasks) {
    const std::string which_block_device = task_to_each_node.first;
    const std::string& this_storage_node_ip =
        my_config::g_xz_config.GetStorageNodeIpMap().at(which_block_device);
    try {
      node_clients_[which_block_device] =
          GetClient(this_storage_node_ip,
                    my_config::g_xz_config.GetXzOtherSockPort(), xzdk);
    } catch (const std::exception& e) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "xzdk GetClient failed", this_storage_node_ip, e.what());
      alloc_ok_ = false;
      status_ = Status::IOError("xzdk prefetch GetClient failed", e.what());
      for (auto& x : signal_list) {
        x->FailNotify();
      }
      return;
    }
    pack_cursor_[which_block_device] = 0;
  }

  const int ctor_last = head_read_batch * ctor_prefetch_windows - 1;
  if (!EnsurePackedThrough(ctor_last)) {
    return;
  }

  TEST_NVMEOF_RW_BK_W(
      end = std::chrono::high_resolution_clock::now();
      ss << "WT3 "
         << std::to_string(
                std::chrono::duration_cast<std::chrono::microseconds>(end -
                                                                      start)
                    .count())
         << " " << std::to_string(total_4k_block_cnt) << "\n";
      thread_safe_print::ThreadSafePrintLine(ss.str());)

  // First packed RPC is already out (SendOneReadCommand). ctor_prefetch_windows
  // is 6 on 1-sub (kTune1Sub) and 1 on 4-sub Opt1 so construction does not
  // dump the remaining windows before merge starts.
  SendMemoryTasksFor(0, head_read_batch * ctor_prefetch_windows);
}

bool DataBlockIteratorWithXzDk::PackOneWindow(
    const std::string& which_block_device) {
  auto client_it = node_clients_.find(which_block_device);
  auto task_it = read_tasks.find(which_block_device);
  if (client_it == node_clients_.end() || task_it == read_tasks.end()) {
    return true;
  }
  spdk_env::XzDKClient* client = client_it->second;
  const auto& read_task_list = task_it->second;
  size_t& cursor = pack_cursor_[which_block_device];
  if (cursor >= read_task_list.size()) {
    return true;
  }

  const auto each_head_size = sizeof(spdk_env::ReadBlocksArg);
  const auto each_m_useful_size =
      spdk_env::kEachReceiveBufferSize - each_head_size;
  uint64_t max_task_per_m = each_m_useful_size / sizeof(spdk_env::ReadTask);
  max_task_per_m = std::min<uint64_t>(max_task_per_m, max_read_batch);

  const uint64_t left_task_cnt = read_task_list.size() - cursor;
  const uint64_t this_round_task_cnt = std::min(left_task_cnt, max_task_per_m);
  const uint64_t current_first_task = cursor;
  uint64_t round_bytes = 0;
  for (uint64_t i = current_first_task;
       i < current_first_task + this_round_task_cnt; ++i) {
    round_bytes += read_task_list[i].lba_cnt * spdk_env::kBytesPreLogicBlock;
  }
  auto data_mem = xzdk->AllocateMemory(round_bytes);
  if (data_mem.data == nullptr) {
    alloc_ok_ = false;
    status_ = Status::IOError("xzdk prefetch data allocation failed");
    return false;
  }
  auto local_buffer = reinterpret_cast<uint64_t>(data_mem.data);

  auto m = xzdk->AllocateMemory(
      each_head_size + (sizeof(spdk_env::ReadTask) * this_round_task_cnt));
  if (m.data == nullptr) {
    xzdk->FreeMemory(data_mem);
    alloc_ok_ = false;
    status_ = Status::IOError("xzdk prefetch command allocation failed");
    return false;
  }
  PackedWindow window;
  window.data_mem = data_mem;
  window.command = std::make_shared<ReadCommand>(xzdk, m, client, io_fail_sg_);
  const size_t window_index = packed_windows_.size();
  packed_windows_.push_back(std::move(window));
  auto& packed_window = packed_windows_.back();

  struct spdk_env::ReadBlocksArg arg;
  arg.who_am_i = who_am_i_;
  arg.block_cnt = this_round_task_cnt;
  arg.lkey = data_mem.GetLKey();
  arg.local_buffer_addr = local_buffer;
  arg.ToBuffer(m.data);
  rte_memcpy(m.data + each_head_size,
             read_task_list.data() + current_first_task,
             sizeof(spdk_env::ReadTask) * this_round_task_cnt);

  for (uint64_t i = current_first_task;
       i < current_first_task + this_round_task_cnt; ++i) {
    auto* sgx = reinterpret_cast<my_signal::MySignal*>(
        read_task_list[i].ret_signal_addr);
    TEST_NVMEOF_RW_BK_W(memory_task_2_signals_map[m.data].emplace_back(sgx);)
    const auto coord_it = sub_to_coord_.find(sgx);
    if (coord_it == sub_to_coord_.end()) {
      alloc_ok_ = false;
      status_ = Status::Corruption("xzdk prefetch segment coordinates missing");
      packed_window.command.reset();
      return false;
    }
    const SegmentCoord coord = coord_it->second;
    if (packed_window.logicals.empty() ||
        packed_window.logicals.back() != coord.logical) {
      packed_window.logicals.push_back(coord.logical);
    }
    packed_window.max_logical =
        std::max(packed_window.max_logical, coord.logical);
    buffer_list[static_cast<size_t>(coord.logical)][coord.ordinal] =
        local_buffer;
    memory_task_list[static_cast<size_t>(coord.logical)].push_back(
        window_index);
    logical_phys_have_[static_cast<size_t>(coord.logical)]++;
    local_buffer += read_task_list[i].lba_cnt * spdk_env::kBytesPreLogicBlock;
  }
  cursor += this_round_task_cnt;
  // B2: send each packed window immediately. SendMemoryTasksFor skips
  // memories already in sended_memory_tasks.
  SendOneReadCommand(packed_window.command);
  return status_.ok();
}

bool DataBlockIteratorWithXzDk::EnsurePackedThrough(int last_logical) {
  if (!alloc_ok_) {
    return false;
  }
  if (data_block_cnt == 0) {
    return true;
  }
  if (last_logical < 0) {
    return true;
  }
  if (last_logical >= static_cast<int>(data_block_cnt)) {
    last_logical = static_cast<int>(data_block_cnt) - 1;
  }
  for (;;) {
    while (packed_prefix_ < static_cast<int>(data_block_cnt) &&
           logical_phys_have_[static_cast<size_t>(packed_prefix_)] >=
               logical_phys_need_[static_cast<size_t>(packed_prefix_)]) {
      ++packed_prefix_;
    }
    if (packed_prefix_ > last_logical) {
      return true;
    }
    bool packed = false;
    for (const auto& node_tasks : read_tasks) {
      const std::string& node = node_tasks.first;
      const size_t cur = pack_cursor_[node];
      if (cur < node_tasks.second.size()) {
        if (!PackOneWindow(node)) {
          return false;
        }
        packed = true;
      }
    }
    if (!packed) {
      return alloc_ok_;
    }
  }
}

void DataBlockIteratorWithXzDk::AttachPrefetchOnThisThread() {
  if (alloc_ok_ && !prefetch_listed_) {
    RegisterXzdkPrefetchIter(this);
    prefetch_listed_ = true;
  }
}

void DataBlockIteratorWithXzDk::ReadCommand::FailNotify() const {
  const auto owner = signals.lock();
  if (owner == nullptr) {
    return;
  }
  spdk_env::ReadBlocksArg arg;
  arg.FromBuffer(memory.data);
  const auto* tasks =
      reinterpret_cast<const spdk_env::ReadTask*>(memory.data + sizeof(arg));
  for (uint64_t i = 0; i < arg.block_cnt; ++i) {
    reinterpret_cast<my_signal::MySignal*>(tasks[i].ret_signal_addr)
        ->FailNotify();
  }
}

void DataBlockIteratorWithXzDk::SendOneReadCommand(
    const std::shared_ptr<ReadCommand>& command) {
  const auto& m = command->memory;
  std::lock_guard<std::mutex> memory_task_lock(sended_memory_tasks_mutex);
  if (sended_memory_tasks.contains(m.data)) {
    return;
  }
  if (std::ranges::any_of(wait_ips_,
                          xz_rdma::XzSockWrapper::ServerUnreachable)) {
    status_ = Status::IOError("xzdk target unreachable");
    alloc_ok_ = false;
    return;
  }
  sended_memory_tasks.insert(m.data);
  compaction_io_probe::AccXzReadIssuedCmd(m.data);

  struct SendArg {
    std::vector<spdk_env::XzIbvSendRequestWrap> tasks;
    std::shared_ptr<ReadCommand> command;
    void Finish() {
      command->send_done.store(true, std::memory_order_release);
      delete this;
    }
  };
  auto* send_arg = new SendArg{.command = command};
  send_arg->tasks.emplace_back(spdk_env::XzDKClient::BuildOneSendRequest(
      m, [](void* arg) { static_cast<SendArg*>(arg)->Finish(); }, send_arg,
      [](void* arg, ibv_wc_status) {
        auto* send = static_cast<SendArg*>(arg);
        send->command->FailNotify();
        send->Finish();
      }));
  command->client->SendRequest(send_arg->tasks);
}

void DataBlockIteratorWithXzDk::SendMemoryTasksFor(int from, int cnt) {
  std::lock_guard<std::mutex> memory_task_lock(sended_memory_tasks_mutex);

  int max_cnt = std::min(cnt, (int)(memory_task_list.size() - from));

  if (std::ranges::any_of(wait_ips_,
                          xz_rdma::XzSockWrapper::ServerUnreachable)) {
    status_ = Status::IOError("xzdk target unreachable");
    alloc_ok_ = false;
    return;
  }

  std::map<spdk_env::XzDKClient*, std::vector<std::shared_ptr<ReadCommand>>>
      client_to_commands;

  for (int i = 0; i < max_cnt; ++i) {
    for (size_t window_index : memory_task_list[from + i]) {
      const auto& command = packed_windows_[window_index].command;
      if (command == nullptr) {
        continue;
      }
      auto* data = command->memory.data;
      if (sended_memory_tasks.contains(data)) {
        continue;
      }
      client_to_commands[command->client].push_back(command);
      sended_memory_tasks.insert(data);
      compaction_io_probe::AccXzReadIssuedCmd(data);
    }
  }

  for (auto& [client, commands] : client_to_commands) {
    struct SendArg {
      struct Completion {
        SendArg* batch;
        std::shared_ptr<ReadCommand> command;
        void Finish() {
          command->send_done.store(true, std::memory_order_release);
          command.reset();
          batch->FreeOnce();
        }
      };
      std::atomic<uint64_t> left_use_cnt;
      std::vector<spdk_env::XzIbvSendRequestWrap> tasks;
      std::vector<Completion> completions;
      void FreeOnce() {
        if (left_use_cnt.fetch_sub(1) == 1) {
          delete this;
        }
      }
    };

    auto* send_arg = new SendArg{
        .left_use_cnt = commands.size(),
    };

    {
      send_arg->tasks.reserve(commands.size());
      send_arg->completions.reserve(commands.size());

      for (auto& command : commands) {
        auto m = command->memory;
        send_arg->completions.push_back({send_arg, std::move(command)});
        auto t = spdk_env::XzDKClient::BuildOneSendRequest(
            m,
            [](void* arg) { static_cast<SendArg::Completion*>(arg)->Finish(); },
            &send_arg->completions.back(),
            [](void* arg, ibv_wc_status) {
              auto* completion = static_cast<SendArg::Completion*>(arg);
              completion->command->FailNotify();
              completion->Finish();
            });

        TEST_NVMEOF_RW_BK_W(
            //
            auto* data = m.data;
            for (auto sg : memory_task_2_signals_map[data]) {
              sg->tp = std::chrono::high_resolution_clock::now();
            }
            //
        )

        send_arg->tasks.emplace_back(std::move(t));
      }

      client->SendRequest(send_arg->tasks);
    }
  }
}

void DataBlockIteratorWithXzDk::PrefetchAhead() {
  if (!alloc_ok_ || !status_.ok() || index < 0) {
    return;
  }
  EnsurePackedThrough(index + head_read_batch * prefetch_windows - 1);
  SendMemoryTasksFor(index, head_read_batch * prefetch_windows);
}

void DataBlockIteratorWithXzDk::PrefetchSiblingsOnThread() {
  for (auto* p : t_xzdk_iters) {
    if (p != nullptr && p != this) {
      p->PrefetchAhead();
    }
  }
}

void DataBlockIteratorWithXzDk::ReclaimConsumedWindows() {
  const int safe_max = index - 2;
  if (safe_max < 0 || xzdk == nullptr) {
    return;
  }
  while (!tmp_buffers_.empty() && tmp_buffers_.front().first <= safe_max) {
    tmp_buffers_.pop_front();
  }

  for (size_t i = reclaim_cursor_; i < packed_windows_.size(); ++i) {
    auto& window = packed_windows_[i];
    if ((window.data_freed && window.command == nullptr) ||
        window.max_logical > safe_max) {
      continue;
    }
    const bool completed = std::ranges::all_of(window.logicals, [this](int l) {
      return l >= 0 && l < static_cast<int>(signal_list_completed_.size()) &&
             signal_list_completed_[static_cast<size_t>(l)];
    });
    if (!completed) {
      continue;
    }
    if (!window.data_freed && window.data_mem.data != nullptr) {
      xzdk->FreeMemory(window.data_mem);
      window.data_mem.data = nullptr;
      window.data_freed = true;
    }
    if (window.command != nullptr &&
        window.command->send_done.load(std::memory_order_acquire)) {
      {
        std::lock_guard<std::mutex> memory_task_lock(sended_memory_tasks_mutex);
        sended_memory_tasks.erase(window.command->memory.data);
      }
      window.command.reset();
    }
  }
  while (reclaim_cursor_ < packed_windows_.size() &&
         packed_windows_[reclaim_cursor_].data_freed &&
         packed_windows_[reclaim_cursor_].command == nullptr) {
    ++reclaim_cursor_;
  }
}

DataBlockIteratorWithXzDk::~DataBlockIteratorWithXzDk() {
  if (prefetch_listed_) {
    UnregisterXzdkPrefetchIter(this);
    prefetch_listed_ = false;
  }
  const auto dead_target = [this] {
    return std::ranges::any_of(wait_ips_,
                               xz_rdma::XzSockWrapper::ServerUnreachable);
  };
  const bool paused =
      not_compact_mode.load(std::memory_order_relaxed) ||
      (owner_ != nullptr &&
       owner_->storage_failover_frozen_.load(std::memory_order_relaxed));
  if (!paused && status_.ok() && !dead_target() && alloc_ok_) {
    EnsurePackedThrough(static_cast<int>(data_block_cnt) - 1);
  }

  if (dead_target()) {
    xzdk->WaitIfRetiring();
    io_fail_sg_->FailNotify();
    spdk_env::DropUnreachableClients();
  } else if (paused || !status_.ok() || !alloc_ok_) {
    std::unordered_set<my_signal::MySignal*> submitted;
    for (const auto& window : packed_windows_) {
      const auto& cmd = window.command;
      if (cmd == nullptr || !sended_memory_tasks.contains(cmd->memory.data))
        continue;
      spdk_env::ReadBlocksArg arg;
      arg.FromBuffer(cmd->memory.data);
      const auto* tasks = reinterpret_cast<const spdk_env::ReadTask*>(
          cmd->memory.data + sizeof(arg));
      for (uint64_t i = 0; i < arg.block_cnt; ++i) {
        submitted.insert(
            reinterpret_cast<my_signal::MySignal*>(tasks[i].ret_signal_addr));
      }
    }
    for (size_t i = 0; i < signal_list.size(); ++i) {
      if (signal_list_completed_[i]) continue;
      for (const auto& child : *signal_list[i]->GetSubSignalList()) {
        if (!submitted.contains(child.get())) child->FailNotify();
      }
    }
  }

  for (size_t i = 0; i < signal_list.size(); ++i) {
    if (!signal_list_completed_[i]) signal_list[i]->Wait();
  }
  if (xzdk != nullptr) xzdk->WaitIfRetiring();
  for (const auto& wait : registered_waits_) {
    spdk_env::UnregisterXzdkIoWait(wait.first, wait.second);
  }
  registered_waits_.clear();

  if (xzdk == nullptr) {
    return;
  }
  for (auto& window : packed_windows_) {
    if (!window.data_freed && window.data_mem.data != nullptr) {
      xzdk->FreeMemory(window.data_mem);
      window.data_mem.data = nullptr;
      window.data_freed = true;
    }
  }
}

[[nodiscard]] bool DataBlockIteratorWithXzDk::Valid() const {
  return status_.ok() && (index >= 0 && index < data_blocks->size());
}
void DataBlockIteratorWithXzDk::SeekToFirst() { index = 0; }
void DataBlockIteratorWithXzDk::SeekToLast() {
  thread_safe_print::ThreadSafePrintLineToStdErr("seek to last not supported");
}
void DataBlockIteratorWithXzDk::Next() {
  index++;
  ReclaimConsumedWindows();
}
void DataBlockIteratorWithXzDk::Prev() { index--; }
void DataBlockIteratorWithXzDk::Seek(const Slice& /*target*/) {
  thread_safe_print::ThreadSafePrintLineToStdErr("seek not supported");
}
[[nodiscard]] Slice DataBlockIteratorWithXzDk::key() const { return {}; }
[[nodiscard]] Slice DataBlockIteratorWithXzDk::value() {
  if (!status_.ok()) {
    return {};
  }
  const bool first_wait = !signal_list_waited[index];
  signal_list_waited[index] = true;

  if (!EnsurePackedThrough(index + head_read_batch * prefetch_windows - 1)) {
    return {};
  }
  SendMemoryTasksFor(index, head_read_batch * prefetch_windows);
  if (first_wait && prefetch_siblings_) {
    PrefetchSiblingsOnThread();
  }
  const bool probe_xz = compaction_io_probe::t_xz_io > 0;
  const uint64_t prefetch_wait_t0 = probe_xz ? compaction_io_probe::NowNs() : 0;
  if (!status_.ok()) return {};
  if (!xz_rdma::XzSockWrapper::AnyServerUnreachable()) {
    signal_list[index]->Wait();
  } else if (!signal_list[index]->WaitForMs(30000)) {
    status_ = Status::IOError("xzdk prefetch completion timed out");
    return {};
  }
  if (first_wait && probe_xz) {
    compaction_io_probe::AccPrefetchWait(
        (compaction_io_probe::NowNs() - prefetch_wait_t0) / 1000ull);
    if (index >= 0 && index < static_cast<int>(memory_task_list.size())) {
      for (size_t window_index : memory_task_list[static_cast<size_t>(index)]) {
        const auto& command = packed_windows_[window_index].command;
        if (command != nullptr) {
          compaction_io_probe::AccInflightSubIssuedCmd(command->memory.data);
        }
      }
    }
  }
  auto* waited = signal_list[index];
  bool failed = waited->Failed();
  if (!failed) {
    for (auto& sub : *(waited->GetSubSignalList())) {
      if (sub != nullptr && sub->Failed()) {
        failed = true;
        break;
      }
    }
  }
  if (failed) {
    xzdk->WaitIfRetiring();
    status_ = Status::IOError("xzdk target unreachable");
    return {};
  }
  signal_list_completed_[static_cast<size_t>(index)] = true;
  auto& buffers = buffer_list[index];

  auto segment_cnt = data_blocks->at(index).size.size();
  uint64_t size = 0;
  const auto& datablock_meta = data_blocks->at(index);
  const auto& size_meata = datablock_meta.size;
  bool direct_buffer = true;
  for (int i = 0; i < segment_cnt; ++i) {
    size += size_meata[i];
    if (i > 0) {
      if (buffers[i - 1] + size_meata[i - 1] != buffers[i]) {
        direct_buffer = false;
      }
    }
  }

  const char* buffer = nullptr;
  if (direct_buffer) {
    buffer = (const char*)(buffers[0]);
  } else {
    tmp_buffers_.emplace_back(index, std::make_unique<char[]>(size));
    buffer = tmp_buffers_.back().second.get();
    uint64_t current_offset = 0;
    for (int i = 0; i < segment_cnt; ++i) {
      auto segment_size = size_meata[i];
      const char* segment_buffer = (const char*)(buffers[i]);
      rte_memcpy(const_cast<char*>(buffer + current_offset), segment_buffer,
                 segment_size);
      current_offset += segment_size;
    }
  }

  return {buffer, size};
}

}  // namespace leveldb
