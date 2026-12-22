// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "bloom.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/resharding_drain.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/write_batch_internal.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "my_signal.h"
#include "mytest/my_config.h"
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
#include <cstddef>
#include <cstdint>
#include <functional>
#include <gsl/assert>
#include <gsl/gsl>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <sstream>
#include <string>
#include <thread>
#include <threads.h>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

namespace {

inline bool WalFileMatchesSlot(int file_slot, int expected_slot) {
  return expected_slot >= 0 && file_slot == expected_slot;
}

int L0WriteDelayMicros(int l0_files) {
  if (l0_files >= 512) return 100000;
  if (l0_files >= 256) return 50000;
  if (l0_files >= config::kL0StopWritesTrigger) return 10000;
  if (l0_files >= config::kL0SlowdownWritesTrigger) return 500;
  return 0;
}

}  // namespace

// Information kept for every waiting writer
DBImpl::WriterContext::WriterContext(uint64_t generation)
    : generation(generation),
      admission_cv(&admission_mu),
      dispatch_cv(&admission_mu),
      tmp_batch(new WriteBatch) {}

DBImpl::WriterContext::~WriterContext() { delete tmp_batch; }
DBImpl::WriterQueueEntry::WriterQueueEntry(Writer* writer) : writer(writer) {}

DBImpl::WriterQueueEntry::WriterQueueEntry(
    std::unique_ptr<DispatchedWriter> writer)
    : writer(writer.get()), owned(std::move(writer)) {}

DBImpl::WriterQueueEntry::~WriterQueueEntry() = default;

Status DBImpl::InitializeEmptyWriterResources(WriterContext& context) {
  mutex_.AssertHeld();
  const uint64_t log_number = versions_->NewFileNumber();
  if (!log_number)
    return bg_error_.ok() ? Status::UnavailableView("WAIT_MAIN") : bg_error_;
  WritableFile* logfile = nullptr;
  Status s = spdk_env_->NewWritableFileWithEasyFileName(
      LogFileNameEasy(dbname_, log_number), &logfile,
      config::kInitWalFileSizeMb);
  if (!s.ok()) {
    return s;
  }
  if (logfile == nullptr) {
    return Status::IOError(
        "NewWritableFileWithEasyFileName returned a null WAL");
  }

  logfile->GetBlobMeta()->SetWhichClient(options_.which_client);
  context.logfile = logfile;
  context.logfile_number = log_number;
  context.log = new log::Writer(logfile);
  context.mem = new MemTable(internal_comparator_);
  context.mem->Ref();
  InstallSuperVersionLocked(versions_->current());
  return Status::OK();
}

std::shared_ptr<DBImpl::WriterContext> DBImpl::RetireSealedWriterLocked() {
  mutex_.AssertHeld();
  std::shared_ptr<WriterContext> old;
  {
    MutexLock view(&writer_admission_view_mu_);
    old = writer_admission_view_.back();
    if (!old || old != writer_context_ ||
        writer_admission_view_.front() != writer_resources_[1] ||
        old->sealed_for_generation != prepared_writer_generation_ ||
        !old->FlushDrained() || old->logfile || old->flushing.load() ||
        old->awaiting_flush_file ||
        HasOwnerWalRetentionLocked(
            versions_->self_node_id_.load(),
            writer_admission_view_.front()->shard->shard_epoch())) {
      return nullptr;
    }
    writer_context_ = writer_admission_view_.front();
    writer_resources_[0] = writer_context_;
    writer_resources_[1].reset();
    writer_admission_view_.back().reset();
  }
  DiscardPreparedSlotLocked(old->prepared_slot);
  old->mem->Unref();
  old->mem = nullptr;
  prepared_writer_generation_ = 0;
  return old;
}

Status DBImpl::PrepareWriterGeneration(
    const PrepareWriterGenerationArg& request) {
  const uint64_t target_generation = request.target_generation();
  if (target_generation == 0 && !request.has_target() &&
      request.old_shard_epoch() <= 1) {
    MutexLock lock(&mutex_);
    if (request.old_shard_epoch() == 1) {
      DiscardDagPreheatSlotLocked();
    } else {
      MaybeStartMemtablePreallocLocked(nullptr);
    }
    return Status::OK();
  }
  std::lock_guard<std::mutex> prepare_lock(writer_prepare_mu_);
  if (target_generation <= last_cancelled_writer_generation_) {
    return Status::InvalidArgument("invalid or cancelled writer generation");
  }
  uint64_t epoch = 0;
  uint64_t transition_id = 0;
  std::shared_ptr<WriterContext> prepared;
  PreparedMemTableSlot wal;
  int expected_file_slot = -1;
  {
    MutexLock lock(&mutex_);
    if (shutting_down_.load(std::memory_order_acquire) ||
        storage_failover_frozen_.load(std::memory_order_acquire)) {
      return Status::IOError(
          "cannot prepare writer while DB is stopping or frozen");
    }
    if (!bg_error_.ok()) {
      return bg_error_;
    }
    epoch = storage_failover_epoch_.load(std::memory_order_acquire);
    transition_id = storage_freeze_transition_id_;
    const auto current = CurrentWriterContext();
    if (!request.has_target() || !current->shard ||
        request.old_shard_epoch() != current->shard->shard_epoch() ||
        request.target().shard_epoch() <= current->shard->shard_epoch() ||
        (!request.target().max_key_not_include().empty() &&
         Slice(request.target().min_key_include())
                 .compare(request.target().max_key_not_include()) >= 0)) {
      return Status::InvalidArgument("invalid target shard");
    }
    if (target_generation <= writer_context_->generation) {
      return Status::InvalidArgument(
          "writer generation must exceed current generation");
    }
    if (const auto& next = writer_resources_[1]) {
      if (prepared_writer_generation_ == target_generation &&
          next->prepared_storage_epoch == epoch &&
          next->prepared_freeze_transition == transition_id &&
          prepared_writer_file_slot_ == options_.which_copy &&
          SameShard(*next->shard, request.target()) && next->mem &&
          next->logfile && next->log) {
        return Status::OK();
      }
      return Status::IOError("writer preparation slot is occupied");
    }
    prepared = std::make_shared<WriterContext>(target_generation);
    prepared->shard = std::make_shared<ShardRoutingDelta>(request.target());
    prepared->prepared_storage_epoch = epoch;
    prepared->prepared_freeze_transition = transition_id;
    writer_resources_[1] = prepared;
    InstallSuperVersionLocked(versions_->current());
    prepared_writer_generation_ = target_generation;
    expected_file_slot = options_.which_copy;
    prepared_writer_file_slot_ = expected_file_slot;
  }

  const auto reservation_is_current = [&] {
    mutex_.AssertHeld();
    return writer_resources_[1] == prepared &&
           prepared_writer_generation_ == target_generation &&
           prepared_writer_file_slot_ == expected_file_slot &&
           storage_failover_epoch_.load(std::memory_order_acquire) == epoch &&
           storage_freeze_transition_id_ == transition_id &&
           options_.which_copy == expected_file_slot &&
           !storage_failover_frozen_.load(std::memory_order_acquire) &&
           !shutting_down_.load(std::memory_order_acquire) && bg_error_.ok() &&
           (type != kMain ||
            HasOwnerWalRetentionLocked(versions_->self_node_id_.load(),
                                       request.target().shard_epoch()));
  };

  Status status;

  {
    MutexLock lock(&mutex_);
    if (!reservation_is_current()) {
      status = Status::IOError(
          "writer preparation was invalidated before WAL allocation");
    } else if (dag_preheat_slot_.log_number > writer_context_->logfile_number &&
               dag_preheat_slot_.Matches(expected_file_slot, epoch,
                                         transition_id, 0,
                                         options_.which_client)) {
      wal = std::exchange(dag_preheat_slot_, {});
    } else {
      DiscardDagPreheatSlotLocked();
      auto& current = *writer_context_;
      if (current.prepared_slot.Matches(expected_file_slot, epoch,
                                        transition_id, current.generation,
                                        options_.which_client) &&
          current.mem &&
          current.mem->ApproximateMemoryUsage() <
              options_.write_buffer_size * 85 / 100) {
        wal = std::exchange(current.prepared_slot, {});
      } else {
        wal.slot = expected_file_slot;
        wal.failover_epoch = epoch;
        wal.freeze_transition_id = transition_id;
        wal.which_client = options_.which_client;
        wal.log_number = versions_->NewFileNumber();
        if (wal.log_number == 0) {
          status = Status::IOError("WAL file number allocation returned zero");
        } else if (!reservation_is_current()) {
          status = Status::IOError(
              "writer preparation was invalidated during WAL allocation");
        }
      }
    }
  }

  if (status.ok() && !wal.ready) {
    MutexLock lock(&mutex_);
    if (!reservation_is_current()) {
      status =
          Status::IOError("writer preparation was invalidated before WAL I/O");
    }
  }
  if (status.ok() && !wal.ready) status = CreatePreparedWal(wal);
  if (status.ok()) {
    try {
      MutexLock admission(&prepared->admission_mu);
      prepared->runner =
          std::thread(&DBImpl::DispatchedWriteLoop, this, std::ref(*prepared));
    } catch (const std::system_error& error) {
      status = Status::IOError("cannot start prepared writer", error.what());
    }
  }

  if (status.ok()) {
    MutexLock lock(&mutex_);
    if (reservation_is_current()) {
      prepared->logfile = wal.logfile;
      prepared->logfile_number = wal.log_number;
      prepared->first_wal_number = wal.log_number;
      prepared->log = wal.log;
      prepared->mem = wal.mem;
#ifdef REPLICA_MEM
      if (replica_sender_started_)
        BindReplicaMemTable(prepared->mem, prepared->generation,
                            prepared->logfile_number);
#endif
      MutexLock admission(&writer_context_->admission_mu);
      writer_context_->prepared_successor = prepared;
      return Status::OK();
    }
    status = Status::IOError("writer preparation was invalidated");
  }

  StopDispatchedWriteLane(*prepared);
  if (wal.mem) wal.mem->Unref();
  delete wal.log;
  if (wal.logfile) CloseUnusedPreparedWal(wal);
  MutexLock lock(&mutex_);
  if (writer_resources_[1] == prepared) {
    writer_resources_[1].reset();
    InstallSuperVersionLocked(versions_->current());
    prepared_writer_generation_ = 0;
    prepared_writer_file_slot_ = -1;
  }
  return status;
}

Status DBImpl::CancelPreparedWriterGeneration(
    const CancelWriterGenerationArg& request) {
  const uint64_t target_generation = request.target_generation();
  std::lock_guard<std::mutex> prepare_lock(writer_prepare_mu_);
  std::shared_ptr<WriterContext> prepared;
  PreparedMemTableSlot wal;
  {
    MutexLock lock(&mutex_);
    if (target_generation == 0 ||
        target_generation <= writer_context_->generation) {
      return Status::InvalidArgument("cannot cancel active writer generation");
    }
    if (target_generation <= last_cancelled_writer_generation_) {
      return Status::OK();
    }
    if (writer_resources_[1] &&
        (prepared_writer_generation_ != target_generation ||
         !SameShard(*writer_resources_[1]->shard, request.target()))) {
      return Status::InvalidArgument(
          "prepared writer generation does not match");
    }
    if (!writer_resources_[1]) {
      last_cancelled_writer_generation_ = target_generation;
      return Status::OK();
    }
    {
      MutexLock admission(&writer_context_->admission_mu);
      if (writer_context_->published_cutoff) {
        return Status::InvalidArgument("cannot cancel committed cutoff");
      }
      last_cancelled_writer_generation_ = target_generation;
      prepared = std::move(writer_resources_[1]);
      writer_context_->prepared_successor.reset();
      writer_context_->cutoff_sequence.reset();
      shard_admission_ = ShardAdmission::kOpen;
      writer_context_->admission_cv.SignalAll();
    }
    DiscardPreparedSlotLocked(prepared->prepared_slot);
    InstallSuperVersionLocked(versions_->current());
    background_work_finished_signal_.SignalAll();
    wal.ready = true;
    wal.slot = prepared_writer_file_slot_;
    wal.failover_epoch = prepared->prepared_storage_epoch;
    wal.which_client = options_.which_client;
    prepared_writer_generation_ = 0;
    prepared_writer_file_slot_ = -1;
  }

  StopDispatchedWriteLane(*prepared);
  wal.log_number = prepared->logfile_number;
  wal.logfile = std::exchange(prepared->logfile, nullptr);
#ifdef REPLICA_MEM
  RetireReplicaMemBinding(prepared->mem->ReplicaSeq());
#endif
  prepared->mem->Unref();
  prepared->mem = nullptr;
  delete prepared->log;
  prepared->log = nullptr;
  if (wal.logfile) CloseUnusedPreparedWal(wal);

  return Status::OK();
}
void DBImpl::RestoreHandoffPinsLocked() {
  mutex_.AssertHeld();
  for (const auto& [id, barrier] : flush_order_barriers_) {
    for (const auto& [source, epoch] : barrier.pending_epochs) {
      wal_retention_by_owner_[source] = {epoch, storage_failover_epoch_.load(),
                                         storage_freeze_transition_id_.load()};
    }
  }
}

void DBImpl::InvalidateWalRetentionPinsLocked() {
  mutex_.AssertHeld();
  if (type != kMain) {
    return;
  }
  const uint64_t transition = storage_freeze_transition_id_.load();
  std::erase_if(wal_retention_by_owner_, [&](const auto& entry) {
    return entry.second.storage_freeze_transition_id != transition ||
           entry.second.storage_failover_epoch !=
               storage_failover_epoch_.load();
  });
  CancelPendingEditControlWaitersLocked(
      Status::IOError("WAL retention control invalidated by storage failover"));
}

Status DBImpl::WaitUntilReshardingFlushSettled(
    const std::atomic<bool>* paused) {
  MutexLock lock(&mutex_);
  std::shared_ptr<WriterContext> old;
  {
    MutexLock view(&writer_admission_view_mu_);
    old = writer_admission_view_.back();
  }
  while (old &&
         (!old->sealed_for_generation || !old->FlushDrained() ||
          old->flushing.load() || old->awaiting_flush_file) &&
         !(paused && paused->load()) && bg_error_.ok() &&
         !shutting_down_.load()) {
    background_work_finished_signal_.Wait();
  }
  if (!bg_error_.ok()) return bg_error_;
  if (shutting_down_.load()) return Status::IOError("DB is shutting down");
  return Status::OK();
}

Status DBImpl::WaitUntilReshardingEditsAcked(uint64_t* handoff_edit_id) {
  MutexLock lock(&mutex_);
  const uint64_t target = last_broadcast_edit_id_;
  std::unique_lock<std::mutex> wait_lock(
      *static_cast<std::mutex*>(mutex_.GetMutex()), std::adopt_lock);
  const bool ready =
      commit_window_cv_.wait_for(wait_lock, kXzGrpcDefaultTimeout, [&] {
        return ReshardingWatermarkCaughtUp(
                   GetMinAckedWatermarkLocked(), target, options_.client_cnt,
                   !has_bg_error_.load(std::memory_order_acquire),
                   shutting_down_) ||
               storage_failover_frozen_;
      });
  wait_lock.release();
  if (!ready)
    return Status::UnavailableView("handoff edit acknowledgement timed out");
  if (!bg_error_.ok()) return bg_error_;
  if (shutting_down_ || storage_failover_frozen_) {
    return Status::Aborted("handoff edit acknowledgement interrupted");
  }
  *handoff_edit_id = target;
  return Status::OK();
}

void DBImpl::EnqueuePendingEdit(LazyAppendLogArg* arg) {
  boost::lockfree::queue<LazyAppendLogArg*>* queue = &pending_apply_edit_queue;
  if (arg->has_ordered && ordered_stream_ != nullptr && (type == kClient)) {
    queue = &ordered_pending_apply_queue_;
  }
  while (!queue->push(arg)) {
  }
  pending_edit_count_.fetch_add(1, std::memory_order_release);
  // Followers/copies have a worker that drains both queues under a blocking
  // mutex acquire. Waking it unconditionally removes the lost-wakeup window
  // left by callers that only schedule bg work on a successful try_lock.
  WakeOrderedApplyWorker();
  WakeMainEditApplyWorker();
}

bool ReleaseWalRetention(WalRetentionByOwner& pins, uint32_t owner,
                         const WalRetentionPin& expected) {
  const auto pin = pins.find(owner);
  if (pin == pins.end() || pin->second != expected) return false;
  pins.erase(pin);
  return true;
}

bool DBImpl::HasOwnerWalRetentionLocked(uint32_t node_id,
                                        uint64_t target_epoch) const {
  const auto pin = wal_retention_by_owner_.find(node_id);
  return pin != wal_retention_by_owner_.end() &&
         pin->second.target_epoch == target_epoch;
}

Status DBImpl::EnqueueWalRetentionPins(
    const ActiveRangeMap& participants,
    std::shared_ptr<PendingEditControlCompletion>* out) {
  auto completion = std::make_shared<PendingEditControlCompletion>();
  auto arg = std::make_unique<LazyAppendLogArg>();
  arg->control_completion = completion;
  for (const auto& entry : participants.entries) {
    if (entry.writer_generation == participants.generation) {
      arg->wal_retention_targets.emplace_back(entry.physical_node_id,
                                              entry.shard_epoch);
    }
  }

  {
    MutexLock lock(&mutex_);
    if (shutting_down_.load() || storage_failover_frozen_.load()) {
      return Status::IOError("cannot pin WALs while DB is stopping or frozen");
    }
    if (!bg_error_.ok()) return bg_error_;
    arg->storage_failover_epoch = storage_failover_epoch_.load();
    arg->storage_freeze_transition_id = storage_freeze_transition_id_.load();
    pending_edit_control_completions_.push_back(completion);
    EnqueuePendingEdit(arg.release());
    MaybeScheduleCompaction();
  }
  *out = std::move(completion);
  return Status::OK();
}

Status DBImpl::Put(const WriteOptions& o, const Slice& key, const Slice& val) {
#ifdef GET_INNER_PUT_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

  auto ret = DB::Put(o, key, val);

#ifdef GET_INNER_PUT_TIME
  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
      end_time - start_time);
  thread_safe_print::ThreadSafePrintLine("IT", duration.count());
#endif

  return ret;
}

Status DBImpl::Delete(const WriteOptions& options, const Slice& key) {
  return DB::Delete(options, key);
}
// #define WRITE_BREAK_DOWN

Status DBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
  WaitIfStorageFrozen();
  for (;;) {
    std::shared_ptr<WriterContext> selected;
    {
      MutexLock view(&writer_admission_view_mu_);
      selected = writer_admission_view_.front();
      selected->admission_mu.Lock();
    }
    if (!updates || !selected->cutoff_sequence ||
        selected->admission_stopping) {
      return WriteWithAdmissionLock(options, updates, *selected, nullptr);
    }
    selected->admission_cv.Wait();
    selected->admission_mu.Unlock();
  }
}

void DBImpl::WriterContext::PublishSequenceFloor(VersionSet& versions,
                                                 SequenceNumber floor) {
  inherited_sequence_floor = std::max(inherited_sequence_floor, floor);
  last_assigned_sequence =
      std::max(last_assigned_sequence, inherited_sequence_floor);
  PublishVisibleSequence(inherited_sequence_floor);
  versions.SetLastSequence(inherited_sequence_floor);
  sequence_initialized = true;
}

Status RetainPublishRecord(PublishRecords& records,
                           const PublishWriterGenerationArg& request,
                           uint32_t owner, uint64_t boot) {
  const auto& decision = request.window_record();
  const auto& cutoff = request.cutoff();
  const auto id = decision.window_id();
  if (!id || id != cutoff.target_generation() ||
      decision.global_cutoff() != request.global_cutoff())
    return Status::InvalidArgument("missing or inconsistent window decision");
  bool found = false;
  for (const auto& e : decision.participants()) {
    if (e.physical_node_id() != owner) continue;
    if (found || e.boot_inc() != boot ||
        e.old_shard_epoch() != cutoff.old_shard_epoch() ||
        e.new_shard_epoch() != cutoff.target().shard_epoch() ||
        e.new_min_key() != cutoff.target().min_key_include() ||
        e.new_max_key() != cutoff.target().max_key_not_include() ||
        e.wal_retention_target_epoch() != e.new_shard_epoch())
      return Status::InvalidArgument("inconsistent window participant");
    found = true;
  }
  if (!found) return Status::InvalidArgument("missing window participant");
  auto [it, inserted] = records.try_emplace(id, decision);
  if (!inserted &&
      it->second.SerializeAsString() != decision.SerializeAsString())
    return Status::InvalidArgument("conflicting window decision");
  PrunePublishRecords(records, request);
  return Status::OK();
}

Status DBImpl::PublishWriterGeneration(
    const PublishWriterGenerationArg& request, bool takeover) {
  const auto& cutoff = request.cutoff();
  const auto boundary = request.global_cutoff();
  MutexLock db_lock(&mutex_);
  {
    MutexLock view(&writer_admission_view_mu_);
    auto old = writer_admission_view_.back();
    if (!old) old = writer_admission_view_.front();
    MutexLock admission(&old->admission_mu);
    const auto next = old->prepared_successor;
    if (!next || next->generation != cutoff.target_generation() ||
        old->generation != cutoff.old_generation() || !old->shard ||
        old->shard->shard_epoch() != cutoff.old_shard_epoch() ||
        !SameShard(*next->shard, cutoff.target())) {
      return Status::InvalidArgument("unknown prepared generation");
    }
    if (!old->cutoff_sequence || boundary < *old->cutoff_sequence ||
        boundary >= kMaxSequenceNumber ||
        (old->published_cutoff && boundary != *old->published_cutoff)) {
      return Status::InvalidArgument("inconsistent write publication boundary");
    }
    const bool retry = writer_admission_view_.front() == next;
    if (!retry &&
        (old->admission_stopping || shutting_down_.load() ||
         has_bg_error_.load() ||
         (storage_failover_frozen_.load() && !takeover) ||
         next->prepared_storage_epoch != storage_failover_epoch_.load() ||
         next->prepared_freeze_transition !=
             storage_freeze_transition_id_.load())) {
      return Status::IOError("writer preparation is no longer current");
    }
    auto status =
        RetainPublishRecord(retained_publish_records_, request,
                            versions_->self_node_id_.load(), ProcessBootInc());
    if (!status.ok() || retry) return status;
    old->published_cutoff = boundary;
    MutexLock successor(&next->admission_mu);
    next->PublishSequenceFloor(*versions_, boundary);
    covered_handoff_edit_id_.reset();
    history_shard_ = old->shard;
    history_cutoff_ = boundary;
    shard_admission_ = ShardAdmission::kOpen;
    writer_admission_view_ = {next, old};
    InstallSuperVersionLocked(versions_->current());
    old->flush_after_publication = true;
    old->dispatch_cv.SignalAll();
    old->admission_cv.SignalAll();
  }
  background_work_finished_signal_.SignalAll();
  return Status::OK();
}

Status DBImpl::SealShardEpoch(const SealShardEpochArg& request,
                              uint64_t* highest) {
  MutexLock lock(&mutex_);
  const auto current = CurrentWriterContext();
  if (current->generation != request.old_generation() || !current->shard ||
      current->shard->shard_epoch() != request.old_shard_epoch() ||
      !writer_resources_[1] ||
      !SameShard(*writer_resources_[1]->shard, request.target())) {
    return Status::InvalidArgument("unknown shard epoch for sealing");
  }
  Status status = current->SealAdmission(request.target_generation(), highest);
  if (status.ok() && shard_admission_ != ShardAdmission::kSealing) {
    shard_admission_ = ShardAdmission::kSealing;
    InstallSuperVersionLocked(versions_->current());
  }
  return status;
}

Status DBImpl::WriterContext::SealAdmission(uint64_t target_generation,
                                            uint64_t* highest) {
  MutexLock lock(&admission_mu);
  if (!sequence_initialized || admission_stopping || !prepared_successor ||
      prepared_successor->generation != target_generation) {
    return Status::InvalidArgument("cutoff target is not prepared");
  }
  if (!cutoff_sequence) {
    cutoff_sequence =
        std::max(last_assigned_sequence, inherited_sequence_floor);
  }
  *highest = *cutoff_sequence;
  return Status::OK();
}

void DBImpl::WriteDispatchedAsync(std::unique_ptr<WriteBatch> updates,
                                  const Slice& key, uint64_t shard_epoch,
                                  ShardWriteCompletion completion) {
  for (;;) {
    const auto current = CurrentWriterContext();
    uint64_t generation = 0, target_epoch = 0;
    Status status;
    {
      MutexLock lock(&current->admission_mu);
      if (current->published_cutoff) continue;
      status = EnqueueDispatchedWriteLocked(*current, std::move(updates), key,
                                            shard_epoch, completion, generation,
                                            target_epoch);
    }
    if (status.ok()) return;
    if (!status.IsStaleShardEpoch()) {
      completion(status, nullptr);
    } else if (generation && (shutting_down_ || has_bg_error_ ||
                              storage_failover_frozen_ || wait_main_.waiting)) {
      completion(Status::UnavailableView("sealed writer unavailable"), nullptr);
    } else {
      const auto delta =
          PointRejectionDelta(*current->shard, versions_->self_node_id_.load(),
                              generation, target_epoch);
      completion(status, &delta);
    }
    return;
  }
}

Status DBImpl::EnqueueDispatchedWriteLocked(
    WriterContext& context, std::unique_ptr<WriteBatch> updates,
    const Slice& key, uint64_t shard_epoch, ShardWriteCompletion& completion,
    uint64_t& target_generation, uint64_t& target_epoch) {
  if (context.admission_stopping || !context.sequence_initialized) {
    return Status::UnavailableView("writer is unavailable");
  }
  auto admission = AdmitShardPoint(context.shard.get(), shard_epoch, key);
  if (!admission.ok()) return admission;
  if (context.cutoff_sequence) {
    const auto* next = context.prepared_successor.get();
    if (!next || !next->shard || next->generation <= context.generation ||
        next->shard->shard_epoch() <= shard_epoch) {
      return Status::UnavailableView("sealed writer has no valid successor");
    }
    target_generation = next->generation;
    target_epoch = next->shard->shard_epoch();
    return Status::StaleShardEpoch("writer admission is sealed");
  }
  if (!updates || WriteBatchInternal::Count(updates.get()) <= 0) {
    return Status::InvalidArgument("invalid dispatched write");
  }
  auto writer = std::make_unique<DispatchedWriter>(std::move(updates));
  Status status =
      ReserveWriteSequenceLocked(context, writer.get(), writer->batch);
  if (status.ok()) {
    writer->completion = std::move(completion);
    context.queue.emplace_back(std::move(writer));
    context.dispatch_cv.Signal();
  }
  return status;
}

std::shared_ptr<DBImpl::WriterContext> DBImpl::CurrentWriterContext() {
  MutexLock view(&writer_admission_view_mu_);
  return writer_admission_view_.front();
}

NO_THREAD_SAFETY_ANALYSIS
Status DBImpl::WriteWithAdmissionLock(const WriteOptions& options,
                                      WriteBatch* updates,
                                      WriterContext& context,
                                      Writer* queued_writer, bool seal_wal) {
#ifdef WRITE_BREAK_DOWN
  auto write_start = std::chrono::high_resolution_clock::now();
  std::stringstream ss;
#endif
  if (queued_writer != nullptr) updates = queued_writer->batch;

  Writer local_writer;
  Writer& w = queued_writer == nullptr ? local_writer : *queued_writer;
  Status admission_status;

  if (!context.sequence_initialized) {
    assert(queued_writer == nullptr);
    context.admission_mu.Unlock();
    return Status::IOError("write sequence watermark is not initialized");
  }
#ifdef WRITE_BREAK_DOWN
  {
    auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
    auto until_get_mutex_time =
        std::chrono::duration_cast<std::chrono::microseconds>(
            until_get_mutex_end - write_start)
            .count();
    ss << "1time:" << until_get_mutex_time << " ";
  }
#endif

  if (queued_writer == nullptr) {
    if (context.admission_stopping) {
      context.admission_mu.Unlock();
      return Status::IOError("writer admission stopped");
    }
    w.batch = updates;
    w.sync = options.sync;
    w.done = false;
    if (updates != nullptr) {
      w.admission_status = ReserveWriteSequenceLocked(context, &w, updates);
    }
    ++context.sync_writers;
    context.queue.emplace_back(&w);
    context.dispatch_cv.SignalAll();
    context.admission_cv.SignalAll();
  }

  while (!w.done &&
         (context.queue.empty() || context.queue.front().writer != &w ||
          context.active_head != nullptr)) {
    context.admission_cv.Wait();
  }
  if (w.done) {
    const Status completed = w.status;
    assert(queued_writer == nullptr);
    if (--context.sync_writers == 0 && context.admission_stopping) {
      context.admission_cv.SignalAll();
    }
    context.admission_mu.Unlock();
    return completed;
  }
  assert(!context.queue.empty() && context.queue.front().writer == &w &&
         context.active_head == nullptr);
  context.active_head = &w;
  admission_status = w.admission_status;
  context.admission_mu.Unlock();

  mutex_.Lock();
  bool holding_mutex = true;
  bool wake_failover = false;

  Status status;
  uint64_t last_sequence = 0;
  Writer* last_writer = &w;
  WriteBatch* write_batch = nullptr;
  for (;;) {
    // May temporarily unlock and wait.
    status = admission_status;
    if (status.ok()) {
      status = seal_wal ? SealWriterWal(context)
                        : MakeRoomForWrite(context, updates == nullptr);
    }
    if (GSL_UNLIKELY(g_fa_first_commit.load(std::memory_order_relaxed)) &&
        status.ok() && updates != nullptr) {
      if (g_fa_first_commit.exchange(false, std::memory_order_relaxed)) {
        thread_safe_print::FaTs("first_write_committed",
                                " l0=", versions_->NumLevelFiles(0),
                                " has_imm=", context.HasImm() ? 1 : 0,
                                " type=", static_cast<int>(type));
        NoteFgInsertResumed(versions_->NumLevelFiles(0),
                            context.HasImm() ? 1 : 0, static_cast<int>(type));
        spdk_env::DumpFaCqErrSummary("first_write_committed");
      }
    }

#ifdef WRITE_BREAK_DOWN
    {
      auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
      auto until_get_mutex_time =
          std::chrono::duration_cast<std::chrono::microseconds>(
              until_get_mutex_end - write_start)
              .count();
      ss << "3time:" << until_get_mutex_time << " ";
    }
#endif

    last_writer = &w;
    if (!(status.ok() && updates != nullptr)) {
      context.admission_mu.Lock();
      break;
    }
    if (storage_failover_frozen_.load(std::memory_order_relaxed)) {
      storage_failover_cv_.Wait();
      continue;
    }
    context.admission_mu.Lock();
    last_sequence =
        context.last_visible_sequence.load(std::memory_order_acquire);
    write_batch = BuildBatchGroup(context, &last_writer);
    const uint32_t write_count =
        static_cast<uint32_t>(WriteBatchInternal::Count(write_batch));
    if (write_count > 0) {
      Writer* first_reserved = nullptr;
      for (auto grouped = context.queue.begin(); grouped != context.queue.end();
           ++grouped) {
        if (grouped->writer->sequence_count > 0) {
          first_reserved = grouped->writer;
          break;
        }
        if (grouped->writer == last_writer) break;
      }
      assert(first_reserved != nullptr && first_reserved->sequence_reserved);
      WriteBatchInternal::SetSequence(write_batch,
                                      first_reserved->sequence_start);
      last_sequence = first_reserved->sequence_start + write_count - 1;
    } else {
      WriteBatchInternal::SetSequence(write_batch, last_sequence);
    }
    context.admission_mu.Unlock();

    // Add to log and apply to memtable. We can release the lock
    // during this phase since &w is currently responsible for logging
    // and protects against concurrent loggers and concurrent writes
    // into context.mem.
    {
      w.attempt_state.store(WriterAttemptState::kWalInFlight,
                            std::memory_order_release);
      mutex_.Unlock();
      holding_mutex = false;

      const std::string& batch_string =
          WriteBatchInternal::ContentsString(write_batch);
      if (options.sync) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "sync write not support");
        exit(-1);  // NOLINT
      }

#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "4time:" << until_get_mutex_time << " ";
      }
#endif

#ifdef REPLICA_MEM
      const uint64_t replica_which_node =
          options_.type == kMain
              ? 0
              : static_cast<uint64_t>(options_.which_client) + 1;
#endif

      status = context.log->RegisterSubSgAndHoldStringAndAddRecord(
          batch_string, context.log->GetThisSignal());
#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "5time:" << until_get_mutex_time << " ";
      }
#endif

      if (status.ok() && options.sync) {
        status = context.logfile->Sync();
      }

#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "6time:" << until_get_mutex_time << " ";
      }
#endif
      auto expected_attempt = WriterAttemptState::kWalInFlight;
      if (!w.attempt_state.compare_exchange_strong(
              expected_attempt, WriterAttemptState::kApplying,
              std::memory_order_seq_cst, std::memory_order_seq_cst)) {
        mutex_.Lock();
        holding_mutex = true;
        assert(expected_attempt == WriterAttemptState::kAbandonedWal);
        w.attempt_state.store(WriterAttemptState::kRetryReady,
                              std::memory_order_release);
        if (writer_attempt_waiting_.load(std::memory_order_acquire)) {
          writer_attempt_cv_.SignalAll();
        }
        last_writer = &w;
        context.admission_mu.Lock();
        w.batch = updates;
        assert(!context.queue.empty() && context.queue.front().writer == &w &&
               context.active_head == &w);
        context.admission_mu.Unlock();
        if (write_batch == context.tmp_batch) context.tmp_batch->Clear();
        while (storage_failover_frozen_.load(std::memory_order_acquire) &&
               !shutting_down_.load(std::memory_order_acquire)) {
          storage_failover_cv_.Wait();
        }
        w.attempt_state.store(WriterAttemptState::kIdle,
                              std::memory_order_relaxed);
        continue;
      }
      if (status.ok()) {
        status = WriteBatchInternal::InsertInto(write_batch, context.mem);
      }
      if (status.ok()) {
#define KEEP_MEM_BLOOM
#ifdef KEEP_MEM_BLOOM
        {
          class Handler : public WriteBatch::Handler {
           public:
            void Put(const Slice& key, const Slice& /*value*/) override {
              bloom_add(bloom_x, (const void*)key.data(), (int)key.size());
            }
            void Delete(const Slice& key) override {
              bloom_add(bloom_x, (const void*)key.data(), (int)key.size());
            }
            bloom* bloom_x;
          } hd;
          hd.bloom_x = context.mem->bloom_for_memtable_;
          write_batch->Iterate(&hd);
        }
#endif
#ifdef REPLICA_MEM
        EnqueueReplicaBatch(std::string(batch_string),
                            context.mem->ReplicaSeq(), replica_which_node);
#endif
      }

#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "7time:" << until_get_mutex_time << " ";
      }
#endif

#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "8time:" << until_get_mutex_time << " ";
      }
#endif

      if (!status.ok() ||
          storage_failover_frozen_.load(std::memory_order_acquire) ||
          writer_attempt_waiting_.load(std::memory_order_acquire)) {
        mutex_.Lock();
        holding_mutex = true;
        if (!status.ok()) RecordBackgroundError(status);
      }
#ifdef WRITE_BREAK_DOWN
      {
        auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
        auto until_get_mutex_time =
            std::chrono::duration_cast<std::chrono::microseconds>(
                until_get_mutex_end - write_start)
                .count();
        ss << "9time:" << until_get_mutex_time << " ";
      }
#endif
    }
    if (write_batch == context.tmp_batch) context.tmp_batch->Clear();

    context.admission_mu.Lock();
    assert(last_sequence <= context.last_assigned_sequence);
    if (status.ok()) versions_->SetLastSequence(last_sequence);
#ifdef ELSMTREE_HA_FA_TS
    if (GSL_UNLIKELY(g_fa_first_visible.load(std::memory_order_relaxed)) &&
        status.ok() && updates != nullptr) {
      if (g_fa_first_visible.exchange(false, std::memory_order_relaxed)) {
        const auto sv = SnapshotSuperVersion();
        thread_safe_print::FaTs(
            "first_write_visible", " l0=", sv ? sv->version->NumFiles(0) : 0,
            " has_imm=",
            context.has_imm.load(std::memory_order_acquire) ? 1 : 0,
            " seq=", last_sequence, " type=", static_cast<int>(type));
      }
    }
#endif
    if (holding_mutex) {
      w.attempt_state.store(WriterAttemptState::kIdle,
                            std::memory_order_release);
      if (writer_attempt_waiting_.load(std::memory_order_acquire)) {
        writer_attempt_cv_.SignalAll();
      }
    } else {
      // Paired with failover's waiting store and attempt-state load.
      w.attempt_state.store(WriterAttemptState::kIdle,
                            std::memory_order_seq_cst);
      wake_failover = writer_attempt_waiting_.load(std::memory_order_seq_cst);
    }
    break;
  }
  if (holding_mutex) mutex_.Unlock();

  auto completed = RetireWriteGroupLocked(context, w, last_writer, status);
  context.admission_mu.Unlock();
  if (GSL_UNLIKELY(wake_failover)) {
    MutexLock lock(&mutex_);
    writer_attempt_cv_.SignalAll();
  }

#ifdef WRITE_BREAK_DOWN
  {
    auto until_get_mutex_end = std::chrono::high_resolution_clock::now();
    auto until_get_mutex_time =
        std::chrono::duration_cast<std::chrono::microseconds>(
            until_get_mutex_end - write_start)
            .count();
    ss << "10time:" << until_get_mutex_time << " ";
    // > 0.1s
    if (until_get_mutex_time > 100000) {
      thread_safe_print::ThreadSafePrintLine(ss.str());
    }
  }
#endif

  EnqueueDispatchedCompletions(std::move(completed));
  if (queued_writer == nullptr) {
    MutexLock lock(&context.admission_mu);
    if (--context.sync_writers == 0 && context.admission_stopping) {
      context.admission_cv.SignalAll();
    }
  }
  return status;
}

Status DBImpl::ReserveWriteSequenceLocked(WriterContext& context,
                                          Writer* writer, WriteBatch* updates) {
  context.admission_mu.AssertHeld();
  if (!context.sequence_initialized) {
    return Status::IOError("write sequence watermark is not initialized");
  }
  const int count = WriteBatchInternal::Count(updates);
  if (count < 0) {
    return Status::InvalidArgument("negative write batch count");
  }
  if (count == 0) return Status::OK();

  const uint64_t reserved_through = context.last_assigned_sequence;
  const uint64_t requested_count = static_cast<uint64_t>(count);
  if (!CanReserveWriteSequenceRange(reserved_through, requested_count)) {
    return Status::InvalidArgument("sequence number exceeds 56-bit limit");
  }
  writer->sequence_start = reserved_through + 1;
  writer->sequence_count = static_cast<uint32_t>(count);
  writer->sequence_reserved = true;
  context.last_assigned_sequence += requested_count;
  return Status::OK();
}

void DBImpl::AdvanceVisibleAcrossEmptyFloorGapLocked(WriterContext& context) {
  context.admission_mu.AssertHeld();
  uint64_t ceiling = context.last_assigned_sequence;
  for (const auto& pending : context.queue) {
    if (pending.writer->sequence_reserved) {
      ceiling = pending.writer->sequence_start - 1;
      break;
    }
  }
  context.PublishVisibleSequence(ceiling);
}

void DBImpl::InitializeWriteSequenceWatermarkLocked() {
  mutex_.AssertHeld();
  MutexLock admission(&writer_context_->admission_mu);
  assert(!writer_context_->sequence_initialized);
  writer_context_->last_assigned_sequence = versions_->LastSequence();
  writer_context_->PublishVisibleSequence(
      writer_context_->last_assigned_sequence);
  writer_context_->sequence_initialized = true;
}

void DBImpl::AdvanceWriteSequenceWatermarkLocked(uint64_t visible_sequence) {
  mutex_.AssertHeld();
  const auto current = CurrentWriterContext();
  MutexLock admission(&current->admission_mu);
  current->PublishVisibleSequence(visible_sequence);
  current->last_assigned_sequence =
      std::max(current->last_assigned_sequence, visible_sequence);
}

void DBImpl::DispatchedWriteLoop(WriterContext& context) {
  pthread_setname_np(pthread_self(), "dispatch_apply");
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  const int dispatch_core =
      g_dispatch_apply_core >= 0 ? g_dispatch_apply_core : g_leveldb_bg_core;
  CPU_SET(dispatch_core, &cpuset);
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);

  for (;;) {
    context.admission_mu.Lock();
    while (true) {
      if (context.active_head == nullptr) {
        if (!context.queue.empty() && context.queue.front().owned) {
          WriteWithAdmissionLock(WriteOptions(), nullptr, context,
                                 context.queue.front().writer);
          break;
        }
        if (context.queue.empty()) {
          if (context.admission_stopping) {
            context.admission_mu.Unlock();
            return;
          }
          if (context.flush_after_publication) {
            Status status = WriteWithAdmissionLock(WriteOptions(), nullptr,
                                                   context, nullptr, true);
            if (!status.ok() && !shutting_down_.load()) {
              MutexLock lock(&mutex_);
              RecordBackgroundError(status);
            }
            return;
          }
        }
      }
      context.dispatch_cv.Wait();
    }
  }
}

void DBImpl::StopDispatchedWriteLane(WriterContext& context) {
  std::thread runner;
  {
    MutexLock lock(&context.admission_mu);
    context.admission_stopping = true;
    context.admission_cv.SignalAll();
    context.dispatch_cv.SignalAll();
    while (context.runner_joining) context.admission_cv.Wait();
    context.runner_joining = context.runner.joinable();
    runner = std::move(context.runner);
  }
  if (runner.joinable()) runner.join();
  MutexLock lock(&context.admission_mu);
  while (context.sync_writers != 0) context.admission_cv.Wait();
  context.runner_joining = false;
  context.admission_cv.SignalAll();
}

std::unique_ptr<DBImpl::DispatchedWriter> DBImpl::RetireWriteGroupLocked(
    WriterContext& context, Writer& head, Writer* last, const Status& status) {
  assert(context.active_head == &head && !context.queue.empty() &&
         context.queue.front().writer == &head);
  std::unique_ptr<DispatchedWriter> completed;
  auto* tail = &completed;
  for (;;) {
    auto& entry = context.queue.front();
    Writer* ready = entry.writer;
    if (entry.owned) {
      ready->status = status;
      *tail = std::move(entry.owned);
      tail = &(*tail)->next_completed;
    } else if (ready != &head) {
      ready->status = status;
      ready->done = true;
    }
    context.queue.pop_front();
    if (ready == last) break;
  }
  if (status.ok()) {
    AdvanceVisibleAcrossEmptyFloorGapLocked(context);
  }
  context.active_head = nullptr;
  context.admission_cv.SignalAll();
  context.dispatch_cv.SignalAll();
  return completed;
}

void DBImpl::CompleteDispatchedWrites(
    std::unique_ptr<DispatchedWriter> completed) {
  while (completed) {
    auto current = std::move(completed);
    completed = std::move(current->next_completed);
    current->completion(current->status, nullptr);
  }
}

void DBImpl::StartWriteCompletionPool() {
  if (g_write_reply_cores.empty()) return;
  write_completion_workers_.reserve(g_write_reply_cores.size());
  for (int pin_core : g_write_reply_cores) {
    write_completion_workers_.emplace_back([this, pin_core] {
      pthread_setname_np(pthread_self(), "write_reply");
      if (pin_core >= 0) {
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(pin_core, &cpuset);
        pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
      }
      for (;;) {
        std::unique_ptr<DispatchedWriter> item;
        {
          std::unique_lock<std::mutex> lock(write_completion_mu_);
          write_completion_cv_.wait(lock, [this] {
            return write_completion_stopping_ ||
                   !write_completion_queue_.empty();
          });
          if (write_completion_queue_.empty()) return;
          item = std::move(write_completion_queue_.front());
          write_completion_queue_.pop_front();
        }
        item->completion(item->status, nullptr);
      }
    });
  }
}

void DBImpl::StopWriteCompletionPool() {
  if (write_completion_workers_.empty()) return;
  {
    std::lock_guard<std::mutex> lock(write_completion_mu_);
    write_completion_stopping_ = true;
  }
  write_completion_cv_.notify_all();
  for (auto& worker : write_completion_workers_) {
    if (worker.joinable()) worker.join();
  }
  write_completion_workers_.clear();
}

void DBImpl::EnqueueDispatchedCompletions(
    std::unique_ptr<DispatchedWriter> completed) {
  if (!completed) return;
  if (write_completion_workers_.empty()) {
    CompleteDispatchedWrites(std::move(completed));
    return;
  }
  size_t count = 0;
  {
    std::lock_guard<std::mutex> lock(write_completion_mu_);
    while (completed) {
      auto current = std::move(completed);
      completed = std::move(current->next_completed);
      write_completion_queue_.push_back(std::move(current));
      ++count;
    }
  }
  if (count > 1) {
    write_completion_cv_.notify_all();
  } else if (count == 1) {
    write_completion_cv_.notify_one();
  }
}

// REQUIRES: Writer list must be non-empty
// REQUIRES: First writer must have a non-null batch
WriteBatch* DBImpl::BuildBatchGroup(WriterContext& context,
                                    Writer** last_writer) {
  context.admission_mu.AssertHeld();
  assert(!context.queue.empty());
  Writer* first = context.queue.front().writer;
  WriteBatch* result = first->batch;
  assert(result != nullptr);

  size_t size = WriteBatchInternal::ByteSize(first->batch);

  // Allow the group to grow up to a maximum size, but if the
  // original write is small, limit the growth so we do not slow
  // down the small write too much.
  size_t max_size = 1 << 20;
  if (size <= (128 << 10)) {
    max_size = size + (128 << 10);
  }

  *last_writer = first;
  uint64_t next_sequence = 0;
  uint64_t grouped_count = 0;
  auto check_reservation = [&](Writer* writer) {
    if (writer->sequence_count == 0) return;
    assert(writer->sequence_reserved);
    if (grouped_count == 0) {
      next_sequence = writer->sequence_start;
    } else {
      assert(writer->sequence_start == next_sequence);
    }
    next_sequence += writer->sequence_count;
    grouped_count += writer->sequence_count;
  };
  check_reservation(first);
  auto iter = context.queue.begin();
  ++iter;  // Advance past "first"
  for (; iter != context.queue.end(); ++iter) {
    Writer* w = iter->writer;
    if (w->sync && !first->sync) {
      // Do not include a sync write into a batch handled by a non-sync write.
      break;
    }

    if (w->batch == nullptr || !w->admission_status.ok()) break;
    size += WriteBatchInternal::ByteSize(w->batch);
    if (size > max_size) break;

    check_reservation(w);

    if (result == first->batch) {
      result = context.tmp_batch;
      assert(WriteBatchInternal::Count(result) == 0);
      WriteBatchInternal::Append(result, first->batch);
    }
    WriteBatchInternal::Append(result, w->batch);
    *last_writer = w;
  }
  assert(grouped_count ==
         static_cast<uint64_t>(WriteBatchInternal::Count(result)));
  return result;
}

bool DBImpl::PreparedMemTableSlot::Matches(int current_slot, uint64_t epoch,
                                           uint64_t transition,
                                           uint64_t generation,
                                           int client) const {
  return ready && slot == current_slot && failover_epoch == epoch &&
         freeze_transition_id == transition &&
         writer_generation == generation && which_client == client &&
         WalFileMatchesSlot(logfile->GetBlobMeta()->GetWhichCopy(),
                            current_slot);
}

void DBImpl::PreparedMemTableSlot::Discard(VersionSet& versions) const {
  versions.MarkFileNumberUsed(log_number);
  if (mem) mem->Unref();
  delete log;
}

void DBImpl::WriterContext::RotateMemTable(const PreparedMemTableSlot& next,
                                           uint64_t epoch, int slot) {
  assert(next.log_number > logfile_number);
  ++pending_wal_closes;
  imms.push_back({
      .mem = mem,
      .max_sequence = last_visible_sequence.load(std::memory_order_acquire),
      .next_log_number = next.log_number,
      .old_log = log,
      .old_logfile = logfile,
      .old_logfile_number = logfile_number,
      .wal_owner = this,
      .wal_epoch = epoch,
      .wal_slot = slot,
  });
  logfile = next.logfile;
  logfile_number = next.log_number;
  log = next.log;
  mem = next.mem;
  has_imm.store(true, std::memory_order_release);
}

Status DBImpl::WriterContext::WaitForFlush(
    port::CondVar& finished, const Status& bg_error,
    const std::atomic<bool>& shutting_down) const {
  while (!FlushDrained() && bg_error.ok() &&
         !shutting_down.load(std::memory_order_acquire)) {
    finished.Wait();
  }
  if (!bg_error.ok()) return bg_error;
  if (shutting_down.load(std::memory_order_acquire)) {
    return Status::IOError("DB is shutting down");
  }
  return Status::OK();
}

bool DBImpl::WalStorageContextIsCurrentLocked(uint64_t epoch, int slot) {
  mutex_.AssertHeld();
  return !storage_failover_frozen_.load(std::memory_order_acquire) &&
         epoch == storage_failover_epoch_.load(std::memory_order_acquire) &&
         slot == options_.which_copy;
}

Status DBImpl::CreatePreparedWal(PreparedMemTableSlot& slot) {
  auto status = spdk_env_->NewWritableFileWithEasyFileName(
      LogFileNameEasy(dbname_, slot.log_number), &slot.logfile,
      config::kInitWalFileSizeMb, true);
  if (!status.ok()) return status;
  if (!slot.logfile) {
    return Status::IOError(
        "NewWritableFileWithEasyFileName returned a null WAL");
  }
  auto* meta = slot.logfile->GetBlobMeta();
  if (!WalFileMatchesSlot(meta->GetWhichCopy(), slot.slot)) {
    return Status::IOError("prepared WAL belongs to a different storage slot");
  }
  meta->SetWhichClient(slot.which_client);
  slot.log = new log::Writer(slot.logfile);
  slot.mem = new MemTable(internal_comparator_);
  slot.mem->Ref();
  slot.ready = true;
  return Status::OK();
}

void DBImpl::CloseUnusedPreparedWal(const PreparedMemTableSlot& slot) {
  std::unique_ptr<WritableFile> file(slot.logfile);
  const int owned_slot = file->GetBlobMeta()->GetWhichCopy();
  {
    MutexLock lock(&mutex_);
    if (!WalStorageContextIsCurrentLocked(slot.failover_epoch, slot.slot) ||
        owned_slot < 0 || (slot.ready && owned_slot != slot.slot)) {
      file->Discard();
      return;
    }
  }
  file->Close();
  file.reset();
  {
    MutexLock lock(&mutex_);
    if (!WalStorageContextIsCurrentLocked(slot.failover_epoch, slot.slot))
      return;
  }
  spdk_env_->RemoveFile(LogFileNameEasy(dbname_, slot.log_number), owned_slot);
  MutexLock lock(&mutex_);
  if (WalStorageContextIsCurrentLocked(slot.failover_epoch, slot.slot)) {
    NoteObsoleteWalLocked(slot.log_number, slot.which_client);
  }
}

void DBImpl::DiscardDagPreheatSlotLocked() {
  mutex_.AssertHeld();
  ++dag_preheat_seq_;
  dag_preheat_slot_.in_flight = false;
  DiscardPreparedSlotLocked(dag_preheat_slot_);
}

void DBImpl::DiscardPreparedSlotLocked(PreparedMemTableSlot& prepared) {
  mutex_.AssertHeld();
  if (!prepared.ready) return;
  auto slot = std::exchange(prepared, {});
  slot.Discard(*versions_);
  if (!WalStorageContextIsCurrentLocked(slot.failover_epoch, slot.slot)) {
    slot.logfile->Discard();
    delete slot.logfile;
    return;
  }
  struct Cleanup {
    DBImpl* db;
    PreparedMemTableSlot slot;
  };
  ++in_flight_preallocs_;
  thread_pool.PostWork(
      [](void* arg) {
        std::unique_ptr<Cleanup> cleanup(static_cast<Cleanup*>(arg));
        DBImpl* db = cleanup->db;
        db->CloseUnusedPreparedWal(cleanup->slot);
        MutexLock lock(&db->mutex_);
        --db->in_flight_preallocs_;
        db->background_work_finished_signal_.SignalAll();
      },
      new Cleanup{this, slot});
}

void DBImpl::MaybeStartMemtablePreallocLocked(WriterContext* context) {
  mutex_.AssertHeld();
  auto& target = context ? context->prepared_slot : dag_preheat_slot_;
  const size_t watermark =
      options_.write_buffer_size * memtable_prealloc_watermark_pct_ / 100;
  if (!spdk_env_ || target.ready || target.in_flight ||
      (context &&
       (!context->mem || context->mem->ApproximateMemoryUsage() < watermark)) ||
      thread_pool.GetWorkerCnt() == 0 || file_number_cache_.Empty() ||
      shutting_down_.load(std::memory_order_acquire) ||
      storage_failover_frozen_.load(std::memory_order_acquire) ||
      !bg_error_.ok()) {
    return;
  }
  std::shared_ptr<WriterContext> ctx;
  if (context) {
    MutexLock admission(&context->admission_mu);
    if (context->sealed_for_generation || context->prepared_successor) return;
    ctx = writer_resources_[0].get() == context ? writer_resources_[0]
                                                : writer_resources_[1];
    assert(ctx.get() == context);
  }
  PreparedMemTableSlot slot;
  slot.slot = options_.which_copy;
  slot.failover_epoch = storage_failover_epoch_.load(std::memory_order_acquire);
  slot.freeze_transition_id = storage_freeze_transition_id_;
  slot.writer_generation = context ? context->generation : 0;
  slot.which_client = options_.which_client;
  slot.log_number = versions_->NewFileNumber();
  if (!slot.log_number) return;
  target.in_flight = true;
  ++in_flight_preallocs_;

  struct PreallocWork {
    DBImpl* db;
    std::shared_ptr<WriterContext> context;
    PreparedMemTableSlot slot;
    uint64_t seq;
  };
  thread_pool.PostWork(
      [](void* arg) {
        std::unique_ptr<PreallocWork> work(static_cast<PreallocWork*>(arg));
        DBImpl* db = work->db;
        auto& context = work->context;
        auto& slot = work->slot;
        auto& target = context ? context->prepared_slot : db->dag_preheat_slot_;
        const auto current = [&] {
          db->mutex_.AssertHeld();
          return target.in_flight &&
                 (context || work->seq == db->dag_preheat_seq_) &&
                 !db->shutting_down_.load(std::memory_order_acquire) &&
                 db->WalStorageContextIsCurrentLocked(slot.failover_epoch,
                                                      slot.slot) &&
                 slot.freeze_transition_id == db->storage_freeze_transition_id_;
        };
        db->mutex_.Lock();
        const bool create = current();
        db->mutex_.Unlock();
        if (create) db->CreatePreparedWal(slot);

        db->mutex_.Lock();
        bool publish = slot.ready && db->bg_error_.ok() && current();
        if (publish && context) {
          MutexLock admission(&context->admission_mu);
          publish = !context->sealed_for_generation &&
                    !context->prepared_successor &&
                    slot.log_number > context->logfile_number &&
                    (context == db->writer_resources_[0] ||
                     context == db->writer_resources_[1]);
        }
        if (publish) {
          target = slot;
        } else {
          slot.Discard(*db->versions_);
          db->mutex_.Unlock();
          if (slot.logfile) db->CloseUnusedPreparedWal(slot);
          db->mutex_.Lock();
          if (context || work->seq == db->dag_preheat_seq_)
            target.in_flight = false;
        }
        --db->in_flight_preallocs_;
        db->background_work_finished_signal_.SignalAll();
        db->mutex_.Unlock();
      },
      new PreallocWork{this, std::move(ctx), slot, dag_preheat_seq_});
}

Status DBImpl::SealWriterWal(WriterContext& context) {
  mutex_.AssertHeld();
  while (!shutting_down_.load()) {
    if (storage_failover_frozen_) {
      storage_failover_cv_.Wait();
    } else if (!bg_error_.ok()) {
      return bg_error_;
    } else if (!context.FlushDrained()) {
      MaybeScheduleCompaction();
      background_work_finished_signal_.Wait();
    } else {
      break;
    }
  }
  if (shutting_down_) return Status::Aborted("shutdown during WAL seal");
  const uint64_t epoch = storage_failover_epoch_.load();
  if (context.logfile && context.log &&
      WalFileMatchesSlot(context.logfile->GetBlobMeta()->GetWhichCopy(),
                         options_.which_copy)) {
    auto* log = std::exchange(context.log, nullptr);
    auto* file = std::exchange(context.logfile, nullptr);
    mutex_.Unlock();
    delete log;
    Status status = file->Close();
    delete file;
    mutex_.Lock();
    while (storage_failover_frozen_ && !shutting_down_)
      storage_failover_cv_.Wait();
    if (shutting_down_) return Status::Aborted("shutdown during WAL seal");
    if (!status.ok() && epoch == storage_failover_epoch_) return status;
    if (!bg_error_.ok()) return bg_error_;
  } else if (!epoch || context.log || context.logfile) {
    return Status::IOError("cannot seal old writer WAL");
  }
  uint64_t sealed_successor_wal = 0;
  uint64_t sealed_for_shard_epoch = 0;
  {
    MutexLock admission(&context.admission_mu);
    context.flush_after_publication = false;
    context.sealed_for_generation = context.prepared_successor->generation;
    sealed_successor_wal = context.prepared_successor->first_wal_number;
    sealed_for_shard_epoch = context.prepared_successor->shard->shard_epoch();
  }
  DiscardPreparedSlotLocked(context.prepared_slot);
  context.imms.push_back({
      .mem = context.mem,
      .max_sequence =
          context.last_visible_sequence.load(std::memory_order_acquire),
      .next_log_number = context.logfile_number,
      .sealed_for_shard_epoch = sealed_for_shard_epoch,
      .sealed_successor_wal = sealed_successor_wal,
  });
  context.has_imm.store(true, std::memory_order_release);
  context.mem = new MemTable(internal_comparator_);
  context.mem->Ref();
  InstallSuperVersionLocked(versions_->current());
  MaybeScheduleCompaction();
  return Status::OK();
}

// #define SHOW_DELAY

// REQUIRES: mutex_ is held
// REQUIRES: this thread is currently at the front of the writer queue
Status DBImpl::MakeRoomForWrite(WriterContext& context, bool force) {
// #define MAKE_ROOM_TIME
#ifdef MAKE_ROOM_TIME
  auto makeroom_start_time = std::chrono::high_resolution_clock::now();
#endif

  mutex_.AssertHeld();
  bool allow_delay = !force;
  Status s;
  while (true) {
    if (shutting_down_.load(std::memory_order_acquire)) {
      return Status::IOError("DB is shutting down");
    }
    if (GSL_UNLIKELY(
            storage_failover_frozen_.load(std::memory_order_relaxed))) {
      NoteFgInsertBlocked("makeroom", "wait_frozen_enter_makeroom",
                          static_cast<int>(type));
      storage_failover_cv_.Wait();
      if (g_fa_first_unfreeze_write.exchange(false,
                                             std::memory_order_relaxed)) {
        thread_safe_print::FaTs("first_write_after_unfreeze", " via=makeroom",
                                " type=", static_cast<int>(type));
      }
      continue;
    }
    if (g_fa_makeroom_l0.exchange(false, std::memory_order_relaxed)) {
      const int makeroom_l0 = versions_->NumLevelFiles(0);
      thread_safe_print::FaTs(
          "makeroom_post_unfreeze", " l0=", makeroom_l0,
          " stop=", makeroom_l0 >= config::kL0StopWritesTrigger ? 1 : 0,
          " type=", static_cast<int>(type));
    }
    if (!bg_error_.ok()) {
      // Yield previous error
      s = bg_error_;
      break;
    }
    if (!storage_failover_frozen_.load(std::memory_order_relaxed) &&
        (context.logfile == nullptr || context.log == nullptr)) {
      uint64_t new_log_number = versions_->NewFileNumber();
      if (!new_log_number) {
        if (wait_main_.waiting.load(std::memory_order_relaxed)) continue;
        return bg_error_;
      }
      WritableFile* lfile = nullptr;
      const int wal_slot = options_.which_copy;
      const uint64_t wal_epoch =
          storage_failover_epoch_.load(std::memory_order_relaxed);
      const bool log_wal = g_fa_wal.exchange(false, std::memory_order_relaxed);
      if (log_wal) {
        thread_safe_print::FaTs("recreate_wal_start", " slot=", wal_slot);
      }
      mutex_.Unlock();
      s = spdk_env_->NewWritableFileWithEasyFileName(
          LogFileNameEasy(dbname_, new_log_number), &lfile,
          config::kInitWalFileSizeMb);
      mutex_.Lock();
      if (log_wal) {
        thread_safe_print::FaTs("recreate_wal_done", " ok=", s.ok() ? 1 : 0,
                                " slot=", wal_slot);
      }
      if (!WalStorageContextIsCurrentLocked(wal_epoch, wal_slot)) {
        versions_->MarkFileNumberUsed(new_log_number);
        lfile = nullptr;
        continue;
      }
      if (!s.ok() || lfile == nullptr) {
        versions_->ReuseFileNumber(new_log_number);
        mutex_.Unlock();
        env_posix_->SleepForMicroseconds(1000);
        mutex_.Lock();
        continue;
      }
      if (!WalFileMatchesSlot(lfile->GetBlobMeta()->GetWhichCopy(), wal_slot)) {
        versions_->MarkFileNumberUsed(new_log_number);
        lfile = nullptr;
        s = Status::IOError(
            "recreated WAL belongs to a different storage slot");
        RecordBackgroundError(s);
        break;
      }
      lfile->GetBlobMeta()->SetWhichClient(options_.which_client);
      context.logfile = lfile;
      context.logfile_number = new_log_number;
      context.log = new log::Writer(lfile);
      thread_safe_print::ThreadSafePrintLine(
          "storage_failover recreate wal slot=", wal_slot,
          " log_number=", new_log_number);
      continue;
    }
    MaybeClearHaL0DrainLocked();
    if (GSL_LIKELY(!not_compact_mode) && allow_delay &&
        !ha_l0_compaction_drain_.load(std::memory_order_acquire)) {
      const int l0_delay_us = L0WriteDelayMicros(versions_->NumLevelRuns(0));
      if (l0_delay_us > 0) {
        if (enable_compaction_trace_) {
          elsm_l0_slowdown_count_.fetch_add(1, std::memory_order_relaxed);
        }
        mutex_.Unlock();
        env_posix_->SleepForMicroseconds(l0_delay_us);
        allow_delay = false;
        mutex_.Lock();
        continue;
      }
    }
    if (!force &&
        (context.mem->ApproximateMemoryUsage() <= options_.write_buffer_size)) {
      MaybeStartMemtablePreallocLocked(&context);
      if (!bg_error_.ok()) s = bg_error_;
      break;
    } else if (context.imms.size() >= max_imm_tables_) {
      if (g_fa_imm_wait.exchange(false, std::memory_order_relaxed)) {
        thread_safe_print::FaTs("imm_wait_enter",
                                " type=", static_cast<int>(type));
      }
      MaybeScheduleCompaction();
      Log(options_.info_log, "Current memtable full; waiting...\n");
#ifdef SHOW_DELAY
      thread_safe_print::ThreadSafePrintLine("d 2");
#endif
      if (enable_compaction_trace_) {
        elsm_imm_wait_count_.fetch_add(1, std::memory_order_relaxed);
        const auto wait_start = std::chrono::steady_clock::now();
        background_work_finished_signal_.Wait();
        elsm_imm_wait_micros_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - wait_start)
                    .count()),
            std::memory_order_relaxed);
      } else {
        background_work_finished_signal_.Wait();
      }
    } else {
      const int wal_slot = options_.which_copy;
      const uint64_t wal_epoch =
          storage_failover_epoch_.load(std::memory_order_acquire);
      assert(context.log != nullptr && context.logfile != nullptr);
      if (!WalFileMatchesSlot(context.logfile->GetBlobMeta()->GetWhichCopy(),
                              wal_slot)) {
        s = Status::IOError("outgoing WAL belongs to a different storage slot");
        RecordBackgroundError(s);
        break;
      }

      PreparedMemTableSlot next;
      if (context.prepared_slot.log_number > context.logfile_number &&
          context.prepared_slot.Matches(
              wal_slot, wal_epoch, storage_freeze_transition_id_,
              context.generation, options_.which_client)) {
        next = std::exchange(context.prepared_slot, {});
        s = Status::OK();
      } else {
        DiscardPreparedSlotLocked(context.prepared_slot);
        next.log_number = versions_->NewFileNumber();
        if (next.log_number == 0) {
          if (wait_main_.waiting.load(std::memory_order_relaxed)) continue;
          s = bg_error_.ok() ? Status::IOError("could not allocate WAL number")
                             : bg_error_;
          break;
        }
        if (!WalStorageContextIsCurrentLocked(wal_epoch, wal_slot)) {
          versions_->MarkFileNumberUsed(next.log_number);
          continue;
        }
        mutex_.Unlock();
        s = spdk_env_->NewWritableFileWithEasyFileName(
            LogFileNameEasy(dbname_, next.log_number), &next.logfile,
            config::kInitWalFileSizeMb, true);
        mutex_.Lock();
        if (!WalStorageContextIsCurrentLocked(wal_epoch, wal_slot)) {
          versions_->MarkFileNumberUsed(next.log_number);
          continue;
        }
        if (!s.ok() || next.logfile == nullptr) {
          versions_->ReuseFileNumber(next.log_number);
          mutex_.Unlock();
          env_posix_->SleepForMicroseconds(1000);
          mutex_.Lock();
          continue;
        }
        if (!WalFileMatchesSlot(next.logfile->GetBlobMeta()->GetWhichCopy(),
                                wal_slot)) {
          versions_->MarkFileNumberUsed(next.log_number);
          s = Status::IOError(
              "replacement WAL belongs to a different storage slot");
          RecordBackgroundError(s);
          break;
        }
        next.logfile->GetBlobMeta()->SetWhichClient(options_.which_client);
        next.log = new log::Writer(next.logfile);
        next.mem = new MemTable(internal_comparator_);
        next.mem->Ref();
        // The preallocation may have finished during synchronous WAL creation.
        // Its number predates the replacement just allocated.
        DiscardPreparedSlotLocked(context.prepared_slot);
      }

      context.RotateMemTable(next, wal_epoch, wal_slot);
#ifdef REPLICA_MEM
      if (replica_sender_started_)
        BindReplicaMemTable(context.mem, context.generation,
                            context.logfile_number);
#endif
      ++pending_wal_closes_;
      InstallSuperVersionLocked(versions_->current());
      force = false;
      MaybeScheduleCompaction();
      MaybeStartMemtablePreallocLocked(&context);
    }
  }

#ifdef MAKE_ROOM_TIME
  auto makeroom_end_time = std::chrono::high_resolution_clock::now();
  auto makeroom_time = std::chrono::duration_cast<std::chrono::microseconds>(
                           makeroom_end_time - makeroom_start_time)
                           .count();
  if (makeroom_time > 500) {
    thread_safe_print::ThreadSafePrintLineToAllert("makeroom time:",
                                                   makeroom_time);
  }
#endif

  return s;
}
Status DBImpl::FlushForClose(uint64_t* last_sequence) {
  Status status = WaitUntilReshardingFlushSettled();
  if (!status.ok()) return status;
  status = Write(WriteOptions(), nullptr);
  if (!status.ok()) return status;
  const auto current = CurrentWriterContext();
  MutexLock lock(&mutex_);
  status = current->WaitForFlush(background_work_finished_signal_, bg_error_,
                                 shutting_down_);
  if (!status.ok()) return status;
  *last_sequence =
      current->last_visible_sequence.load(std::memory_order_acquire);
  return Status::OK();
}

#ifdef REPLICA_MEM
void DBImpl::StartReplicaSender() {
  if (replica_sender_started_) {
    return;
  }
  if (!config::MemtableReplicaEnabled(options_.client_cnt)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "memtable replica disabled: compute_nodes=", options_.client_cnt + 1);
    return;
  }
  const auto executors = SnapshotExecutorPeers();
  if (executors->empty()) return;
  if (executors->size() < 2) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "REPLICA_MEM skipped: fewer than two compute executors",
        executors->size());
    return;
  }
  BindReplicaMemTable(writer_context_->mem, writer_context_->generation,
                      writer_context_->logfile_number);
  replica_sender_exit_ = false;
  replica_sender_started_ = true;
  replica_sender_thread_ = std::thread([this] { ReplicaSenderLoop(); });
}

void DBImpl::StopReplicaSender() {
  if (!replica_sender_started_) {
    return;
  }
  {
    std::lock_guard<std::mutex> lg(replica_send_mu_);
    replica_sender_exit_ = true;
  }
  replica_send_cv_.notify_all();
  if (replica_sender_thread_.joinable()) {
    replica_sender_thread_.join();
  }
  replica_sender_started_ = false;
}

void DBImpl::DrainReplicaPendingLocked(
    std::vector<std::tuple<std::vector<std::string>, uint64_t, uint64_t,
                           std::shared_ptr<const ReplicaMemBinding>, uint64_t>>*
        out) {
  const int max_rpcs = my_config::g_xz_config.GetReplicaMemMaxInflightRpcs();
  const uint64_t max_bytes =
      my_config::g_xz_config.GetReplicaMemMaxInflightBytes();
  while (!replica_pending_.empty()) {
    const auto binding = replica_pending_.front().binding;
    const int fanout =
        binding == nullptr ? 0 : static_cast<int>(binding->targets.size());
    if (fanout == 0) {
      if (binding != nullptr && binding->pending_batches > 0) {
        --binding->pending_batches;
      }
      replica_pending_.pop_front();
      continue;
    }
    if (fanout > max_rpcs || replica_inflight_ + fanout > max_rpcs) break;
    const uint64_t seq = replica_pending_.front().mem_seq;
    const uint64_t node = replica_pending_.front().which_node;
    std::vector<std::string> batches;
    uint64_t batch_bytes = 0;
    if (replica_inflight_bytes_ >= max_bytes) break;
    const uint64_t flight_byte_limit = std::min(
        max_bytes / static_cast<uint64_t>(fanout),
        (max_bytes - replica_inflight_bytes_) / static_cast<uint64_t>(fanout));
    while (!replica_pending_.empty() &&
           replica_pending_.front().mem_seq == seq &&
           replica_pending_.front().which_node == node &&
           replica_pending_.front().binding == binding) {
      const uint64_t next_bytes = replica_pending_.front().data.size();
      if (next_bytes > flight_byte_limit - batch_bytes) break;
      batch_bytes += next_bytes;
      batches.push_back(std::move(replica_pending_.front().data));
      replica_pending_.pop_front();
    }
    if (batches.empty()) break;
    const uint64_t inflight_bytes = batch_bytes * static_cast<uint64_t>(fanout);
    replica_inflight_ += fanout;
    replica_inflight_bytes_ += inflight_bytes;
    out->emplace_back(std::move(batches), seq, node, binding, inflight_bytes);
  }
}

void DBImpl::ReplicaSenderLoop() {
  for (;;) {
    std::vector<std::tuple<std::vector<std::string>, uint64_t, uint64_t,
                           std::shared_ptr<const ReplicaMemBinding>, uint64_t>>
        fires;
    {
      std::unique_lock<std::mutex> lk(replica_send_mu_);
      replica_send_cv_.wait(lk, [&] {
        if (replica_sender_exit_ && replica_inflight_ == 0) return true;
        if (!replica_pending_.empty()) {
          const auto& binding = replica_pending_.front().binding;
          const int fanout = binding == nullptr
                                 ? 0
                                 : static_cast<int>(binding->targets.size());
          const uint64_t byte_cost =
              static_cast<uint64_t>(replica_pending_.front().data.size()) *
              static_cast<uint64_t>(fanout);
          return fanout == 0 ||
                 (replica_inflight_ + fanout <=
                      my_config::g_xz_config.GetReplicaMemMaxInflightRpcs() &&
                  replica_inflight_bytes_ <=
                      my_config::g_xz_config.GetReplicaMemMaxInflightBytes() &&
                  byte_cost <=
                      my_config::g_xz_config.GetReplicaMemMaxInflightBytes() -
                          replica_inflight_bytes_);
        }
        return false;
      });
      if (replica_sender_exit_ && replica_inflight_ == 0) {
        replica_pending_.clear();
        break;
      }
      if (!replica_pending_.empty() &&
          replica_pending_.size() < static_cast<size_t>(kReplicaCoalesceMin) &&
          !replica_sender_exit_) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::microseconds(kReplicaCoalesceUs);
        replica_send_cv_.wait_until(lk, deadline, [&] {
          return replica_pending_.size() >=
                     static_cast<size_t>(kReplicaCoalesceMin) ||
                 replica_sender_exit_;
        });
      }
      DrainReplicaPendingLocked(&fires);
      replica_send_cv_.notify_all();
    }
    for (auto& fire : fires) {
      FireReplicaFlight(std::move(std::get<0>(fire)), std::get<1>(fire),
                        std::get<2>(fire), std::move(std::get<3>(fire)),
                        std::get<4>(fire));
    }
  }
}

std::shared_ptr<const DBImpl::ReplicaMemBinding> DBImpl::BindReplicaMemTable(
    MemTable* mem, uint64_t generation, uint64_t wal) {
  const uint64_t mem_seq = mem->ReplicaSeqForWrite();
  auto binding = std::make_shared<ReplicaMemBinding>();
  const auto identity = LocalProcessIdentity();
  binding->source_boot_inc = identity.boot_inc;
  binding->writer_generation = generation;
  binding->wal_file_number = wal;
  std::shared_ptr<const SlotOwners> owners;
  const auto executors = SnapshotExecutorPeers(&binding->config_epoch, &owners);
  const auto self =
      std::find_if(executors->begin(), executors->end(), [&](const auto& p) {
        return p.node_id == self_compute_id_.load(std::memory_order_relaxed);
      });
  if (self != executors->end()) {
    const int self_index = static_cast<int>(self - executors->begin());
    std::set<uint32_t> seen_receivers;
    for (const auto& owner : *owners) {
      const int slot = owner.slot;
      const int receiver = ReplicaPlacement::MemTableReceiverIndex(
          self_index, slot, static_cast<int>(executors->size()));
      if (receiver >= 0 && static_cast<size_t>(receiver) < executors->size()) {
        const auto& peer = (*executors)[static_cast<size_t>(receiver)];
        if (peer.client != nullptr &&
            seen_receivers.insert(peer.node_id).second) {
          binding->targets.push_back(ReplicaTarget{.node_id = peer.node_id,
                                                   .target_slot = slot,
                                                   .client = peer.client});
        }
      }
    }
  }
  std::lock_guard lock(replica_send_mu_);
  replica_mem_binding_refs_.Bind(mem_seq, binding);
  return binding;
}

void DBImpl::RetireReplicaMemBinding(uint64_t mem_seq) {
  std::lock_guard lock(replica_send_mu_);
  replica_mem_binding_refs_.Retire(mem_seq);
}

void DBImpl::WaitReplicaMemFlushed(uint64_t mem_seq, uint64_t flush_epoch) {
  if (!replica_sender_started_ || mem_seq == 0) return;
  std::unique_lock<std::mutex> lk(replica_send_mu_);
  const auto binding = replica_mem_binding_refs_.Find(mem_seq);
  if (binding == nullptr || binding->pending_batches == 0) return;
  replica_send_cv_.wait(lk, [&] {
    return binding->pending_batches == 0 || replica_sender_exit_ ||
           shutting_down_.load(std::memory_order_acquire) ||
           storage_failover_frozen_.load(std::memory_order_acquire) ||
           storage_failover_epoch_.load(std::memory_order_acquire) !=
               flush_epoch;
  });
}

void DBImpl::EnqueueReplicaBatch(std::string batch, uint64_t mem_seq,
                                 uint64_t which_node) {
  if (!replica_sender_started_) return;
  {
    std::lock_guard<std::mutex> lg(replica_send_mu_);
    auto binding = replica_mem_binding_refs_.Find(mem_seq);
    assert(binding != nullptr);
    ++binding->pending_batches;
    replica_pending_.push_back(ReplicaPendingBatch{
        .data = std::move(batch),
        .mem_seq = mem_seq,
        .which_node = which_node,
        .binding = std::move(binding),
    });
  }
  replica_send_cv_.notify_one();
}

void DBImpl::FireReplicaFlight(std::vector<std::string> batches,
                               uint64_t mem_seq, uint64_t which_node,
                               std::shared_ptr<const ReplicaMemBinding> binding,
                               uint64_t inflight_bytes) {
  const int fanout = static_cast<int>(binding->targets.size());
  if (fanout <= 0) {
    {
      std::lock_guard<std::mutex> lg(replica_send_mu_);
      if (binding != nullptr && binding->pending_batches >= batches.size()) {
        binding->pending_batches -= batches.size();
      }
    }
    replica_send_cv_.notify_all();
    return;
  }

  WriteRptArg arg;
  arg.set_which_node(which_node);
  arg.set_which_mem(mem_seq);
  arg.set_config_epoch(binding->config_epoch);
  arg.set_source_boot_inc(binding->source_boot_inc);
  arg.set_writer_generation(binding->writer_generation);
  arg.set_wal_file_number(binding->wal_file_number);
  const uint64_t batch_id =
      binding->next_batch_id.fetch_add(1, std::memory_order_relaxed);
  arg.set_batch_id(batch_id);
  arg.mutable_batches()->Reserve(static_cast<int>(batches.size()));
  const uint64_t batch_count = batches.size();
  for (auto& b : batches) {
    *arg.add_batches() = std::move(b);
  }

  auto* flight = new ReplicaFlight();
  flight->remaining = fanout;
  flight->db = this;
  flight->inflight_bytes = inflight_bytes;
  flight->rpc_fanout = fanout;
  flight->binding = binding;
  flight->batch_count = batch_count;

  const auto* targets = &binding->targets;
  std::vector<ReplicaTarget> repaired_targets;
  if (binding->config_epoch !=
      replica_config_epoch_.load(std::memory_order_acquire)) {
    repaired_targets = ReplicaTargets(compute_node_ids_[which_node], *binding);
    targets = &repaired_targets;
  }
  for (size_t skipped = targets->size(); skipped < binding->targets.size();
       ++skipped) {
    OnReplicaFlightDone(flight);
  }
  if (targets->empty()) return;
  for (const auto& peer : *targets) {
    if (peer.client == nullptr) {
      OnReplicaFlightDone(flight);
      continue;
    }
    XzGrpcAttemptOptions opts;
    arg.set_target_slot(peer.target_slot);
    peer.client->CallAsyncFireAndForget<WriteRptArg, WriteRptReply>(
        &XzxzServiceTest::Stub::PrepareAsyncWriteRpt, arg,
        &DBImpl::OnReplicaFlightDone, flight, opts);
  }
}

void DBImpl::OnReplicaFlightDone(void* arg) {
  auto* flight = static_cast<ReplicaFlight*>(arg);
  DBImpl* db = flight->db;
  bool last = false;
  {
    std::lock_guard<std::mutex> lg(db->replica_send_mu_);
    --db->replica_inflight_;
    db->replica_inflight_bytes_ -=
        flight->inflight_bytes / static_cast<uint64_t>(flight->rpc_fanout);
    last = --flight->remaining == 0;
    if (last && flight->binding != nullptr) {
      assert(flight->binding->pending_batches >= flight->batch_count);
      flight->binding->pending_batches -= flight->batch_count;
    }
    db->replica_send_cv_.notify_all();
  }
  if (last) {
    delete flight;
  }
}
#endif

}  // namespace leveldb
