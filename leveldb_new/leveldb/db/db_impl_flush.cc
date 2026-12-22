// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/builder.h"
#include "db/compaction_schedule.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_client.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "mytest/my_config.h"
#include "thread_pool.h"
#include "thread_safe_printx.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <gsl/assert>
#include <gsl/gsl>
#include <limits>
#include <memory>
#include <mutex>
#include <utility>

namespace leveldb {
using namespace db_impl_detail;

Status DBImpl::WriteLevel0TableAsync(MemTable* mem, VersionEdit* edit,
                                     uint64_t new_file_number) {
  const auto flush_body_start = enable_compaction_trace_
                                    ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
  const FlushNvmfIoGuard flush_io;
  FileMetaData meta;
  meta.number = new_file_number;
  Iterator* iter = mem->NewIterator();
  Status s = BuildTableWithSplitDataBlockPool(dbname_, spdk_env_, options_,
                                              table_cache_, iter, &meta);
  delete iter;

  if (s.ok() && meta.file_size > 0) {
    edit->AddFile(0, meta);
  }
  if (enable_compaction_trace_) {
    const uint64_t us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - flush_body_start)
            .count());
    elsm_flush_body_count_.fetch_add(1, std::memory_order_relaxed);
    elsm_flush_body_micros_.fetch_add(us, std::memory_order_relaxed);
    uint64_t prev = elsm_flush_body_max_micros_.load(std::memory_order_relaxed);
    while (us > prev && !elsm_flush_body_max_micros_.compare_exchange_weak(
                            prev, us, std::memory_order_relaxed)) {
    }
  }
  return s;
}

Status DBImpl::WriteLevel0Table(MemTable* mem, VersionEdit* edit,
                                bool build_l0_bloom) {
  mutex_.AssertHeld();
  FileMetaData meta;
  meta.number = versions_->NewFileNumber(true);
  if (!meta.number)
    return bg_error_.ok() ? Status::UnavailableView("WAIT_MAIN") : bg_error_;

  if (type == kMain) {
    pending_outputs_.insert(meta.number);
  }

  Iterator* iter = mem->NewIterator();

  Status s;
  {
    mutex_.Unlock();
    const FlushNvmfIoGuard flush_io;
    s = BuildTableWithSplitDataBlockPool(dbname_, spdk_env_, options_,
                                         table_cache_, iter, &meta);
    if (build_l0_bloom && s.ok() && meta.file_size > 0) {
      meta.bloom_for_L0 = mem->BuildL0BloomHolder();
    }
    mutex_.Lock();
  }

  delete iter;

  if (type == kMain) {
    pending_outputs_.erase(meta.number);
    if (!s.ok() || meta.file_size == 0) NoteAbandonedSstLocked(meta.number);
  }

  if (GSL_LIKELY(s.ok() && meta.file_size > 0)) {
    edit->AddFile(0, meta);
  }

  return s;
}

bool DBImpl::MatchesFlushIdentityLocked(
    const CompactMemTableCallbackArg& cb) const {
  return cb.should_handle && cb.context && cb.origin_imm &&
         cb.flush_token != 0 &&
         cb.context->flush_tokens.running == cb.flush_token &&
         cb.context->FrontImm() == cb.origin_imm &&
         cb.origin_imm->ReplicaSeq() == cb.mem_seq;
}

void DBImpl::RetireCompactMemTableIfNeeded(CompactMemTableCallbackArg* cb) {
  mutex_.AssertHeld();
  const bool matches = MatchesFlushIdentityLocked(*cb) &&
                       cb->flush_epoch == storage_failover_epoch_.load(
                                              std::memory_order_relaxed);
  const bool install =
      matches && !storage_failover_frozen_.load(std::memory_order_relaxed);
  if (install) {
#ifdef REPLICA_MEM
    RetireReplicaMemBinding(cb->mem_seq);
#endif
    cb->context->RetireFrontImm();
    InstallSuperVersionLocked(versions_->current());
  }
  if (matches) {
    FinishRunningFlushTokenLocked(cb->context->flush_tokens, cb->flush_token,
                                  &cb->context->flushing);
    background_work_finished_signal_.SignalAll();
  }
  if (cb->should_handle && cb->pending_output > 0) {
    pending_outputs_.erase(cb->pending_output);
    if (!cb->has_output) NoteAbandonedSstLocked(cb->pending_output);
  }
  ReleaseCompactMemTableWorkerRef(cb);
  if (install) MaybeScheduleCompaction();
}

void DBImpl::ReleaseCompactMemTableWorkerRef(CompactMemTableCallbackArg* cb) {
  mutex_.AssertHeld();
  if (cb->worker_ref) {
    assert(cb->origin_imm != nullptr);
    cb->origin_imm->Unref();
    cb->worker_ref = false;
  }
}

void DBImpl::RequestObsoleteFilesCleanup() {
  {
    std::lock_guard<std::mutex> lk(obsolete_files_mu_);
    obsolete_files_requested_ = true;
  }
  obsolete_files_cv_.notify_one();
}

void DBImpl::NoteLocalFlushInstall(const VersionEdit& edit) {
  mutex_.AssertHeld();
  for (const auto& [level, file] : edit.new_files_) {
    if (level != 0) continue;
    for (const auto& context : writer_resources_) {
      if (context && context->awaiting_flush_file == file.number) {
        context->awaiting_flush_file = 0;
        background_work_finished_signal_.SignalAll();
      }
    }
  }
}

void DBImpl::WriterContext::RetireFrontImm() {
  assert(HasImm());
  assert(imms.front().old_logfile == nullptr &&
         imms.front().old_log == nullptr);
  imms.front().mem->Unref();
  imms.pop_front();
  has_imm.store(HasImm(), std::memory_order_release);
}

Status DBImpl::ImmFlushEntry::CloseOldWal(bool live) const {
  delete old_log;
  // Like the active WAL at failover, a dead SPDK wrapper must be abandoned.
  if (!old_logfile || !live) return Status::OK();
  Status status = old_logfile->Close();
  delete old_logfile;
  return status;
}

Status DBImpl::CloseRotatedWal(const ImmFlushEntry& entry) {
  if (!entry.old_logfile) return entry.CloseOldWal(false);

  mutex_.Lock();
  const bool close =
      WalStorageContextIsCurrentLocked(entry.wal_epoch, entry.wal_slot);
  mutex_.Unlock();
  Status status = entry.CloseOldWal(close);
  MutexLock lock(&mutex_);
  assert(entry.wal_owner && entry.wal_owner->pending_wal_closes > 0);
  assert(pending_wal_closes_ > 0);
  --entry.wal_owner->pending_wal_closes;
  --pending_wal_closes_;
  if (close &&
      WalStorageContextIsCurrentLocked(entry.wal_epoch, entry.wal_slot)) {
    NoteObsoleteWalLocked(entry.old_logfile_number, options_.which_client);
    if (!status.ok()) RecordBackgroundError(status);
  }
  background_work_finished_signal_.SignalAll();
  return status;
}

void DBImpl::AbandonLocalFlushLocked(LazyAppendLogArg* arg) {
  auto* cb = arg->compact_mem_table_callback_arg;
  assert(cb->should_handle);
  FailFlushLocked(cb);
  pending_outputs_.erase(cb->pending_output);
  NoteAbandonedSstLocked(cb->pending_output);
  delete cb;
  delete arg->edit;
  delete arg;
}

void DBImpl::QueueLocalFlushLocked(LazyAppendLogArg* arg) {
  const auto* cb = arg->compact_mem_table_callback_arg;
  if (!bg_error_.ok() || shutting_down_) {
    AbandonLocalFlushLocked(arg);
  } else if (!flush_order_barriers_.empty() &&
             ShouldDeferFlushInstallLocked(versions_->self_node_id_.load(),
                                           cb->context->generation)) {
    deferred_local_flushes_.push_back(arg);
  } else {
    EnqueuePendingEdit(arg);
  }
}

void DBImpl::DrainDeferredLocalFlushesLocked(
    std::optional<uint64_t> cancelled) {
  std::erase_if(
      deferred_local_flushes_,
      [&](LazyAppendLogArg* arg) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
        const auto* cb = arg->compact_mem_table_callback_arg;
        if (!bg_error_.ok() || shutting_down_ || storage_failover_frozen_ ||
            cb->flush_epoch != storage_failover_epoch_ ||
            !MatchesFlushIdentityLocked(*cb) ||
            cancelled == cb->context->generation) {
          AbandonLocalFlushLocked(arg);
          return true;
        }
        if (ShouldDeferFlushInstallLocked(versions_->self_node_id_.load(),
                                          cb->context->generation))
          return false;
        EnqueuePendingEdit(arg);
        return true;
      });
}

DBImpl::BackgroundFlush::~BackgroundFlush() {
  MutexLock lock(&owner->mutex_);
  if (entry.mem) entry.mem->Unref();
  --owner->in_flight_imm_flushes_;
  owner->background_work_finished_signal_.SignalAll();
}

bool DBImpl::BackgroundFlush::CurrentLocked() const {
  return context->flush_tokens.running == flush_token &&
         context->FrontImm() == entry.mem &&
         entry.mem->ReplicaSeq() == mem_seq &&
         !owner->storage_failover_frozen_ &&
         flush_epoch == owner->storage_failover_epoch_;
}

void DBImpl::BackgroundFlush::SendReport() {
  std::unique_ptr<BackgroundFlush> self(this);
  {
    MutexLock lock(&owner->mutex_);
    if (!CurrentLocked() || owner->shutting_down_ || !owner->bg_error_.ok() ||
        authority_epoch != owner->authority_epoch_) {
      FinishReportLocked(
          Status::Aborted("flush invalidated before ReportFlush"));
      return;
    }
  }
  self.release();
  owner->grpc_to_db_manager_node
      ->CallAsyncCallback<ReportFlushArg, ReportFlushReply>(
          &XzxzServiceTest::Stub::PrepareAsyncReportFlush, report,
          [this](const grpc::Status& status, const ReportFlushReply& reply) {
            delivered = status.ok();
            reply_status = delivered ? reply.status() : status.error_message();
            owner->env_posix_->Schedule(&BackgroundFlush::HandleReply, this);
          },
          {std::chrono::system_clock::now() + kXzGrpcDefaultTimeout});
}

void DBImpl::BackgroundFlush::HandleReply(void* arg) {
  std::unique_ptr<BackgroundFlush> self(static_cast<BackgroundFlush*>(arg));
  if (self->delivered && self->reply_status == kFlushBarrierRetry) {
    self.release()->SendReport();
    return;
  }
  MutexLock lock(&self->owner->mutex_);
  const auto outcome = ClassifyMainReply(self->delivered, self->reply_status);
  if (outcome == MainReply::kWaitMain)
    self->owner->EnterWaitMainLocked(self->authority_epoch);
  if (outcome != MainReply::kAccepted) {
    self->FinishReportLocked(Status::IOError(self->reply_status));
    return;
  }
  if (!self->owner->wait_main_.waiting) self->owner->ApplyAndLogPendingEdit();
  if (self->CurrentLocked() && self->owner->bg_error_.ok() &&
      !self->owner->shutting_down_ &&
      self->context->awaiting_flush_file == self->new_file_number) {
    auto* pending = self.get();
    self->owner->ParkDeferredDbWaiterLocked(
        {.poll_locked = [pending]() EXCLUSIVE_LOCKS_REQUIRED(
                            pending->owner->mutex_) -> std::optional<Status> {
           if (!pending->CurrentLocked())
             return Status::Aborted("flush invalidated");
           if (pending->context->awaiting_flush_file ==
               pending->new_file_number)
             return std::nullopt;
           return Status::OK();
         },
         .complete =
             [pending](const Status& status) {
               std::unique_ptr<BackgroundFlush> done(pending);
               MutexLock lock(&pending->owner->mutex_);
               pending->FinishReportLocked(status);
             }});
    self.release();
    return;
  }
  self->FinishReportLocked(Status::OK());
}

void DBImpl::BackgroundFlush::FinishReportLocked(Status status) {
  const bool resolved = owner->wait_main_.FinishFlush(
      new_file_number, mem_seq, context->generation, light,
      owner->pending_outputs_);
  if (resolved && CurrentLocked()) {
    if (status.ok() && context->awaiting_flush_file == new_file_number)
      status = Status::IOError("local flush installation interrupted");
    if (!status.ok()) {
      owner->RecordBackgroundError(status);
    } else {
      if (!light.new_files_.empty()) {
        owner->versions_->AttachL0BloomIfMissing(
            new_file_number, light.new_files_.front().second.bloom_for_L0);
      }
#ifdef REPLICA_MEM
      owner->RetireReplicaMemBinding(mem_seq);
#endif
      context->RetireFrontImm();
      owner->NoteConsumedFlushLocked(mem_seq);
      owner->InstallSuperVersionLocked(owner->versions_->current());
    }
  }
  owner->FinishRunningFlushTokenLocked(context->flush_tokens, flush_token,
                                       &context->flushing);
  owner->MaybeScheduleCompaction();
}

void DBImpl::CompactMemTableWithWorkerThread(WriterContext& context,
                                             uint64_t flush_token) {
  assert(type == kMain || type == kClient);
  mutex_.AssertHeld();

  assert(context.HasImm());
  assert(flush_token != 0 && context.flush_tokens.running == flush_token);
  auto context_ref = writer_resources_[0].get() == &context
                         ? writer_resources_[0]
                         : writer_resources_[1];
  assert(context_ref.get() == &context);
  const uint64_t flush_epoch =
      storage_failover_epoch_.load(std::memory_order_relaxed);
  ++in_flight_imm_flushes_;
  const uint64_t new_file_number = versions_->NewFileNumber();
  // Number allocation may release mutex_ for a lease refill.
  if (new_file_number == 0 || !bg_error_.ok() ||
      shutting_down_.load(std::memory_order_acquire) ||
      context.flush_tokens.running != flush_token ||
      storage_failover_frozen_.load(std::memory_order_acquire) ||
      storage_failover_epoch_.load(std::memory_order_acquire) != flush_epoch) {
    --in_flight_imm_flushes_;
    FinishRunningFlushTokenLocked(context.flush_tokens, flush_token,
                                  &context.flushing);
    background_work_finished_signal_.SignalAll();
    return;
  }

  auto& front = context.imms.front();
  ImmFlushEntry entry = front;
  front.old_log = nullptr;
  front.old_logfile = nullptr;
  entry.mem->Ref();
  const uint64_t flush_mem_seq = entry.mem->ReplicaSeq();
  uint64_t replica_epoch = 0;
#ifdef REPLICA_MEM
  {
    std::lock_guard<std::mutex> lock(replica_send_mu_);
    const auto binding = replica_mem_binding_refs_.Find(flush_mem_seq);
    if (binding != nullptr) replica_epoch = binding->config_epoch;
  }
#endif
  pending_outputs_.insert(new_file_number);

  thread_pool.PostWork(
      [](void* arg) {
        std::unique_ptr<BackgroundFlush> args(
            static_cast<BackgroundFlush*>(arg));
        auto& entry = args->entry;
        auto edit = std::make_unique<VersionEdit>();
        Status flush_status = args->owner->CloseRotatedWal(entry);
        if (flush_status.ok() &&
            (args->owner->storage_failover_frozen_.load(
                 std::memory_order_acquire) ||
             args->owner->storage_failover_epoch_.load(
                 std::memory_order_acquire) != args->flush_epoch)) {
          flush_status =
              Status::IOError("storage changed before memtable flush");
        }
        if (flush_status.ok()) {
          flush_status = args->owner->WriteLevel0TableAsync(
              entry.mem, edit.get(), args->new_file_number);
        }
#ifdef REPLICA_MEM
        if (flush_status.ok()) {
          args->owner->WaitReplicaMemFlushed(args->mem_seq, args->flush_epoch);
        }
#endif
        {
          MutexLock lock(&args->owner->mutex_);
          const bool current = args->CurrentLocked();
          if (!flush_status.ok() || !current) {
            if (args->owner->wait_main_.waiting) {
              if (flush_status.ok()) {
                args->light.new_files_ = std::move(edit->new_files_);
                args->owner->wait_main_.FinishFlush(
                    args->new_file_number, args->mem_seq,
                    args->context->generation, args->light,
                    args->owner->pending_outputs_);
              }
            } else {
              args->owner->pending_outputs_.erase(args->new_file_number);
              args->owner->NoteAbandonedSstLocked(args->new_file_number);
            }
            if (current) args->owner->RecordBackgroundError(flush_status);
            args->owner->FinishRunningFlushTokenLocked(
                args->context->flush_tokens, args->flush_token,
                &args->context->flushing);
            args->owner->MaybeScheduleCompaction();
            return;
          }
          if (!edit->new_files_.empty()) {
            auto& file = edit->new_files_.front().second;
            file.bloom_for_L0 = entry.mem->TakeOrGetL0BloomHolder();
          }
          if (args->owner->type == kMain) {
            edit->SetLogNumber(entry.next_log_number);
            auto* cb = new CompactMemTableCallbackArg{
                .context = std::move(args->context),
                .origin_imm = std::exchange(entry.mem, nullptr),
                .pending_output = args->new_file_number,
                .should_handle = true,
                .worker_ref = true,
                .has_output = !edit->new_files_.empty(),
                .sealed_for_shard_epoch = entry.sealed_for_shard_epoch,
                .successor_first_wal = entry.sealed_successor_wal,
                .mem_seq = args->mem_seq,
                .replica_config_epoch = args->replica_epoch,
                .flush_epoch = args->flush_epoch,
                .flush_token = args->flush_token};
            args->owner->QueueLocalFlushLocked(new LazyAppendLogArg{
                .edit = edit.release(),
                .compact_mem_table_callback_arg = cb,
                .max_installed_sequence = entry.max_sequence});
            args->owner->MaybeScheduleCompaction();
            return;
          }
          args->context->awaiting_flush_file =
              edit->new_files_.empty() ? 0 : args->new_file_number;
          args->authority_epoch = args->owner->authority_epoch_.load();
          if (args->mem_seq)
            args->report.set_acked_mem_seq(args->owner->acked_mem_seq_);
        }
        args->light.new_files_ = std::move(edit->new_files_);
        auto& report = args->report;
        VersionEditLightToPb(args->light, report.mutable_version_edit_light(),
                             true);
        report.set_which_client(args->owner->options_.which_client);
        report.set_source_boot_inc(
            args->owner->LocalProcessIdentity().boot_inc);
        report.set_writer_generation(args->context->generation);
        report.set_log_number(entry.next_log_number);
        report.set_sealed_for_shard_epoch(entry.sealed_for_shard_epoch);
        report.set_successor_first_wal(entry.sealed_successor_wal);
        report.set_which_mem_seq(args->mem_seq);
        report.set_max_installed_sequence(entry.max_sequence);
        report.set_replica_config_epoch(args->replica_epoch);
        report.set_flush_epoch(args->flush_epoch);
        args.release()->SendReport();
      },
      new BackgroundFlush{.owner = this,
                          .entry = entry,
                          .new_file_number = new_file_number,
                          .context = std::move(context_ref),
                          .flush_token = flush_token,
                          .mem_seq = flush_mem_seq,
                          .replica_epoch = replica_epoch,
                          .flush_epoch = flush_epoch});
}

void DBImpl::CompactRange(const Slice* begin, const Slice* end) {
  int max_level_with_files = 1;
  {
    MutexLock l(&mutex_);
    Version* base = versions_->current();
    for (int level = 1; level < config::kNumLevels; level++) {
      if (base->OverlapInLevel(level, begin, end)) {
        max_level_with_files = level;
      }
    }
  }
  TEST_CompactMemTable();
  for (int level = 0; level < max_level_with_files; level++) {
    TEST_CompactRange(level, begin, end);
  }
}

void DBImpl::TEST_CompactRange(int level, const Slice* begin,
                               const Slice* end) {
  assert(level >= 0);
  assert(level + 1 < config::kNumLevels);

  InternalKey begin_storage, end_storage;

  ManualCompaction manual;
  manual.level = level;
  manual.done = false;
  if (begin == nullptr) {
    manual.begin = nullptr;
  } else {
    begin_storage = InternalKey(*begin, kMaxSequenceNumber, kValueTypeForSeek);
    manual.begin = &begin_storage;
  }
  if (end == nullptr) {
    manual.end = nullptr;
  } else {
    end_storage = InternalKey(*end, 0, static_cast<ValueType>(0));
    manual.end = &end_storage;
  }

  MutexLock l(&mutex_);
  while (!manual.done && bg_error_.ok()) {
    if (manual_compaction_ == nullptr) {  // Idle
      manual_compaction_ = &manual;
      MaybeScheduleCompaction();
    } else {  // Running either my compaction or another compaction.
      background_work_finished_signal_.Wait();
    }
  }
  if (manual_compaction_ == &manual) {
    // Cancel my manual compaction since we aborted early for some reason.
    manual_compaction_ = nullptr;
  }
}

Status DBImpl::TEST_CompactMemTable() {
  // nullptr batch means just wait for earlier writes to be done
  Status s = Write(WriteOptions(), nullptr);
  if (s.ok()) {
    const auto current = CurrentWriterContext();
    MutexLock l(&mutex_);
    while (current->HasImm() && bg_error_.ok()) {
      background_work_finished_signal_.Wait();
    }
    if (!bg_error_.ok()) s = bg_error_;
  }
  return s;
}
bool DBImpl::HasPendingEdit() const {
  return pending_edit_count_.load(std::memory_order_acquire) > 0;
}

uint64_t DBImpl::AllocateFlushTokenLocked() {
  mutex_.AssertHeld();
  if (next_flush_token_ == 0) {
    return 0;
  }
  const uint64_t token = next_flush_token_;
  next_flush_token_ =
      token == std::numeric_limits<uint64_t>::max() ? 0 : token + 1;
  return token;
}

bool DBImpl::FinishRunningFlushTokenLocked(FlushTokenState& tokens,
                                           uint64_t token,
                                           std::atomic<bool>* flushing) {
  mutex_.AssertHeld();
  if (!tokens.Finish(token)) {
    return false;
  }
  if (flushing != nullptr) {
    flushing->store(false, std::memory_order_release);
  }
  FinishAdmittedBgWork(BgWorkKind::kFlush);
  return true;
}

bool DBImpl::CancelQueuedFlushTokenLocked(FlushTokenState& tokens,
                                          uint64_t token) {
  mutex_.AssertHeld();
  if (!tokens.CancelQueued(token)) {
    return false;
  }
  AdmissionNoteCancelled(&bg_admission_, BgWorkKind::kFlush);
  if (background_compaction_scheduled_cnt_ > 0) {
    background_compaction_scheduled_cnt_--;
  }
  return true;
}

int DBImpl::FlushCapacityLocked() {
  mutex_.AssertHeld();
  int capacity = 0;
  for (const auto& resource : writer_resources_) {
    if (resource != nullptr &&
        (resource->HasImm() || resource->flush_tokens.queued != 0 ||
         resource->flush_tokens.running != 0)) {
      ++capacity;
    }
  }
  return std::max(1, std::min(2, capacity));
}

void DBImpl::NoteConsumedFlushLocked(uint64_t mem_seq) {
  if (mem_seq <= acked_mem_seq_) return;
  consumed_flushes_.insert(mem_seq);
  uint64_t limit = *consumed_flushes_.rbegin();
  for (const auto& writer : writer_resources_) {
    if (writer == nullptr) continue;
    writer->ForEachMemTableNewestFirst([&](const MemTable* mem) {
      const uint64_t pending = mem->ReplicaSeq();
      if (pending != 0 && pending <= limit) limit = pending - 1;
    });
  }
  const auto end = consumed_flushes_.upper_bound(limit);
  if (end != consumed_flushes_.begin()) {
    acked_mem_seq_ = *std::prev(end);
    consumed_flushes_.erase(consumed_flushes_.begin(), end);
  }
}

void DBImpl::InvalidateFlushTokensLocked() {
  mutex_.AssertHeld();
  for (auto it = bg_admitted_kinds_.begin(); it != bg_admitted_kinds_.end();) {
    if (it->kind != BgWorkKind::kFlush) {
      ++it;
      continue;
    }
    if (it->flush_context != nullptr) {
      CancelQueuedFlushTokenLocked(it->flush_context->flush_tokens,
                                   it->flush_token);
    }
    it = bg_admitted_kinds_.erase(it);
  }
  for (const auto& resource : writer_resources_) {
    if (resource == nullptr) {
      continue;
    }
    const uint64_t running = resource->flush_tokens.running;
    if (running != 0) {
      FinishRunningFlushTokenLocked(resource->flush_tokens, running,
                                    &resource->flushing);
    }
    const uint64_t queued = resource->flush_tokens.queued;
    if (queued != 0) {
      CancelQueuedFlushTokenLocked(resource->flush_tokens, queued);
    }
    resource->flush_tokens.Invalidate();
    resource->flushing.store(false, std::memory_order_release);
  }
  DrainDeferredLocalFlushesLocked();
}

void DBImpl::MaybeClearHaL0DrainLocked() {
  mutex_.AssertHeld();
  if (!ha_l0_compaction_drain_.load(std::memory_order_acquire)) return;
  const int l0 = versions_->NumLevelFiles(0);
  if (l0 >= config::L0CompactionTrigger()) return;
  ha_l0_compaction_drain_.store(false, std::memory_order_release);
  thread_safe_print::FaTs("l0_drain_cleared", " l0=", l0,
                          " type=", static_cast<int>(type));
  spdk_env::DumpFaCqErrSummary("l0_drain_cleared");
}

void DBImpl::DeferReshardingFlush(
    WaitReArrangeSyncReply* reply, XzGrpcDeferredCompletion completion,
    std::chrono::system_clock::time_point deadline) {
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion),
      [reply](const Status& status) { reply->set_status(status.Encode()); });
  Status status;
  {
    MutexLock lock(&mutex_);
    std::shared_ptr<WriterContext> old;
    {
      MutexLock view(&writer_admission_view_mu_);
      old = writer_admission_view_.back();
    }
    auto poll = [this, old]()
                    EXCLUSIVE_LOCKS_REQUIRED(mutex_) -> std::optional<Status> {
      if (!bg_error_.ok()) return bg_error_;
      if (shutting_down_ ||
          storage_failover_frozen_.load(std::memory_order_acquire)) {
        return Status::Aborted("resharding flush interrupted");
      }
      if (old && (!old->sealed_for_generation || !old->FlushDrained() ||
                  old->flushing.load() || old->awaiting_flush_file)) {
        return std::nullopt;
      }
      return Status::OK();
    };
    auto ready = poll();
    if (!ready) {
      ParkDeferredDbWaiterLocked(
          {.poll_locked = std::move(poll),
           .complete = [finish](const Status& s) { finish->Complete(s); },
           .deadline = ToDeferredDeadline(deadline)});
      return;
    }
    status = std::move(*ready);
  }
  finish->Complete(status);
}

void DBImpl::MaybeScheduleCompaction() {
  mutex_.AssertHeld();
  assert(manual_compaction_ == nullptr);

  MaybeClearHaL0DrainLocked();

  const bool pending_edit = HasPendingEdit();
  if (type == kMain && pending_edit) ScheduleMainEditApply();
  if (!bg_error_.ok()) return;

  WriterContext* flush_context = nullptr;
  const bool frozen = storage_failover_frozen_.load(std::memory_order_relaxed);
  for (const auto& resource : writer_resources_) {
    if (resource == nullptr) {
      continue;
    }
    WriterContext* context = resource.get();
    if (context->flush_tokens.queued == 0 &&
        context->flush_tokens.running == 0 && context->HasImm() &&
        !context->flushing.load(std::memory_order_relaxed) && !frozen &&
        !shutting_down_.load(std::memory_order_acquire)) {
      flush_context = context;
      break;
    }
  }
  const bool want_flush = flush_context != nullptr;
  const bool want_edit = type != kMain && pending_edit;
  bool want_compact =
      (!frozen || !wait_main_.waiting.load(std::memory_order_relaxed)) &&
      versions_->NeedsCompaction();
  if (want_compact && (shutting_down_.load(std::memory_order_acquire) ||
                       resharding_closing_.load(std::memory_order_acquire))) {
    want_compact = false;
  }
  const char* skip_reason = nullptr;
  if (want_compact && ShouldSkipNewReservation(&skip_reason)) {
    MaybeLogFailClosed(skip_reason);
    want_compact = false;
  }

  BgWorkKind kind = BgWorkKind::kCompaction;
  const int flush_capacity = FlushCapacityLocked();
  const bool admitted =
      SelectAdmittedBgWork(bg_admission_, want_flush, want_edit, want_compact,
                           &kind, flush_capacity);
  if (g_fa_msc_unfreeze.exchange(false, std::memory_order_relaxed)) {
    thread_safe_print::FaTs(
        "msc_post_unfreeze", " l0=", versions_->NumLevelFiles(0),
        " want_flush=", want_flush ? 1 : 0, " want_edit=", want_edit ? 1 : 0,
        " want_compact=", want_compact ? 1 : 0,
        " skip=", skip_reason != nullptr ? skip_reason : "none",
        " admitted=", admitted ? 1 : 0, " kind=", static_cast<int>(kind),
        " scheduled=",
        background_compaction_scheduled_cnt_.load(std::memory_order_relaxed),
        " type=", static_cast<int>(type));
  }
  if (!admitted) {
    return;
  }

  if (kind == BgWorkKind::kFlush) {
    assert(flush_context != nullptr &&
           flush_context->flush_tokens.queued == 0 &&
           flush_context->flush_tokens.running == 0);
    const uint64_t token = AllocateFlushTokenLocked();
    if (token == 0 || !flush_context->flush_tokens.Queue(token)) {
      RecordBackgroundError(Status::IOError("flush token space exhausted"));
      return;
    }
    AdmissionNoteQueued(&bg_admission_, kind);
    bg_admitted_kinds_.push_back({kind, flush_context, token});
    background_compaction_scheduled_cnt_++;
    env_posix_->Schedule(&DBImpl::BGWork, this);
    return;
  }
  AdmissionNoteQueued(&bg_admission_, kind);
  bg_admitted_kinds_.push_back({kind, nullptr, 0});
  background_compaction_scheduled_cnt_++;
  env_posix_->Schedule(&DBImpl::BGWork, this);
}

bool DBImpl::AdmissionAllows(BgWorkKind kind) {
  mutex_.AssertHeld();
  return ::leveldb::AdmissionAllows(bg_admission_, kind);
}

void DBImpl::FinishAdmittedBgWork(BgWorkKind kind) {
  mutex_.AssertHeld();
  AdmissionNoteFinished(&bg_admission_, kind);
  if (background_compaction_scheduled_cnt_ > 0) {
    background_compaction_scheduled_cnt_--;
  }
}

namespace {
thread_local bool set_name{false};
}  // namespace

void DBImpl::BGWork(void* db) {
  if (GSL_UNLIKELY(!set_name)) {
    set_name = true;
    pthread_setname_np(pthread_self(), "leveldb_bg");
    auto thread = pthread_self();
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(g_leveldb_bg_core, &cpuset);
    pthread_setaffinity_np(thread, sizeof(cpu_set_t), &cpuset);
  }
  reinterpret_cast<DBImpl*>(db)->BackgroundCall();
}

void DBImpl::BackgroundCall() {
  const auto bg_start = enable_compaction_trace_
                            ? std::chrono::steady_clock::now()
                            : std::chrono::steady_clock::time_point{};
  MutexLock l(&mutex_);
  assert(background_compaction_scheduled_cnt_ >= 0);

  BgWorkKind kind = BgWorkKind::kCompaction;
  WriterContext* flush_context = nullptr;
  uint64_t flush_token = 0;
  if (bg_admitted_kinds_.empty()) {
    MaybeScheduleCompaction();
    return;
  }
  const BgAdmittedWork work = bg_admitted_kinds_.front();
  bg_admitted_kinds_.pop_front();
  kind = work.kind;
  flush_context = work.flush_context;
  flush_token = work.flush_token;
  if (kind == BgWorkKind::kFlush) {
    if (flush_context == nullptr ||
        !flush_context->flush_tokens.Start(flush_token)) {
      if (flush_context != nullptr) {
        CancelQueuedFlushTokenLocked(flush_context->flush_tokens, flush_token);
      }
      MaybeScheduleCompaction();
      background_work_finished_signal_.SignalAll();
      return;
    }
  }
  AdmissionNoteStarted(&bg_admission_, kind);
  pending_bg_kind_ = kind;

  bool is_sync = true;
  if (g_fa_bg_unfreeze.load(std::memory_order_relaxed)) {
    thread_safe_print::FaTs(
        "bg_post_unfreeze_enter", " kind=", static_cast<int>(kind),
        " l0=", versions_->NumLevelFiles(0), " type=", static_cast<int>(type));
  }
  if (bg_error_.ok()) BackgroundCompaction(is_sync, flush_context, flush_token);

  if (is_sync) {
    if (kind == BgWorkKind::kFlush) {
      FinishRunningFlushTokenLocked(flush_context->flush_tokens, flush_token,
                                    &flush_context->flushing);
    } else {
      FinishAdmittedBgWork(kind);
    }
    background_work_finished_signal_.SignalAll();
  }

  // Previous compaction may have produced too many files in a level,
  // so reschedule another compaction if needed.
  MaybeScheduleCompaction();

  if (enable_compaction_trace_) {
    const uint64_t us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - bg_start)
            .count());
    switch (kind) {
      case BgWorkKind::kFlush:
        elsm_bg_flush_count_.fetch_add(1, std::memory_order_relaxed);
        elsm_bg_flush_micros_.fetch_add(us, std::memory_order_relaxed);
        break;
      case BgWorkKind::kEdit:
        elsm_bg_edit_count_.fetch_add(1, std::memory_order_relaxed);
        elsm_bg_edit_micros_.fetch_add(us, std::memory_order_relaxed);
        break;
      case BgWorkKind::kCompaction:
        elsm_bg_compact_count_.fetch_add(1, std::memory_order_relaxed);
        elsm_bg_compact_micros_.fetch_add(us, std::memory_order_relaxed);
        break;
    }
  }
}

void DBImpl::BackgroundCompaction(bool& is_sync, WriterContext* flush_context,
                                  uint64_t flush_token) {
  mutex_.AssertHeld();

  if (pending_bg_kind_ != BgWorkKind::kFlush) {
    if (type == kMain) {
      if (HasPendingEdit()) ScheduleMainEditApply();
    } else {
      ApplyAndLogPendingEdit();
    }
  }
  // Keep the ordered worker awake while background work holds mutex_ or does
  // I/O outside it.
  WakeOrderedApplyWorker();

  // Execute strictly what the token was admitted for. A kFlush slot must never
  // fall through to PickCompaction: a long compaction would then hold the only
  // flush slot until install, the immutable memtable could not be flushed, and
  // every writer would stall on two full memtables for the whole job duration.
  if (pending_bg_kind_ == BgWorkKind::kEdit) {
    return;
  }

  if (pending_bg_kind_ == BgWorkKind::kFlush) {
    assert(flush_context != nullptr && flush_token != 0 &&
           flush_context->flush_tokens.running == flush_token);
    if (storage_failover_frozen_.load(std::memory_order_relaxed) ||
        shutting_down_.load(std::memory_order_acquire)) {
      return;
    }
    if (flush_context->HasImm() && !flush_context->flushing) {
      flush_context->flushing = true;

      if (type == kClient || type == kMain) {  // NOLINT
        // Client used to run the entire BuildTable on the single PosixEnv
        // background thread. Delegated compaction I/O made that flush take
        // tens of seconds and blocked Pick. Both roles now hand flush to
        // the worker pool; the reserved NVMf cores keep flush I/O from
        // competing with subcompaction.
        is_sync = false;
        CompactMemTableWithWorkerThread(*flush_context, flush_token);
      }
    }
    return;
  }

  if (wait_main_.waiting.load(std::memory_order_relaxed)) return;
  Compaction* c = nullptr;
  if (enable_compaction_trace_) {
    const auto pick_start = std::chrono::steady_clock::now();
    c = versions_->PickCompaction();
    elsm_pick_count_.fetch_add(1, std::memory_order_relaxed);
    elsm_pick_micros_.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - pick_start)
                .count()),
        std::memory_order_relaxed);
  } else {
    c = versions_->PickCompaction();
  }
  if (g_fa_bg_unfreeze.exchange(false, std::memory_order_relaxed)) {
    thread_safe_print::FaTs(
        "bg_post_unfreeze_pick", " pick=", c != nullptr ? 1 : 0,
        " level=", c != nullptr ? c->level() : -1,
        " inputs0=", c != nullptr ? c->num_input_files(0) : 0,
        " l0=", versions_->NumLevelFiles(0), " type=", static_cast<int>(type));
  }
  if (c != nullptr) {
    // Module 7 (S4): the manager path no longer assumes kMain. A delegated
    // secondary reaches this point for its own shards;
    // ThisProcessPlansCompactions() already kept copy processes and
    // shard-less nodes out.
    {
      is_sync = false;
      DoCompactionWorkWithDataBlockReuseAndSubCompactionWithWorkerThread(
          new CompactionState(c));
    }
  } else if (type == kClient) {
    // Module 7 (S5): test-only shadow planner hook (default off). Runs only
    // while ELSMTREE_SHADOW_PLANNER=1 was set at Open, never in formal
    // rounds.
    MaybeShadowPlan();
  }
}
void DBImpl::PauseCompaction() {
  PauseCompactionLocal();
  for (auto& node : grpc_to_client_node) {
    const auto call =
        XZ_GRPC_SYNC_CALL(node, PauseCompaction, PauseCompactionArg{});
    if (!call->GetStatus()->ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "PauseCompaction RPC failed:", call->GetStatus()->error_message());
    }
  }
}

void DBImpl::EnableCompaction() {
  EnableCompactionLocal();
  for (auto& node : grpc_to_client_node) {
    const auto call =
        XZ_GRPC_SYNC_CALL(node, EnableCompaction, EnableCompactionArg{});
    if (!call->GetStatus()->ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "EnableCompaction RPC failed:", call->GetStatus()->error_message());
    }
  }
}

void DBImpl::PauseCompactionLocal() { not_compact_mode.store(true); }

void DBImpl::EnableCompactionLocal() {
  not_compact_mode.store(false);
  mutex_.Lock();
  MaybeScheduleCompaction();
  mutex_.Unlock();
}

}  // namespace leveldb
