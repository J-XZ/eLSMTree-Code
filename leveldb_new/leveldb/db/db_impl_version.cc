// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/replica_slot_owner.h"
#include "db/compaction_io_gate.h"
#include "db/compaction_schedule.h"
#include "db/planner_shard.h"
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
#include "distributed_env_util/rpc_setup.h"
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
#include "my_signal.h"
#include "mytest/my_config.h"
#include "thread_pool.h"
#include "thread_safe_printx.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xz_grpc_retry.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <functional>
#include <gsl/assert>
#include <gsl/gsl>
#include <memory>
#include <map>
#include <mutex>
#include <pthread.h>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb {

Status PinWalRetention(
    WalRetentionByOwner& pins,
    const std::vector<std::pair<uint32_t, uint64_t>>& targets,
    uint64_t storage_epoch, uint64_t transition) {
  for (const auto& [node, epoch] : targets) {
    const auto found = pins.find(node);
    if (found != pins.end() &&
        found->second != WalRetentionPin{epoch, storage_epoch, transition}) {
      return Status::InvalidArgument("owner already has a WAL retention pin");
    }
  }
  for (const auto& [node, epoch] : targets) {
    pins.try_emplace(node, WalRetentionPin{epoch, storage_epoch, transition});
  }
  return Status::OK();
}

using namespace db_impl_detail;

RpcObjectHandle DBImpl::PinVersionLocked(Version* v) {
  mutex_.AssertHeld();
  v->Ref();
  return rpc_objects_.Register(v, RpcObjectKind::kVersion);
}

void DBImpl::RememberRemotePin(uint64_t edit_id, size_t follower_idx,
                               const RpcObjectHandle& handle) {
  mutex_.AssertHeld();
  auto& vec = remote_pins_[edit_id];
  if (vec.size() < static_cast<size_t>(std::max(options_.client_cnt, 0))) {
    vec.resize(static_cast<size_t>(std::max(options_.client_cnt, 0)));
  }
  if (follower_idx >= vec.size()) {
    vec.resize(follower_idx + 1);
  }
  if (!vec[follower_idx].handle.empty()) {
    pin_index_.erase(vec[follower_idx].handle);
  }
  const uint32_t recipient = client_follower_node_ids_[follower_idx];
  {
    std::lock_guard lock(membership_live_mu_);
    const auto boot = follower_boot_incarnations_.find(recipient);
    vec[follower_idx] = {
        handle,
        {recipient,
         boot == follower_boot_incarnations_.end() ? 0 : boot->second}};
  }
  if (!handle.empty()) {
    pin_index_[handle] = {edit_id, follower_idx};
  }
}

RpcObjectHandle DBImpl::LookupRemotePin(uint64_t edit_id, size_t follower_idx) {
  mutex_.AssertHeld();
  auto it = remote_pins_.find(edit_id);
  if (it == remote_pins_.end() || follower_idx >= it->second.size()) {
    return {};
  }
  return it->second[follower_idx].handle;
}

void DBImpl::ForgetRemotePinLocked(const RpcObjectHandle& handle) {
  mutex_.AssertHeld();
  if (handle.empty()) {
    return;
  }
  recovery_exported_pins_.erase(handle);
  auto idx_it = pin_index_.find(handle);
  if (idx_it == pin_index_.end()) {
    return;
  }
  const uint64_t edit_id = idx_it->second.first;
  const size_t follower_idx = idx_it->second.second;
  pin_index_.erase(idx_it);
  auto it = remote_pins_.find(edit_id);
  if (it == remote_pins_.end() || follower_idx >= it->second.size()) {
    return;
  }
  it->second[follower_idx] = {};
  bool any = false;
  for (const auto& h : it->second) {
    if (!h.handle.empty()) {
      any = true;
      break;
    }
  }
  if (!any) {
    remote_pins_.erase(it);
  }
}

void DBImpl::UnrefPinnedVersion(const RpcObjectHandle& handle) {
  if (handle.empty()) {
    return;
  }
  auto* version =
      static_cast<Version*>(rpc_objects_.Take(handle, RpcObjectKind::kVersion));
  if (version == nullptr) {
    std::unique_ptr<ReplicaSlotOwner::VersionPin> replica_pin(
        static_cast<ReplicaSlotOwner::VersionPin*>(
            rpc_objects_.Take(handle, RpcObjectKind::kReplicaVersion)));
    MutexLock l(&mutex_);
    ForgetRemotePinLocked(handle);
    if (handle == replica_mem_recovery_pin_) {
      replica_mem_recovery_pin_ = {};
      replica_mem_recovery_groups_.clear();
    }
    return;
  }
  mutex_.Lock();
  ForgetRemotePinLocked(handle);
  if (handle == replica_mem_recovery_pin_) {
    replica_mem_recovery_pin_ = {};
    replica_mem_recovery_groups_.clear();
  }
  version->Unref();
  mutex_.Unlock();
}

void DBImpl::EnqueueRemotePinRelease(const RpcObjectHandle& remote_version) {
  if (remote_version.empty() || type == kMain) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(pin_release_mu_);
    pin_release_queue_.push_back(remote_version);
  }
  pin_release_cv_.notify_one();
}

void DBImpl::StartRemotePinReleaseWorker() {
  mutex_.AssertHeld();
  if (pin_release_started_ || (type != kClient)) {
    return;
  }
  pin_release_started_ = true;
  pin_release_thread_ = std::thread(&DBImpl::RemotePinReleaseLoop, this);
}

void DBImpl::RemotePinReleaseLoop() {
  for (;;) {
    RpcObjectHandle handle;
    high_parallel_client_type* main;
    {
      std::unique_lock<std::mutex> lk(pin_release_mu_);
      pin_release_cv_.wait(
          lk, [&] { return pin_release_exit_ || !pin_release_queue_.empty(); });
      if (pin_release_exit_ && pin_release_queue_.empty()) {
        return;
      }
      if (pin_release_queue_.empty()) {
        continue;
      }
      main = grpc_to_db_manager_node;
      handle = pin_release_queue_.front();
      pin_release_queue_.pop_front();
    }
    ReleaseRemoteVersion(main, handle);
  }
}
void DBImpl::DoUnrefRemoteVersion(const UnrefRemoteVersionArg& request) {
  RpcObjectHandle handle = RpcObjectHandleFromPb(request.remote_version());
  UnrefPinnedVersion(handle);
}

void OwnerSequenceHistory::Install(uint32_t owner,
                                   const LazyAppendLogArg& arg) {
  if (arg.max_installed_sequence == 0) return;
  if (arg.recovery_flush) owner = arg.recovery_flush->key.source_node_id;
  auto& installed = max_installed_sequence[owner];
  installed = std::max(installed, arg.max_installed_sequence);
}

std::optional<SourceTableFlush> DBImpl::InstalledSourceTableFlush(
    const LazyAppendLogArg& arg, ProcessIdentity self,
    const std::vector<uint32_t>& followers) {
  if (arg.compute_recovery_install) return arg.recovery_flush;
  const auto* flush = arg.compact_mem_table_callback_arg;
  if (flush == nullptr || flush->mem_seq == 0) return std::nullopt;
  const int source_index = flush->should_handle ? 0 : flush->pending_output;
  const auto source = flush->should_handle
                          ? self
                          : ProcessIdentity{followers[source_index - 1],
                                            arg.flush_source_boot_inc};
  return SourceTableFlush{
      {source.physical_node_id, source.boot_inc, flush->mem_seq},
      source_index,
      flush->replica_config_epoch,
      flush->should_handle};
}

void DBImpl::AddSourceTableCompletion(VersionEdit* edit,
                                      const SourceTableFlush& flush,
                                      const SlotOwners& owners,
                                      std::set<ProcessIdentity> holders) {
  SourceTableCompletion completion;
  completion.key = flush.key;
  completion.replica_config_epoch = flush.config_epoch;
  completion.source_acked = flush.source_acked;
  completion.required_holders = std::move(holders);
  completion.required_holders.erase(
      {flush.key.source_node_id, flush.key.source_boot_inc});
  if (!edit->new_files_.empty()) {
    completion.output_file_number = edit->new_files_.front().second.number;
    for (const auto& owner : owners) {
      completion.slot_obligations.emplace(owner.slot,
                                          SlotAddL0ObligationState::kPending);
    }
  }
  edit->SetSourceTableCompletion(std::move(completion));
}

void DBImpl::DoUnrefDataForCopy(const UnrefDataForCopyArg& request) {
  ReplicaGcHolds holds;
  std::vector<StagedAddL0Obligation> released;
  auto release_holds = gsl::finally([&] {
    ReleaseStagedAddL0(std::move(released));
    ReleaseReplicaGcHolds(std::move(holds));
  });
  RpcObjectHandle handle = RpcObjectHandleFromPb(request.copy_sync());
  MutexLock lock(&mutex_);
  auto* wait = static_cast<CopySyncWait*>(
      rpc_objects_.Lookup(handle, RpcObjectKind::kCopySync));
  if (!wait || !wait->CompleteSlot(request.storage_slot(),
                                   request.owner_epoch(), request.failed())) {
    return;
  }
  if (active_copy_sync_ == handle) {
    if (request.failed()) {
      RecordBackgroundError(
          Status::IOError("replica failed to apply copy edit",
                          std::to_string(active_copy_edit_id_) + " slot " +
                              std::to_string(request.storage_slot())));
    } else {
      AcknowledgeCopyWatermarkLocked(request.storage_slot(),
                                     active_copy_edit_id_, &released);
    }
  }
  if (!wait->pending_slots.empty()) return;

  rpc_objects_.Take(handle, RpcObjectKind::kCopySync);
  if (active_copy_sync_ == handle) {
    active_copy_sync_ = {};
    copy_sync_awaiting_ack_.store(false, std::memory_order_relaxed);
    copy_sync_cv_.notify_all();
  }
  holds = std::move(wait->gc_holds);
  if (wait->version != nullptr) wait->version->Unref();
  if (wait->skip_pipeline) {
    if (wait->failed) {
      wait->extra_done->FailNotify();
    } else {
      wait->extra_done->Notify();
    }
  } else {
    sync_signal.Notify();
  }
  delete wait;
}
namespace {

inline int64_t SteadyClockMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
}  // namespace
namespace {
struct EditCompletion {
  my_signal::MySignal* signal;
  Status* apply_status;
  std::function<void(const Status&)> callback;

  void Run(const Status& status) {
    if (apply_status) *apply_status = status;
    if (signal) signal->Notify();
    if (callback) callback(status);
  }
};

EditCompletion TakeEditCompletion(LazyAppendLogArg& arg) {
  return {arg.signal, arg.apply_status, std::move(arg.apply_completion)};
}
}  // namespace

void DBImpl::CommitSyncedGcVts() {
  mutex_.AssertHeld();
  if (pending_sync_gc_vts_.empty()) return;
  auto pending = std::move(pending_sync_gc_vts_);
  pending_sync_gc_vts_.clear();
  mutex_.Unlock();
  Status result;
  for (const auto& [slot, seqs] : pending) {
    const Status s = slot->CommitPendingBatch(seqs);
    if (result.ok() && !s.ok()) result = s;
  }
  mutex_.Lock();
  if (!result.ok()) RecordBackgroundError(result);
}

// install_gate_ serializes covering Sync with descriptor writes, including
// while mutex_ is dropped for I/O. Never retry an ambiguous failed write.
Status DBImpl::CoverManifestLocked() {
  mutex_.AssertHeld();
  if (!bg_error_.ok() && staged_edits_.empty()) return bg_error_;
  if (!obsolete_manifest_needs_sync_ &&
      versions_->latest_installed_edit_id_ == versions_->DurableEditId())
    return {};
  Status status = versions_->SyncDescriptor(&mutex_);
  if (!status.ok())
    status = Status::OutcomeUnknown("MANIFEST sync", status.ToString());
  FinishManifestBatchLocked(status);
  return bg_error_;
}

void DBImpl::FinishLocalCompactionLocked(CompactionCallBackArg* cb,
                                         bool installed) {
  if (installed)
    EmitAuthJobTiming(this, cb->c,
                      self_compute_id_.load(std::memory_order_relaxed));
  CleanupCompaction(cb->cs, installed, !installed);
  if (installed)
    ReleaseCompactionReservation(cb->c, true);
  else
    NoteCompactionJobFinished(cb->c);
  cb->c->ReleaseInputs();
  if (cb->background_compaction_scheduled_cnt)
    FinishAdmittedBgWork(cb->admitted_kind);
  delete cb->c;
  delete cb;
  background_work_finished_signal_.SignalAll();
}

bool DBImpl::StagedDurableEdit::ShouldSync(const LazyAppendLogArg& arg,
                                           bool shutdown, bool frozen,
                                           int pending, size_t staged,
                                           size_t bytes) {
  constexpr size_t kMaxManifestBatchEdits = 16;
  constexpr size_t kMaxManifestBatchBytes = 64 * 1024;
  const auto* flush = arg.compact_mem_table_callback_arg;
  return (flush && flush->sealed_for_shard_epoch != 0) ||
         arg.compute_recovery_install || arg.recovery_flush.has_value() ||
         shutdown || frozen || pending == 0 ||
         staged + 1 >= kMaxManifestBatchEdits ||
         bytes >= kMaxManifestBatchBytes;
}

bool DBImpl::StagedDurableEdit::IsAddL0() const {
  return !arg->compaction_install && arg->edit->deleted_files_.empty() &&
         arg->edit->new_files_.size() == 1 &&
         arg->edit->new_files_.front().first == 0;
}

Status DBImpl::StagedDurableEdit::PrepareWal(const VersionSet& versions,
                                             const WalRetentionByOwner& pins,
                                             uint64_t transition) {
  previous_main_wal = versions.EffectiveLogNumber();
  auto* flush = arg->compact_mem_table_callback_arg;
  if (!flush) return {};
  const auto pin = pins.find(owner_id);
  if (flush->sealed_for_shard_epoch != 0) {
    if (pin == pins.end() ||
        pin->second.target_epoch != flush->sealed_for_shard_epoch ||
        pin->second.storage_failover_epoch != flush->flush_epoch ||
        pin->second.storage_freeze_transition_id != transition ||
        !flush->successor_first_wal)
      return Status::IOError(
          "old writer flush has no matching WAL retention pin");
    release_pin = pin->second;
  }
  if (flush->should_handle && pin != pins.end()) {
    arg->edit->SetLogNumber(release_pin ? flush->successor_first_wal
                                        : previous_main_wal);
  }
  if (!flush->should_handle && owner > 0 &&
      (pin == pins.end() || release_pin)) {
    previous_client_floor = versions.EffectiveClientLogNumber(owner - 1);
    client_wal_floor =
        release_pin ? flush->successor_first_wal : flush->client_log_number;
    arg->edit->SetClientLogNumber(owner - 1, client_wal_floor);
  }
  return {};
}

bool DBImpl::StagedDurableEdit::InstallWal(
    OwnerSequenceHistory& sequences, WalRetentionByOwner& pins,
    const std::function<void(uint64_t, int64_t)>& obsolete) const {
  sequences.Install(owner_id, *arg);
  if (installed_main_wal > previous_main_wal) obsolete(previous_main_wal, -1);
  auto* flush = arg->compact_mem_table_callback_arg;
  if (flush && !flush->should_handle && owner > 0) {
    const int64_t client = static_cast<int64_t>(owner - 1);
    obsolete(flush->client_log_number, client);
    if (client_wal_floor > previous_client_floor)
      obsolete(previous_client_floor, client);
  }
  return release_pin && ReleaseWalRetention(pins, owner_id, *release_pin);
}

void DBImpl::FailFlushLocked(CompactMemTableCallbackArg* cb) {
  if (!cb || !cb->worker_ref) return;
  if (MatchesFlushIdentityLocked(*cb) &&
      cb->flush_epoch ==
          storage_failover_epoch_.load(std::memory_order_relaxed)) {
    FinishRunningFlushTokenLocked(cb->context->flush_tokens, cb->flush_token,
                                  &cb->context->flushing);
    background_work_finished_signal_.SignalAll();
  }
  ReleaseCompactMemTableWorkerRef(cb);
}

void DBImpl::FinishInstalledEditLocked(const StagedDurableEdit& staged,
                                       bool* need_copy_flush) {
  auto* arg = staged.arg;
  auto* flush = arg->compact_mem_table_callback_arg;
  if (staged.InstallWal(owner_sequences_, wal_retention_by_owner_,
                        [&](uint64_t number, int64_t owner)
                            EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
                              NoteObsoleteWalLocked(number, owner);
                            })) {
    background_work_finished_signal_.SignalAll();
  }
  if (flush && flush->sealed_for_shard_epoch) {
    MarkHandoffSourceFlushedLocked(staged.owner_id,
                                   flush->sealed_for_shard_epoch);
  }
  if (flush != nullptr && !arg->edit->new_files_.empty()) {
    ha_failover_scale_.RecordFlush(arg->edit->new_files_.size());
  }
  if (staged.IsAddL0()) {
    if (!flush || !flush->should_handle)
      pending_outputs_.erase(arg->edit->new_files_.front().second.number);
    EnsureOrderedOutboxLocked(ordered_outbox_copy_);
  } else if (!SnapshotSlotOwners()->empty() &&
             (!arg->edit->deleted_files_.empty() ||
              !arg->edit->new_files_.empty() || arg->edit->empty)) {
    for (const auto& file : arg->edit->new_files_) {
      new_files_unitl_last_sync.push_back(file);
    }

    for (const auto& file : arg->edit->deleted_files_) {
      deleted_files_until_last_sync.insert(file);
    }

    ha_failover_scale_.SetStagedCompactionFiles(
        new_files_unitl_last_sync.size());
    const bool has_staged_sync = !new_files_unitl_last_sync.empty() ||
                                 !deleted_files_until_last_sync.empty();
    copy_sync_staged_.store(has_staged_sync, std::memory_order_relaxed);

#ifdef DISABLE_REPLICATION
    constexpr uint64_t batch_size = UINT64_MAX;
#elif defined(ENABLE_BATCH_REPLICATION)
    const auto batch_size =
        replication_batch_size_.load(std::memory_order_relaxed);
#else
    constexpr uint64_t batch_size = 0;
#endif
    const uint64_t batch_files = ha_failover_scale_.Read().total();
    if (has_staged_sync &&
        ((!not_compact_mode.load(std::memory_order_relaxed) &&
          (batch_size == 0 || batch_files > batch_size)) ||
         shutting_down_.load(std::memory_order_acquire) ||
         copy_sync_flush_after_failover_)) {
      *need_copy_flush = true;
    }
  }
}

// Called outside mutex_. A failed descriptor must abort every staged VT,
// including predecessors whose AddRecord succeeded without a Sync.
Status DBImpl::StagedDurableEdit::Complete(const Status& status,
                                           uint64_t durable_edit_id) {
  Status cleanup;
  const bool covered = arg->edit->manifest_edit_id_ <= durable_edit_id;
  if (!covered && sealed_vt)
    cleanup =
        arg->gc_slot->AbortPending(sealed_vt, arg->gc_staging.staging_name);
  TakeEditCompletion(*arg).Run(
      covered || !status.ok()
          ? status
          : Status::OutcomeUnknown("commit outside durable MANIFEST prefix"));
  return cleanup;
}

Status DBImpl::StagedDurableEdit::Publish(
    const std::vector<StagedDurableEdit>& batch, const VersionSet& versions,
    VersionEditOutbox& outbox, std::deque<PendingObsoleteEdit>& obsolete) {
  // The install gate admits one producer. Truncation can only free space.
  uint64_t next = outbox.NextEditId();
  if (batch.size() > VersionEditOutbox::kMaxPending - outbox.PendingCount())
    return Status::IOError("ordered MANIFEST batch exceeds outbox capacity");
  for (const auto& item : batch) {
    if (item.arg->edit->manifest_edit_id_ != next++ ||
        item.arg->edit->manifest_edit_id_ > versions.DurableEditId())
      return Status::Corruption("ordered edit outside durable MANIFEST prefix");
  }
  for (const auto& item : batch) {
    Status s = outbox.Append(item.payload, nullptr);
    if (!s.ok()) return s;
    auto& entry = obsolete.emplace_back();
    entry.edit_id = item.arg->edit->manifest_edit_id_;
    entry.deleted_file_numbers.reserve(item.payload.deleted_files_.size());
    for (auto [level, number] : item.payload.deleted_files_)
      entry.deleted_file_numbers.push_back(number);
  }
  return {};
}

// Publish the complete prefix before any waiter, reservation or GC action
// can drop mutex_. Each follower gets the pin for its own intermediate edit.
void DBImpl::StagedDurableEdit::FinishPublishedLocked(
    port::Mutex* mu, const std::vector<StagedDurableEdit>& batch,
    uint64_t& completed, uint64_t& broadcast, const Visit& pin,
    const Visit& install, const std::function<void()>& propagate,
    const Visit& deliver) {
  mu->AssertHeld();
  for (const auto& item : batch) pin(item);
  for (const auto& item : batch) install(item);
  if (!batch.empty())
    completed = broadcast = batch.back().arg->edit->manifest_edit_id_;
  propagate();
  for (const auto& item : batch) {
    if (item.IsAddL0()) deliver(item);
  }
}

void DBImpl::FinishManifestBatchLocked(const Status& result) {
  mutex_.AssertHeld();
  auto batch = std::move(staged_edits_);
  staged_edits_.clear();
  Status status = result;
  if (status.ok()) {
    status = StagedDurableEdit::Publish(batch, *versions_, *ordered_outbox_,
                                        pending_obsolete_edits_);
    if (!status.ok())
      status = Status::OutcomeUnknown("MANIFEST publish", status.ToString());
  }
  if (!status.ok()) {
    RecordBackgroundError(status);
    pending_sync_gc_vts_.clear();
  } else {
    obsolete_manifest_needs_sync_ = false;
    bool need_copy_flush = false;
    StagedDurableEdit::FinishPublishedLocked(
        &mutex_, batch, last_completed_client_edit_id_, last_broadcast_edit_id_,
        [&](const StagedDurableEdit& item) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
          const auto id = item.arg->edit->manifest_edit_id_;
          for (size_t i = 0; i < client_follower_node_ids_.size(); ++i) {
            if (IsComputeFollowerLive(i))
              RememberRemotePin(id, i, PinVersionLocked(item.version));
          }
        },
        [&](const StagedDurableEdit& item) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
          FinishInstalledEditLocked(item, &need_copy_flush);
        },
        [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
          if (need_copy_flush) FlushPendingCopyBatchLocked();
          if (!follower_propagation_.empty()) StartPropagationWorker();
          UpdateFollowerPropagationLocked();
          WakePropagationLocked();
        },
        [&](const StagedDurableEdit& item) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
          StageOrDeliverAddL0(item.targets, item.payload,
                              ordered_outbox_copy_->Epoch(),
                              item.source.value_or(SourceTableFlush{}));
        });
    CommitSyncedGcVts();
  }
  for (auto& item : batch) {
    auto* arg = item.arg;
    if (status.ok()) {
      if (item.source && item.targets.empty()) {
        mutex_.Unlock();
        RetireSettledSourceTable(*item.source);
        mutex_.Lock();
      }
      if (item.source) RetrySourceTableRetirementsLocked();
      if (arg->compact_mem_table_callback_arg) {
        RetireCompactMemTableIfNeeded(arg->compact_mem_table_callback_arg);
        delete arg->compact_mem_table_callback_arg;
      }
    } else if (arg->compact_mem_table_callback_arg) {
      FailFlushLocked(arg->compact_mem_table_callback_arg);
      delete arg->compact_mem_table_callback_arg;
    }
    if (arg->compaction_callback_arg)
      FinishLocalCompactionLocked(arg->compaction_callback_arg, status.ok());
    item.version->Unref();
    if (arg->signal || arg->apply_status || arg->apply_completion ||
        (!result.ok() && item.sealed_vt)) {
      const uint64_t durable = versions_->DurableEditId();
      mutex_.Unlock();
      const auto cleanup = item.Complete(status, durable);
      mutex_.Lock();
      if (!cleanup.ok()) RecordBackgroundError(cleanup);
    }
    delete arg->edit;
    delete arg;
  }
}

bool DBImpl::ApplyAndLogPendingEdit() {
  mutex_.AssertHeld();

  if (active_edit_appliers_ > 0) {
    return false;
  }
  ++active_edit_appliers_;
  auto finish_apply = gsl::finally([this]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    if (--active_edit_appliers_ == 0) {
      copy_sync_cv_.notify_all();
      background_work_finished_signal_.SignalAll();
      if (type == kClient &&
          (pending_edit_count_.load(std::memory_order_acquire) > 0 ||
           (ordered_stream_ != nullptr &&
            deferred_ordered_.find(ordered_stream_->AppliedWatermark() + 1) !=
                deferred_ordered_.end()))) {
        WakeOrderedApplyWorker();
      }
    }
  });

  bool have_edit = false;
  LazyAppendLogArg* arg = nullptr;
  std::vector<std::pair<EditCompletion, Status>> ready;
  auto run_ready = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    if (ready.empty()) return;
    mutex_.Unlock();
    for (auto& [completion, status] : ready) completion.Run(status);
    ready.clear();
    mutex_.Lock();
  };
  auto sync_and_wake_parked = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    if (!obsolete_manifest_needs_sync_ && staged_edits_.empty()) return;
    mutex_.Unlock();
    std::unique_lock gate(install_gate_);
    mutex_.Lock();
    CoverManifestLocked();
  };
  auto fail_current_waiter =
      [&](const Status& st) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
        FailFlushLocked(arg->compact_mem_table_callback_arg);
        if (arg->signal || arg->apply_status || arg->apply_completion) {
          ready.emplace_back(TakeEditCompletion(*arg), st);
        }
      };
  while (true) {
    auto complete_iteration = gsl::finally(run_ready);
    arg = nullptr;
    // Parked edits already left pending_edit_count_ when they were deferred,
    // so taking one back must not decrement it again: pending_edit_count_
    // drifting below zero makes HasPendingEdit() permanently false and the bg
    // apply is never scheduled again.
    bool from_queue = true;
    if (ordered_stream_ != nullptr && (type == kClient)) {
      const uint64_t next = ordered_stream_->AppliedWatermark() + 1;
      auto def_it = deferred_ordered_.find(next);
      if (def_it != deferred_ordered_.end()) {
        arg = def_it->second;
        deferred_ordered_.erase(def_it);
        from_queue = false;
      }
    }
    if (arg == nullptr && !ordered_pending_apply_queue_.pop(arg)) {
      if (!pending_apply_edit_queue.pop(arg)) {
        break;
      }
    }
    have_edit = true;
    const auto install_epoch =
        storage_failover_epoch_.load(std::memory_order_relaxed);
    const auto install_transition =
        storage_freeze_transition_id_.load(std::memory_order_relaxed);
    if (from_queue) {
      pending_edit_count_.fetch_sub(1, std::memory_order_acq_rel);
    }

    if (arg->apply_completion && (shutting_down_ || !bg_error_.ok())) {
      fail_current_waiter(
          shutting_down_ ? Status::Aborted("DB is shutting down") : bg_error_);
      delete arg->compact_mem_table_callback_arg;
      delete arg->edit;
      delete arg;
      continue;
    }

    if (arg->control_completion != nullptr) {
      auto apply_control = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
        if (type != kMain) {
          return Status::InvalidArgument(
              "WAL retention controls require the main node");
        }
        sync_and_wake_parked();
        run_ready();
        if (arg->control_completion->cancelled.load(
                std::memory_order_acquire)) {
          return Status::IOError(
              "WAL retention control invalidated by storage failover");
        }
        if (shutting_down_.load(std::memory_order_acquire)) {
          return Status::IOError("DB is shutting down");
        }
        if (!bg_error_.ok()) return bg_error_;
        if (arg->storage_failover_epoch !=
                storage_failover_epoch_.load(std::memory_order_relaxed) ||
            storage_failover_frozen_.load(std::memory_order_relaxed) ||
            arg->storage_freeze_transition_id !=
                storage_freeze_transition_id_) {
          return Status::IOError(
              "WAL retention control crossed storage failover");
        }
        const auto self = versions_->self_node_id_.load();
        std::erase_if(arg->wal_retention_targets, [&](const auto& target) {
          return target.first != self &&
                 !IsComputeNodeExplicitlyLive(target.first);
        });
        return PinWalRetention(
            wal_retention_by_owner_, arg->wal_retention_targets,
            arg->storage_failover_epoch, arg->storage_freeze_transition_id);
      };
      arg->control_completion->Complete(apply_control());
      std::erase(pending_edit_control_completions_, arg->control_completion);
      delete arg;
      continue;
    }

    if (arg->compact_mem_table_callback_arg != nullptr &&
        (arg->compact_mem_table_callback_arg->should_handle &&
             (arg->compact_mem_table_callback_arg->context == nullptr ||
              arg->compact_mem_table_callback_arg->context->FrontImm() !=
                  arg->compact_mem_table_callback_arg->origin_imm ||
              arg->compact_mem_table_callback_arg->flush_token == 0 ||
              arg->compact_mem_table_callback_arg->context->flush_tokens
                      .running !=
                  arg->compact_mem_table_callback_arg->flush_token) ||
         storage_failover_frozen_.load(std::memory_order_relaxed) ||
         arg->compact_mem_table_callback_arg->flush_epoch !=
             storage_failover_epoch_.load(std::memory_order_relaxed))) {
      if (arg->compact_mem_table_callback_arg->should_handle &&
          arg->compact_mem_table_callback_arg->pending_output > 0) {
        pending_outputs_.erase(
            arg->compact_mem_table_callback_arg->pending_output);
        NoteAbandonedSstLocked(
            arg->compact_mem_table_callback_arg->pending_output);
      }
      // Freeze already released the running kFlush token so unfreeze can
      // admit a new flush of the same queue front. Do not FinishAdmittedBgWork
      // again. ReportFlush waiters must still be woken, or secondary hangs in
      // MakeRoomForWrite after a post-failover flush with a matching epoch
      // that was dropped because the RPC defaulted flush_epoch to 0.
      fail_current_waiter(Status::OK());
      background_work_finished_signal_.SignalAll();
      MaybeScheduleCompaction();
      // Without OnApplyFailed a later resend is kDuplicate and the apply
      // worker never sees the edit again.
      if (arg->has_ordered && ordered_stream_ != nullptr && (type == kClient)) {
        ordered_stream_->OnApplyFailed(arg->ordered_edit_id);
        NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(), true);
      }
      delete arg->compact_mem_table_callback_arg;
      delete arg->edit;
      delete arg;
      continue;
    }

    if (arg->has_ordered && (type == kClient) && ordered_stream_ != nullptr) {
      auto gate = ordered_stream_->BeforeApply(arg->ordered_edit_id);
      if (gate == VersionEditStream::Gate::kStale) {
        // Same H_i as the installed Version must not Unref. A repair re-pin
        // is a different handle and would leak a Version Ref if dropped here.
        if (!arg->edit->remote_version.empty() &&
            (versions_->current() == nullptr ||
             !(arg->edit->remote_version ==
               versions_->current()->remote_version))) {
          EnqueueRemotePinRelease(arg->edit->remote_version);
        }
        delete arg->edit;
        delete arg;
        continue;
      }
      if (gate == VersionEditStream::Gate::kDefer) {
        // P7: park on the bypass structure; re-queued by
        // RequeueDeferredUnlocked as soon as the watermark advances.
        auto parked = deferred_ordered_.emplace(arg->ordered_edit_id, arg);
        if (!parked.second) {
          thread_safe_print::ThreadSafePrintLineToAllert(
              "ordered duplicate already deferred, edit:",
              arg->ordered_edit_id);
          const RpcObjectHandle parked_h =
              parked.first->second->edit->remote_version;
          if (!arg->edit->remote_version.empty() &&
              !(arg->edit->remote_version == parked_h)) {
            EnqueueRemotePinRelease(arg->edit->remote_version);
          }
          delete arg->edit;
          delete arg;
        }
        continue;
      }
    }

    // Reserve the id privately. Only a covering Sync makes it visible.
    bool stale_install = false;
    Status s = bg_error_;
    std::unique_lock<std::mutex> install_lock(install_gate_, std::defer_lock);
    if (s.ok() && type == kMain) {
      EnsureOrderedOutboxLocked(ordered_outbox_);
      for (;;) {
        const uint64_t next =
            ordered_outbox_->NextEditId() + staged_edits_.size();
        const bool full = [&] {
          std::lock_guard lock(membership_live_mu_);
          return FollowerWindowFull(
              next, follower_propagation_, [this](size_t i) {
                return i < client_follower_node_ids_.size() &&
                       explicit_live_followers_.contains(
                           client_follower_node_ids_[i]);
              });
        }();
        const bool at_capacity =
            ordered_outbox_->PendingCount() + staged_edits_.size() >=
            VersionEditOutbox::kMaxPending;
        if ((!full && !at_capacity) || shutting_down_ || !bg_error_.ok() ||
            storage_failover_frozen_.load(std::memory_order_acquire) ||
            install_transition != storage_freeze_transition_id_.load())
          break;
        // Publish first: the ACK that opens this window may need this batch.
        if (!staged_edits_.empty()) {
          sync_and_wake_parked();
          continue;
        }
        run_ready();
        if (shutting_down_ || !bg_error_.ok() ||
            storage_failover_frozen_.load(std::memory_order_acquire))
          break;

        static std::atomic<int64_t> last_warn_ms{0};
        int64_t now_ms = SteadyClockMs();
        if (now_ms - last_warn_ms.load() >= 5000) {
          last_warn_ms.store(now_ms);
          thread_safe_print::ThreadSafePrintLineToAllert(
              "ordered send window full, pending edits:",
              ordered_outbox_->PendingCount());
        }
        {
          std::unique_lock<std::mutex> lk(
              *static_cast<std::mutex*>(mutex_.GetMutex()), std::adopt_lock);
          commit_window_cv_.wait_for(lk, std::chrono::milliseconds(50));
          lk.release();
        }
      }
      mutex_.Unlock();
      install_lock.lock();
      mutex_.Lock();
      auto* flush = arg->compact_mem_table_callback_arg;
      const bool stale_recovery =
          arg->compute_recovery_install &&
          (arg->storage_failover_epoch != install_epoch ||
           arg->storage_freeze_transition_id != install_transition);
      stale_install =
          stale_recovery ||
          storage_failover_frozen_.load(std::memory_order_acquire) ||
          install_epoch !=
              storage_failover_epoch_.load(std::memory_order_relaxed) ||
          install_transition !=
              storage_freeze_transition_id_.load(std::memory_order_relaxed) ||
          (flush != nullptr && flush->should_handle &&
           (flush->context == nullptr || flush->flush_token == 0 ||
            flush->context->flush_tokens.running != flush->flush_token));
      const bool fenced_flush =
          flush && !flush->should_handle && arg->apply_completion &&
          IsExecutorFenced(
              {client_follower_node_ids_[flush->pending_output - 1],
               arg->flush_source_boot_inc});
      if (arg->apply_completion && shutting_down_) {
        s = Status::Aborted("DB is shutting down");
      } else if (!bg_error_.ok()) {
        s = bg_error_;
      } else if (fenced_flush) {
        s = Status::Aborted("flush source is fenced");
      } else if (stale_install) {
        s = Status::NotFound("edit invalidated before version install");
      } else {
        for (auto& [level, file] : arg->edit->new_files_) {
          if (level == 0) versions_->StampL0File(&file);
        }
      }
    } else if (s.ok() && type == kClient) {
      mutex_.Unlock();
      install_lock.lock();
      mutex_.Lock();
      stale_install =
          storage_failover_frozen_.load(std::memory_order_acquire) ||
          install_epoch !=
              storage_failover_epoch_.load(std::memory_order_relaxed) ||
          install_transition !=
              storage_freeze_transition_id_.load(std::memory_order_relaxed);
      if (stale_install) {
        s = Status::NotFound("edit invalidated before version install");
      }
    }
    auto check_compaction = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
      if (const auto* local = arg->compaction_callback_arg) {
        auto status = authority_->CheckCommit(
            local->c->reservation_job_id_, local->c->reservation_attempt_,
            authority_->epoch().epoch, authority_->membership_epoch());
        if (!status.ok()) return status;
        if (local->cs->storage_slot != options_.which_copy) {
          return Status::NotFound("local compaction crossed storage failover");
        }
      } else if (arg->remote_commit) {
        const auto& remote = *arg->remote_commit;
        auto status =
            authority_->CheckCommit(remote.job_id, remote.attempt, remote.epoch,
                                    remote.membership_epoch);
        if (!status.ok()) return status;
        if (remote.storage_slot != options_.which_copy ||
            arg->storage_failover_epoch !=
                storage_failover_epoch_.load(std::memory_order_relaxed)) {
          return Status::NotFound("remote compaction crossed storage failover");
        }
      }
      return Status::OK();
    };
    if (s.ok()) s = check_compaction();
    uint64_t sealed_vt_seq = 0;
    const auto& staging = arg->gc_staging;
    const auto& gc_slot = arg->gc_slot;
    if (s.ok() && staging.block_count > 0 &&
        staging.pool_incarnation !=
            spdk_env_->GetPoolIncarnation(staging.slot_id)) {
      s = Status::NotFound("compaction GC pool changed before seal");
    }
    if (s.ok() && staging.block_count > 0) {
      assert(gc_slot != nullptr);
      mutex_.Unlock();
      const auto started = std::chrono::steady_clock::now();
      s = gc_slot->SealPending(staging, &sealed_vt_seq);
      const uint64_t elapsed =
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - started)
              .count();
      gc_seal_count_.fetch_add(1, std::memory_order_relaxed);
      gc_seal_total_us_.fetch_add(elapsed, std::memory_order_relaxed);
      auto max_us = gc_seal_max_us_.load(std::memory_order_relaxed);
      while (max_us < elapsed &&
             !gc_seal_max_us_.compare_exchange_weak(
                 max_us, elapsed, std::memory_order_relaxed)) {
      }
      mutex_.Lock();
      if (s.ok() && (storage_failover_frozen_.load(std::memory_order_acquire) ||
                     install_epoch != storage_failover_epoch_.load(
                                          std::memory_order_relaxed) ||
                     install_transition != storage_freeze_transition_id_.load(
                                               std::memory_order_relaxed))) {
        s = Status::NotFound("compaction GC seal crossed storage failover");
      }
      if (s.ok()) s = check_compaction();
      if (s.ok()) {
        const auto previous = versions_->LastInstalledGcMeta();
        const uint64_t previous_vt =
            previous.pool_incarnation == staging.pool_incarnation &&
                    previous.slot_id == staging.slot_id
                ? previous.vt_seq
                : 0;
        arg->edit->SetGcVersionBoundary(
            {sealed_vt_seq, previous_vt, staging.attempt_id});
        arg->edit->gc_meta = {staging.pool_incarnation, staging.slot_id,
                              sealed_vt_seq};
      }
    }
    const bool group_sync =
        type != kMain ||
        StagedDurableEdit::ShouldSync(
            *arg, shutting_down_.load(std::memory_order_acquire),
            storage_failover_frozen_.load(std::memory_order_acquire),
            pending_edit_count_.load(std::memory_order_acquire),
            staged_edits_.size(), versions_->StagedManifestBytes());
    bool did_sync = false;
    bool wrote_edit = false;
    bool manifest_failed = false;
    auto* flush = arg->compact_mem_table_callback_arg;
    StagedDurableEdit staged{
        .arg = arg, .version = nullptr, .sealed_vt = sealed_vt_seq};
    if (s.ok() && type == kMain) {
      if (flush) {
        staged.owner = flush->should_handle ? 0 : flush->pending_output;
        staged.owner_id = compute_node_ids_.at(staged.owner);
      }
      s = staged.PrepareWal(*versions_, wal_retention_by_owner_,
                            storage_freeze_transition_id_.load());
    }
    if (s.ok()) {
      if (type == kMain) {
        if (staged.IsAddL0()) {
          const auto owners = SnapshotSlotOwners();
          const auto count = CopyRpcFanout(owners->size());
          staged.targets.assign(owners->begin(), owners->begin() + count);
        }
        staged.source = InstalledSourceTableFlush(*arg, LocalProcessIdentity(),
                                                  client_follower_node_ids_);
        if (staged.source) {
          const auto& key = staged.source->key;
          versions_->AcknowledgeSourceTables(
              {key.source_node_id, key.source_boot_inc}, arg->acked_mem_seq,
              arg->edit);
          AddSourceTableCompletion(arg->edit, *staged.source, staged.targets,
                                   SurvivingCompletionHolders());
        }
        if (arg->max_installed_sequence) {
          const auto source = arg->recovery_flush
                                  ? arg->recovery_flush->key.source_node_id
                                  : staged.owner_id;
          arg->edit->owner_max_installed_sequences_[source] =
              arg->max_installed_sequence;
        }
        if (auto* local = arg->compaction_callback_arg) {
          arg->edit->installed_compaction_attempts_.emplace(
              local->c->reservation_job_id_, local->c->reservation_attempt_);
        } else if (arg->remote_commit) {
          arg->edit->installed_compaction_attempts_.emplace(
              arg->remote_commit->job_id, arg->remote_commit->attempt);
        }
      }
      wrote_edit = !VersionSet::IsNoopEdit(*arg->edit);
      if (type == kMain && wrote_edit) {
        staged.payload.deleted_files_ = arg->edit->deleted_files_;
        staged.payload.new_files_ = arg->edit->new_files_;
        staged.payload.gc_meta = sealed_vt_seq == 0
                                     ? versions_->GcMetaForEdit(*arg->edit)
                                     : arg->edit->gc_meta;
        arg->edit->manifest_edit_id_ =
            ordered_outbox_->NextEditId() + staged_edits_.size();
        obsolete_manifest_needs_sync_ = true;
      }
      s = versions_->LogAndApply(
          arg->edit, &mutex_, group_sync,
          type == kMain ? &staged.payload.gc_meta : nullptr, &did_sync);
      if (type == kMain && !s.ok()) {
        manifest_failed = true;
        s = Status::OutcomeUnknown("MANIFEST install", s.ToString());
        FinishManifestBatchLocked(s);
      } else if (type == kMain && !wrote_edit && group_sync) {
        s = CoverManifestLocked();
        assert(!staged.release_pin);
      }
    }
    if (type == kMain && s.ok() && sealed_vt_seq != 0)
      pending_sync_gc_vts_[gc_slot].push_back(sealed_vt_seq);
    if (!s.ok() && gc_slot != nullptr &&
        (!s.IsAborted() || sealed_vt_seq != 0)) {
      mutex_.Unlock();
      const Status cleanup =
          sealed_vt_seq == 0
              ? gc_slot->CleanupUnsealedStaging(staging.staging_name)
              : gc_slot->AbortPending(sealed_vt_seq, staging.staging_name);
      mutex_.Lock();
      if (!cleanup.ok()) RecordBackgroundError(cleanup);
    }

    if (!s.ok()) {
      if (install_lock.owns_lock()) {
        install_lock.unlock();
      }
      // CheckCommit NotFound means this attempt was Adopted or never reserved.
      // Remote Commit already reclaims without fail-closing; local install
      // must do the same or a blobfs-proxy failover that delayed heartbeats
      // permanently stops Put (bg_error=1).
      const bool lost_reservation =
          stale_install || s.IsAborted() ||
          ((arg->compaction_callback_arg != nullptr || arg->remote_commit) &&
           s.IsNotFound());
      if (!lost_reservation) {
        RecordBackgroundError(s);
      } else {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "compaction install dropped after lost reservation:", s.ToString());
      }
      if (arg->has_ordered && ordered_stream_ != nullptr) {
        ordered_stream_->OnApplyFailed(arg->ordered_edit_id);
        if (type == kClient) {
          NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(), true);
        }
      }
      if (!lost_reservation && !manifest_failed) {
        sync_and_wake_parked();
      }
      fail_current_waiter(
          stale_install && flush && s.IsNotFound() ? Status::OK() : s);
      if (arg->compact_mem_table_callback_arg != nullptr) {
        auto* flush_cb = arg->compact_mem_table_callback_arg;
        if (!manifest_failed && flush_cb->should_handle &&
            flush_cb->pending_output > 0) {
          pending_outputs_.erase(flush_cb->pending_output);
          NoteAbandonedSstLocked(flush_cb->pending_output);
        }
        delete arg->compact_mem_table_callback_arg;
      }
      if (arg->compaction_callback_arg != nullptr) {
        auto* cb = arg->compaction_callback_arg;
        if (manifest_failed) {
          FinishLocalCompactionLocked(cb, false);
        } else {
          ReclaimCompactionOutputFiles(spdk_env_, dbname_, cb->cs->outputs,
                                       cb->cs->storage_slot);
          ReclaimCompactionDataBlocks(spdk_env_, &cb->cs->new_data_extents,
                                      cb->cs->storage_slot);
          CleanupCompaction(cb->cs, false);
          ReleaseCompactionReservation(cb->c, false);
          cb->c->ReleaseInputs();
          if (cb->background_compaction_scheduled_cnt != nullptr)
            FinishAdmittedBgWork(cb->admitted_kind);
          delete cb->c;
          delete cb;
          background_work_finished_signal_.SignalAll();
        }
      }
      delete arg->edit;
      delete arg;
      if (lost_reservation) {
        MaybeScheduleCompaction();
        continue;
      }
      if (type == kMain) continue;
      break;
    }

    // P1-04: durable apply finished for this ordered edit — advance the
    // watermark and drain any cached successors strictly in order.
    if (arg->has_ordered && (type == kClient) && ordered_stream_ != nullptr) {
      std::vector<OrderedVersionEdit> drained;
      if (type == kClient) NoteLocalFlushInstall(*arg->edit);
      Status os = ordered_stream_->AfterApplied(arg->ordered_edit_id, &drained);
      RequeueDeferredUnlocked(arg->ordered_edit_id);
      NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(), !os.ok());
      if (!os.ok()) {
        RecordBackgroundError(os);
        thread_safe_print::ThreadSafePrintLineToAllert(
            "ordered watermark persist failed:", os.ToString());
      }
      for (size_t di = 0; type == kClient && di < drained.size() && os.ok();) {
        const OrderedVersionEdit& de = drained[di];
        VersionEdit de_edit;
        de_edit.deleted_files_ = de.payload.deleted_files_;
        de_edit.new_files_ = de.payload.new_files_;
        de_edit.remote_version = de.payload.remote_version;
        de_edit.gc_meta = de.payload.gc_meta;
        Status ds = versions_->LogAndApply(&de_edit, &mutex_);
        if (ds.ok()) NoteLocalFlushInstall(de_edit);
        if (!ds.ok()) {
          RecordBackgroundError(ds);
          ordered_stream_->OnApplyFailed(de.edit_id);
          thread_safe_print::ThreadSafePrintLineToAllert(
              "ordered drain apply failed:", ds.ToString());
          // R7: the successors were already marked pending by drain —
          // release their ownership too, otherwise resends would be
          // answered as duplicates while nothing is applied.
          for (size_t dj = di + 1; dj < drained.size(); ++dj) {
            ordered_stream_->OnApplyFailed(drained[dj].edit_id);
          }
          NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(), true);
          break;
        }
        std::vector<OrderedVersionEdit> more;
        os = ordered_stream_->AfterApplied(de.edit_id, &more);
        if (!os.ok()) {
          RecordBackgroundError(os);
          thread_safe_print::ThreadSafePrintLineToAllert(
              "ordered watermark persist failed:", os.ToString());
          break;
        }
        RequeueDeferredUnlocked(de.edit_id);
        drained.insert(drained.end(), std::make_move_iterator(more.begin()),
                       std::make_move_iterator(more.end()));
        ++di;
      }
      if (!drained.empty()) {
        NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(),
                                   !os.ok());
      }
    }
    if (install_lock.owns_lock()) {
      install_lock.unlock();
    }

    if (type == kClient && !arg->edit->deleted_files_.empty()) {
      background_work_finished_signal_.SignalAll();
    }

    if (type == kMain && wrote_edit) {
      staged.version = versions_->LatestStagedVersion();
      assert(staged.payload.gc_meta == staged.version->GcMeta());
      staged.version->Ref();
      staged.installed_main_wal = versions_->EffectiveLogNumber();
      staged_edits_.push_back(std::move(staged));
      if (did_sync) FinishManifestBatchLocked(Status::OK());
      continue;
    }
    if (type == kMain && arg->edit->empty &&
        (shutting_down_.load(std::memory_order_acquire) ||
         copy_sync_flush_after_failover_))
      FlushPendingCopyBatchLocked();
    if (flush) {
      RetireCompactMemTableIfNeeded(flush);
      delete flush;
    }
    if (arg->signal || arg->apply_status || arg->apply_completion)
      ready.emplace_back(TakeEditCompletion(*arg), s);

    delete arg->edit;
    delete arg;
  }

  sync_and_wake_parked();
  run_ready();

  if (type == kMain && have_edit) RequestObsoleteFilesCleanup();
  return have_edit;
}

Status DBImpl::WaitForPendingEditsAfterComputeFailure() {
  auto drain = std::make_shared<PendingEditControlCompletion>();
  {
    MutexLock lock(&mutex_);
    if (!bg_error_.ok()) return bg_error_;
    if (shutting_down_.load(std::memory_order_acquire)) {
      return Status::IOError("DB is shutting down");
    }
    if (storage_failover_frozen_.load(std::memory_order_acquire)) {
      return Status::Aborted("storage is frozen during pending edit drain");
    }
    DrainDeferredLocalFlushesLocked();
    pending_edit_control_completions_.push_back(drain);
    EnqueuePendingEdit(new LazyAppendLogArg{
        .storage_failover_epoch =
            storage_failover_epoch_.load(std::memory_order_relaxed),
        .storage_freeze_transition_id = storage_freeze_transition_id_,
        .control_completion = drain});
    MaybeScheduleCompaction();
  }
  return drain->WaitForEditDrain(
      std::chrono::seconds(kAddReplicaSubcompactionQuiesceTimeoutSec));
}

// P7: requeue deferred args whose ids are now exactly watermark+1.
// Called with the DB mutex held right after a watermark advance.
void DBImpl::RequeueDeferredUnlocked(uint64_t applied_id) {
  mutex_.AssertHeld();
  if (deferred_ordered_.empty()) return;
  for (auto it = deferred_ordered_.find(applied_id + 1);
       it != deferred_ordered_.end() &&
       it->first == ordered_stream_->AppliedWatermark() + 1;) {
    LazyAppendLogArg* arg = it->second;
    it = deferred_ordered_.erase(it);
    EnqueuePendingEdit(arg);
  }
}

void DBImpl::ScheduleMainEditApply() {
  mutex_.AssertHeld();
  if (type != kMain) return;
  if (!main_edit_apply_started_.load(std::memory_order_relaxed)) {
    main_edit_apply_thread_ = std::thread(&DBImpl::MainEditApplyLoop, this);
    main_edit_apply_started_.store(true, std::memory_order_release);
  }
  WakeMainEditApplyWorker();
}

void DBImpl::WakeMainEditApplyWorker() {
  if (!main_edit_apply_started_.load(std::memory_order_acquire)) return;
  {
    std::lock_guard lock(main_edit_apply_mu_);
    main_edit_apply_wakeup_ = true;
  }
  main_edit_apply_cv_.notify_one();
}

void DBImpl::MainEditApplyLoop() {
  pthread_setname_np(pthread_self(), "main_edit_apply");
  if (g_main_edit_apply_core >= 0) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(g_main_edit_apply_core, &cpuset);
    const int error =
        pthread_setaffinity_np(pthread_self(), sizeof(cpuset), &cpuset);
    if (error != 0) {
      MutexLock lock(&mutex_);
      RecordBackgroundError(
          Status::IOError("main_edit_apply affinity", std::to_string(error)));
    }
  }
  for (;;) {
    {
      std::unique_lock lock(main_edit_apply_mu_);
      main_edit_apply_cv_.wait(lock, [this] {
        return main_edit_apply_exit_.load(std::memory_order_acquire) ||
               main_edit_apply_wakeup_;
      });
      main_edit_apply_wakeup_ = false;
    }
    {
      MutexLock lock(&mutex_);
      const auto start = enable_compaction_trace_
                             ? std::chrono::steady_clock::now()
                             : std::chrono::steady_clock::time_point{};
      const bool had_edit = ApplyAndLogPendingEdit();
      if (enable_compaction_trace_ && had_edit) {
        const auto elapsed = std::chrono::steady_clock::now() - start;
        elsm_bg_edit_count_.fetch_add(1, std::memory_order_relaxed);
        elsm_bg_edit_micros_.fetch_add(
            std::chrono::duration_cast<std::chrono::microseconds>(elapsed)
                .count(),
            std::memory_order_relaxed);
      }
      if (had_edit && !shutting_down_ && bg_error_.ok() &&
          !storage_failover_frozen_) {
        MaybeScheduleCompaction();
      }
    }
    if (main_edit_apply_exit_.load(std::memory_order_acquire) &&
        !HasPendingEdit())
      return;
  }
}

void DBImpl::StartOrderedApplyWorker() {
  mutex_.AssertHeld();
  if (ordered_apply_started_.load(std::memory_order_relaxed) ||
      (type != kClient)) {
    return;
  }
  ordered_apply_thread_ = std::thread(&DBImpl::OrderedApplyLoop, this);
  ordered_apply_started_.store(true, std::memory_order_release);
  StartRemotePinReleaseWorker();
  WakeOrderedApplyWorker();
}

void DBImpl::WakeOrderedApplyWorker() {
  if (!ordered_apply_started_.load(std::memory_order_acquire)) {
    return;
  }
  // Sticky flag: a wakeup published between the worker's drain and its next
  // wait is still observed by the predicate, so no ordered edit can be left
  // queued with the worker asleep.
  {
    std::lock_guard<std::mutex> lk(ordered_apply_mu_);
    ordered_apply_wakeup_.store(true, std::memory_order_release);
  }
  ordered_apply_cv_.notify_one();
}

void DBImpl::OrderedApplyLoop() {
  pthread_setname_np(pthread_self(), "ordered_apply");
  for (;;) {
    {
      std::unique_lock<std::mutex> lk(ordered_apply_mu_);
      ordered_apply_cv_.wait(lk, [this] {
        return ordered_apply_exit_.load(std::memory_order_acquire) ||
               ordered_apply_wakeup_.load(std::memory_order_acquire);
      });
      ordered_apply_wakeup_.store(false, std::memory_order_release);
      if (ordered_apply_exit_.load(std::memory_order_acquire)) {
        return;
      }
    }

    // Blocking acquire, unlike the RPC handlers: ordered apply is the only
    // way wm+1 ever advances on a follower/copy, so it must not depend on
    // winning a try_lock against flush or data-block copying.
    MutexLock l(&mutex_);
    while (ApplyAndLogPendingEdit()) {
    }
    MaybeScheduleCompaction();
  }
}

void DBImpl::EnsureOrderedOutboxLocked(
    std::unique_ptr<VersionEditOutbox>& outbox) {
  if (!outbox) outbox = std::make_unique<VersionEditOutbox>();
}

void DBImpl::EnsureOrderedStreamLocked() {
  if (ordered_stream_ == nullptr) {
    ordered_stream_ = std::make_unique<VersionEditStream>();
    if (type == kClient) {
      StartOrderedApplyWorker();
    }
  }
}

namespace {
uint64_t MinOf(const std::map<int, uint64_t>& m) {
  uint64_t v = UINT64_MAX;
  for (auto& kv : m) v = std::min(v, kv.second);
  return v == UINT64_MAX ? 0 : v;
}
}  // namespace

uint64_t DBImpl::GetMinAckedWatermarkLocked() const {
  std::lock_guard lock(membership_live_mu_);
  return MinFollowerWatermark(
      last_broadcast_edit_id_, follower_propagation_, [this](size_t i) {
        return i < client_follower_node_ids_.size() &&
               explicit_live_followers_.contains(client_follower_node_ids_[i]);
      });
}

// Copy consumer group watermark.
uint64_t DBImpl::GetMinCopyAckedWatermarkLocked() const {
  return MinOf(copy_acked_watermark_);
}

void DBImpl::SetReplicationBatchSize(uint64_t batch_size) {
  replication_batch_size_.store(batch_size, std::memory_order_release);
}

void DBImpl::SetPostFailoverReplicationBatchSize(uint64_t batch_size) {
  post_failover_replication_batch_size_.store(batch_size,
                                              std::memory_order_release);
}

std::optional<Status> DBImpl::PollReplicationLocked() {
  mutex_.AssertHeld();
  if (storage_failover_frozen_)
    return Status::UnavailableView("storage frozen");
  if (!bg_error_.ok()) return bg_error_;
  FlushPendingCopyBatchLocked();
  bool copies_applied = true;
  if (ordered_outbox_copy_) {
    const auto owners = SnapshotSlotOwners();
    for (const auto& owner : *owners) {
      const auto applied = copy_acked_watermark_.find(owner.slot);
      if (applied == copy_acked_watermark_.end() ||
          applied->second < ordered_outbox_copy_->NextEditId() - 1) {
        copies_applied = false;
        break;
      }
    }
  }
  if (!active_copy_sync_.empty() || copy_sync_batches_.load() ||
      pending_edit_count_.load() || active_edit_appliers_ ||
      !staged_add_l0_by_slot_.empty() || copy_sync_staged_.load() ||
      GetMinAckedWatermarkLocked() < last_broadcast_edit_id_ ||
      !copies_applied) {
    MaybeScheduleCompaction();
    return std::nullopt;
  }
  ha_failover_scale_.Reset();
  return Status::OK();
}

void DBImpl::FlushPendingReplicationAndWait() {
  if (type != kMain) return;

  MutexLock lock(&mutex_);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  while (bg_error_.ok()) {
    auto status = PollReplicationLocked();
    if (status) {
      if (!status->ok()) RecordBackgroundError(*status);
      break;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      RecordBackgroundError(Status::IOError("replication drain timed out"));
      break;
    }
    background_work_finished_signal_.WaitUntil(
        std::min(deadline, now + std::chrono::milliseconds(20)));
  }
}

void DBImpl::FlushPendingCopyBatchLocked() {
  mutex_.AssertHeld();
  const size_t pending_files =
      new_files_unitl_last_sync.size() + deleted_files_until_last_sync.size();
  if (pending_files == 0 ||
      storage_failover_frozen_.load(std::memory_order_acquire))
    return;

  auto* batch = new CopySyncBatch;
  batch->shutting_down_sync = shutting_down_.load(std::memory_order_acquire);
  batch->flush_after_failover =
      std::exchange(copy_sync_flush_after_failover_, false);
  if (batch->flush_after_failover) {
    thread_safe_print::ThreadSafePrintLine(
        "storage_failover copy_sync flush after failover files=",
        pending_files);
    thread_safe_print::FaTs("copy_sync_flush_enter", " files=", pending_files,
                            " l0=", versions_->NumLevelFiles(0),
                            " type=", static_cast<int>(type));
    spdk_env::DumpFaCqErrSummary("copy_sync_flush_enter");
  } else if (batch->shutting_down_sync) {
    thread_safe_print::ThreadSafePrintLine("shutting down, sync");
  } else {
    thread_safe_print::ThreadSafePrintLine("sync version");
  }

  for (auto& file : new_files_unitl_last_sync) {
    if (deleted_files_until_last_sync.erase({file.first, file.second.number}) ==
        0) {
      batch->new_files.emplace_back(std::move(file));
    }
  }
  batch->deleted_files = std::move(deleted_files_until_last_sync);
  new_files_unitl_last_sync.clear();
  deleted_files_until_last_sync.clear();
  ha_failover_scale_.Reset();
  batch->version = versions_->DurableVersion();
  batch->version->Ref();
  EnqueueCopySyncBatch(batch);
  copy_sync_staged_.store(false, std::memory_order_relaxed);
}

AddL0Arg DBImpl::MakeAddL0Request(const VersionEditLight& vel,
                                  const SourceTableFlush& flush,
                                  uint64_t stream_epoch, int slot,
                                  uint64_t owner_epoch) {
  AddL0Arg arg;
  VersionEditLightToPb(vel, arg.mutable_vel(), true);
  arg.set_from_which_node(flush.source_index);
  arg.set_from_which_mem(flush.key.mem_seq);
  arg.set_config_epoch(flush.config_epoch);
  arg.set_source_boot_inc(flush.key.source_boot_inc);
  arg.set_stream_epoch(stream_epoch);
  arg.set_target_slot(slot);
  arg.set_owner_epoch(owner_epoch);
  return arg;
}

bool DBImpl::StagedAddL0Obligation::Delivered(const grpc::Status& status,
                                              uint64_t reply_epoch,
                                              uint64_t owner_epoch) {
  return status.ok() && owner_epoch != 0 && reply_epoch == owner_epoch;
}

void DBImpl::StagedAddL0Obligation::BindCoveringEdit(
    const OrderedVersionEdit& edit) {
  if (covering_copy_edit_id != 0 || edit.edit_id < bound_copy_edit_id) return;
  const uint64_t number = vel.new_files_.front().second.number;
  if (std::any_of(edit.payload.new_files_.begin(),
                  edit.payload.new_files_.end(), [number](const auto& file) {
                    return file.second.number == number;
                  })) {
    covering_copy_edit_id = edit.edit_id;
    covering_copy_state = SlotAddL0ObligationState::kDurable;
  } else if (edit.payload.deleted_files_.contains({0, number})) {
    covering_copy_edit_id = edit.edit_id;
  }
}

bool DBImpl::StagedAddL0Obligation::SupersededBy(
    uint64_t applied_watermark) const {
  return covering_copy_edit_id != 0 &&
         covering_copy_edit_id <= applied_watermark;
}

void DBImpl::StagedAddL0Obligation::Stage(
    std::deque<StagedAddL0Obligation>* queue, StagedAddL0Obligation work) {
  work.pinned_version->Ref();
  queue->push_back(std::move(work));
}

void DBImpl::StagedAddL0Obligation::TakeSuperseded(
    std::deque<StagedAddL0Obligation>* queue, uint64_t watermark,
    std::vector<StagedAddL0Obligation>* released) {
  std::erase_if(*queue, [&](auto& work) {
    if (!work.SupersededBy(watermark)) return false;
    released->push_back(std::move(work));
    return true;
  });
}

void DBImpl::StageOrDeliverAddL0(const std::vector<SlotOwnerPeer>& peers,
                                 const VersionEditLight& vel,
                                 uint64_t stream_epoch,
                                 const SourceTableFlush& flush) {
  mutex_.AssertHeld();
  if (peers.empty()) return;
  Version* version = versions_->current();
  version->Ref();
  const int source = source_copy_;
  const uint64_t bound =
      ordered_outbox_copy_ ? ordered_outbox_copy_->NextEditId() : 0;
  std::vector<bool> queued;
  queued.reserve(peers.size());
  for (const auto& peer : peers)
    queued.push_back(staged_add_l0_by_slot_.contains(peer.slot));

  using Call = AsyncClientCallBaseWithType<AddL0Reply>;
  std::vector<std::unique_ptr<Call>> calls(peers.size());
  std::vector<AddL0Arg> requests;
  requests.reserve(peers.size());
  mutex_.Unlock();
  auto common = MakeAddL0Request(vel, flush, stream_epoch, -1, 0);
  for (const auto& peer : peers) {
    auto& request = requests.emplace_back(common);
    request.set_target_slot(peer.slot);
    request.set_owner_epoch(peer.owner_epoch);
  }
  for (size_t i = 0; i < peers.size(); ++i) {
    const auto& peer = peers[i];
    if (queued[i] || peer.owner_epoch == 0 || peer.client == nullptr ||
        !IsComputeNodeExplicitlyLive(peer.owner_node_id))
      continue;
    calls[i] = peer.client->CallAsync<AddL0Arg, AddL0Reply>(
        &XzxzServiceTest::Stub::PrepareAsyncAddL0, requests[i], nullptr,
        nullptr, {std::chrono::system_clock::now() + std::chrono::seconds(5)});
  }

  for (size_t i = 0; i < peers.size(); ++i) {
    const auto& peer = peers[i];
    if (calls[i] != nullptr) {
      calls[i]->Wait();
      if (StagedAddL0Obligation::Delivered(
              *calls[i]->GetStatus(),
              calls[i]->GetReplyConstRef().owner_epoch(), peer.owner_epoch)) {
        SettleSourceTableSlot(peer.slot, flush.source_index, flush.key.mem_seq,
                              flush.config_epoch, flush.key.source_boot_inc,
                              SlotAddL0ObligationState::kDurable);
        continue;
      }
    }
    StagedAddL0Obligation obligation{vel,
                                     flush.source_index,
                                     flush.key.mem_seq,
                                     flush.key.source_boot_inc,
                                     flush.config_epoch,
                                     stream_epoch,
                                     bound,
                                     version,
                                     {},
                                     0,
                                     peer.slot};
    if (spdk_env_ != nullptr && spdk_env_->GetZookeeperClient() != nullptr) {
      const auto& meta = vel.gc_meta;
      const uint64_t pool = spdk_env_->GetPoolIncarnation(source);
      auto gc_slot = GetOrCreateGcSlot(pool, source);
      const auto name = VersionBlockGcSlot::CopyHoldName(
          peer.slot, stream_epoch, "staged-addl0",
          vel.new_files_.front().second.number,
          LocalProcessIdentity().boot_inc);
      const auto admission =
          gc_slot == nullptr
              ? Status::IOError("staged AddL0 GC source unavailable")
              : (meta.pool_incarnation == pool && meta.slot_id == source
                     ? gc_slot->AcquireOpHold(name, meta.vt_seq)
                     : gc_slot->AcquireOpHoldAtCurrentFloor(name));
      if (admission.ok()) {
        obligation.gc_holds.emplace_back(std::move(gc_slot),
                                         std::vector<std::string>{name});
      } else {
        thread_safe_print::ThreadSafePrintLineToStdErr(admission.ToString());
      }
    }
    bool removed = false;
    {
      MutexLock lock(&mutex_);
      const auto owners = SnapshotSlotOwners();
      removed = std::none_of(
          owners->begin(), owners->end(),
          [&](const auto& owner) { return owner.slot == peer.slot; });
      if (!removed) {
        StagedAddL0Obligation::Stage(&staged_add_l0_by_slot_[peer.slot],
                                     std::move(obligation));
      }
    }
    if (removed) {
      SettleSourceTableSlot(peer.slot, flush.source_index, flush.key.mem_seq,
                            flush.config_epoch, flush.key.source_boot_inc,
                            SlotAddL0ObligationState::kSuperseded);
      ReleaseReplicaGcHolds(std::move(obligation.gc_holds), false);
      continue;
    }
    const auto owners = SnapshotSlotOwners();
    const auto current = std::find_if(
        owners->begin(), owners->end(),
        [&](const auto& owner) { return owner.slot == peer.slot; });
    if (current != owners->end() &&
        (queued[i] || current->owner_epoch != peer.owner_epoch) &&
        IsComputeNodeExplicitlyLive(current->owner_node_id)) {
      const auto replayed = ReplayStagedAddL0(*current);
      if (!replayed.ok())
        thread_safe_print::ThreadSafePrintLineToStdErr(replayed.ToString());
    }
  }
  mutex_.Lock();
  version->Unref();
}

Status DBImpl::ReplayStagedAddL0(const SlotOwnerPeer& owner) {
  std::lock_guard delivery(staged_add_l0_replay_mu_);
  for (;;) {
    AddL0Arg request;
    RpcObjectHandle pin;
    uint64_t file_number;
    {
      MutexLock lock(&mutex_);
      const auto slot = staged_add_l0_by_slot_.find(owner.slot);
      if (slot == staged_add_l0_by_slot_.end()) return Status::OK();
      const auto& work = slot->second.front();
      file_number = work.vel.new_files_.front().second.number;
      const SourceTableFlush flush{
          {0, work.source_boot_inc, work.from_which_mem},
          work.from_which_node,
          work.config_epoch};
      request = MakeAddL0Request(work.vel, flush, work.stream_epoch, owner.slot,
                                 owner.owner_epoch);
      if (work.covering_copy_edit_id != 0 && ordered_outbox_copy_ != nullptr) {
        request.set_superseding_copy_edit_id(work.covering_copy_edit_id);
        request.set_copy_outbox_epoch(ordered_outbox_copy_->Epoch());
      }
      pin = PinVersionLocked(work.pinned_version);
    }
    auto unpin = gsl::finally([&] { UnrefPinnedVersion(pin); });
    if (!IsComputeNodeExplicitlyLive(owner.owner_node_id)) {
      return Status::Aborted("staged AddL0 destination retired");
    }
    AddL0Reply reply;
    if (owner.owner_node_id ==
        self_compute_id_.load(std::memory_order_relaxed)) {
      if (auto local = GetReplicaSlotOwner(owner.slot))
        local->HandleAddL0(request, &reply);
    } else if (owner.client != nullptr) {
      const auto call = owner.client->CallSync<AddL0Arg, AddL0Reply>(
          &XzxzServiceTest::Stub::AddL0, request,
          {std::chrono::system_clock::now() + std::chrono::seconds(5)});
      if (call->GetStatus()->ok()) call->GetReplyMove(reply);
    }
    if (reply.owner_epoch() == 0 || reply.owner_epoch() != owner.owner_epoch) {
      return Status::Aborted("replacement slot rejected staged AddL0");
    }
    std::vector<StagedAddL0Obligation> released;
    {
      MutexLock lock(&mutex_);
      auto slot = staged_add_l0_by_slot_.find(owner.slot);
      if (slot != staged_add_l0_by_slot_.end() && !slot->second.empty() &&
          slot->second.front().vel.new_files_.front().second.number ==
              file_number) {
        released.push_back(std::move(slot->second.front()));
        slot->second.pop_front();
        if (slot->second.empty()) staged_add_l0_by_slot_.erase(slot);
      }
    }
    ReleaseStagedAddL0(std::move(released), true);
  }
}

void DBImpl::AcknowledgeCopyWatermarkLocked(
    int slot, uint64_t watermark,
    std::vector<StagedAddL0Obligation>* released) {
  mutex_.AssertHeld();
  copy_acked_watermark_[slot] =
      std::max(copy_acked_watermark_[slot], watermark);
  auto queue = staged_add_l0_by_slot_.find(slot);
  if (queue == staged_add_l0_by_slot_.end()) return;
  StagedAddL0Obligation::TakeSuperseded(&queue->second, watermark, released);
  if (queue->second.empty()) staged_add_l0_by_slot_.erase(queue);
}

void DBImpl::ReleaseStagedAddL0(std::vector<StagedAddL0Obligation> released,
                                bool add_l0_delivered) {
  for (auto& work : released) {
    if (!add_l0_delivered) {
      RetireMemReplicaForSlot(work.target_slot, work.from_which_node,
                              work.from_which_mem, work.config_epoch,
                              work.source_boot_inc);
    }
    SettleSourceTableSlot(work.target_slot, work.from_which_node,
                          work.from_which_mem, work.config_epoch,
                          work.source_boot_inc,
                          add_l0_delivered ? SlotAddL0ObligationState::kDurable
                                           : work.covering_copy_state);
    {
      MutexLock lock(&mutex_);
      work.pinned_version->Unref();
    }
    ReleaseReplicaGcHolds(std::move(work.gc_holds), false);
  }
}

void DBImpl::SettleSourceTableSlot(int slot, int source_index, uint64_t mem_seq,
                                   uint64_t config_epoch,
                                   uint64_t source_boot_inc,
                                   SlotAddL0ObligationState state) {
  if (mem_seq == 0 || source_index < 0 ||
      source_index >= static_cast<int>(compute_node_ids_.size()))
    return;
  const SourceTableKey key{compute_node_ids_[source_index], source_boot_inc,
                           mem_seq};
  {
    MutexLock lock(&mutex_);
    if (!versions_->SettleSourceTableSlot(key, slot, state)) return;
  }
  RetireSettledSourceTable({key, source_index, config_epoch, false});
}

void DBImpl::RetireSettledSourceTable(const SourceTableFlush& flush) {
  RetireMemReplicaForSlot(kAllMemReplicaSlots, flush.source_index,
                          flush.key.mem_seq, flush.config_epoch,
                          flush.key.source_boot_inc);
}

void DBImpl::RetrySourceTableRetirementsLocked() {
  if (retry_source_table_retirements_.empty()) return;
  std::vector<SourceTableFlush> retry;
  const auto& completions = versions_->SourceTableCompletions();
  for (const auto& key : retry_source_table_retirements_) {
    const auto entry = completions.find(key);
    if (entry == completions.end() || entry->second.replica_config_epoch == 0 ||
        std::any_of(entry->second.slot_obligations.begin(),
                    entry->second.slot_obligations.end(), [](const auto& slot) {
                      return slot.second == SlotAddL0ObligationState::kPending;
                    }))
      continue;
    const auto source = std::find(compute_node_ids_.begin(),
                                  compute_node_ids_.end(), key.source_node_id);
    if (source != compute_node_ids_.end()) {
      retry.push_back({key,
                       static_cast<int>(source - compute_node_ids_.begin()),
                       entry->second.replica_config_epoch});
    }
  }
  retry_source_table_retirements_.clear();
  mutex_.Unlock();
  for (const auto& flush : retry) RetireSettledSourceTable(flush);
  mutex_.Lock();
}

void DBImpl::TakeRemovedAddL0Locked(
    const SlotOwners& owners, std::vector<StagedAddL0Obligation>* released) {
  for (auto it = staged_add_l0_by_slot_.begin();
       it != staged_add_l0_by_slot_.end();) {
    if (std::any_of(owners.begin(), owners.end(), [&](const auto& owner) {
          return owner.slot == it->first;
        })) {
      ++it;
      continue;
    }
    auto& queue = it->second;
    for (auto& work : queue) {
      work.covering_copy_state = SlotAddL0ObligationState::kSuperseded;
    }
    std::move(queue.begin(), queue.end(), std::back_inserter(*released));
    it = staged_add_l0_by_slot_.erase(it);
  }
}

void DBImpl::ClearStagedAddL0() {
  decltype(staged_add_l0_by_slot_) remaining;
  {
    MutexLock lock(&mutex_);
    remaining.swap(staged_add_l0_by_slot_);
    for (auto& [slot, queue] : remaining) {
      for (auto& work : queue) work.pinned_version->Unref();
    }
  }
  for (auto& [slot, queue] : remaining) {
    for (auto& work : queue)
      ReleaseReplicaGcHolds(std::move(work.gc_holds), false);
  }
}

void DBImpl::StartCopySyncWorker() {
  if (copy_sync_started_) return;
  copy_sync_started_ = true;
  copy_sync_thread_ = std::thread(&DBImpl::CopySyncLoop, this);
}

void DBImpl::EnqueueCopySyncBatch(CopySyncBatch* batch) {
  StartCopySyncWorker();
  batch->epoch = storage_failover_epoch_.load(std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lk(copy_sync_mu_);
    copy_sync_queue_.push_back(batch);
    copy_sync_batches_.fetch_add(1, std::memory_order_relaxed);
  }
  copy_sync_cv_.notify_all();
}

void DBImpl::DropQueuedCopySyncBatches() {
  mutex_.AssertHeld();
  std::deque<CopySyncBatch*> dropped;
  {
    std::lock_guard<std::mutex> lk(copy_sync_mu_);
    dropped.swap(copy_sync_queue_);
    copy_sync_batches_.fetch_sub(dropped.size(), std::memory_order_relaxed);
  }
  copy_sync_cv_.notify_all();
  if (!dropped.empty()) {
    thread_safe_print::ThreadSafePrintLine(
        "storage_failover drop queued copy_sync count=", dropped.size());
  }
  for (CopySyncBatch* batch : dropped) {
    if (batch->version != nullptr) {
      batch->version->Unref();
      batch->version = nullptr;
    }
    delete batch;
  }
}

void DBImpl::RunCopySyncBatch(CopySyncBatch* batch) {
  const bool flush_after_failover = batch->flush_after_failover;
  if (flush_after_failover ||
      g_fa_copy_sync_run.exchange(false, std::memory_order_relaxed)) {
    thread_safe_print::FaTs(
        "copy_sync_run_enter", " failover_flush=", flush_after_failover ? 1 : 0,
        " files=", batch->new_files.size(), " type=", static_cast<int>(type));
  }
  sync_signal.Wait();

  mutex_.Lock();
  const uint64_t batch_epoch = batch->epoch;
  if (!bg_error_.ok() ||
      storage_failover_frozen_.load(std::memory_order_relaxed) ||
      batch_epoch != storage_failover_epoch_.load(std::memory_order_relaxed)) {
    if (batch->version != nullptr) {
      batch->version->Unref();
      batch->version = nullptr;
    }
    mutex_.Unlock();
    // Wait() already took the pipeline token. Freeze/Apply also Notify; a
    // binary extra Notify is a no-op if they already have, and unblocks
    // the next batch if this Wait consumed the only token.
    sync_signal.Notify();
    if (flush_after_failover) {
      thread_safe_print::FaTs("copy_sync_run_done", " skipped=1",
                              " type=", static_cast<int>(type));
    }
    return;
  }
  sync_ok_node_cnt = 0;

  VersionEditLight vel;
  vel.deleted_files_ = std::move(batch->deleted_files);
  vel.new_files_ = std::move(batch->new_files);

  const auto owners = SnapshotSlotOwners();
  const int copy_n = CopyRpcFanout(owners->size());
  if (copy_n == 0) {
    batch->version->Unref();
    batch->version = nullptr;
    mutex_.Unlock();
    sync_signal.Notify();
    return;
  }
  std::vector peers(owners->begin(), owners->begin() + copy_n);
  const auto source_gc_meta = batch->version->GcMeta();
  vel.gc_meta = source_gc_meta;
  const int source_copy = source_copy_;
  EnsureOrderedOutboxLocked(ordered_outbox_copy_);
  const uint64_t stream_epoch = ordered_outbox_copy_->Epoch();
  const uint64_t edit_id = ordered_outbox_copy_->NextEditId();
  mutex_.Unlock();

  ReplicaGcHolds holds;
  auto release_holds =
      gsl::finally([&] { ReleaseReplicaGcHolds(std::move(holds)); });
  Status admission;
  if (spdk_env_->GetZookeeperClient() != nullptr) {
    std::map<int, std::vector<std::string>> source_holds;
    for (const auto& peer : peers) {
      const auto name = VersionBlockGcSlot::CopyHoldName(
          peer.slot, stream_epoch, "sync", edit_id, 1);
      for (int source : ReplicaCopySourceSlots(peer.slot, source_copy)) {
        source_holds[source].push_back(name);
      }
    }
    for (auto& [source, names] : source_holds) {
      const auto pool = spdk_env_->GetPoolIncarnation(source);
      auto gc_slot = GetOrCreateGcSlot(pool, source);
      if (gc_slot == nullptr) {
        admission = Status::IOError("copy sync GC source unavailable");
      } else if (source == source_copy) {
        if (source_gc_meta.slot_id != source ||
            source_gc_meta.pool_incarnation != pool) {
          admission =
              Status::Aborted("copy sync source GC version crossed rebind");
        } else {
          std::vector<std::pair<std::string, uint64_t>> exact;
          exact.reserve(names.size());
          for (const auto& name : names) {
            exact.emplace_back(name, source_gc_meta.vt_seq);
          }
          admission = gc_slot->AcquireOpHoldsBatch(exact);
        }
      } else {
        admission = gc_slot->AcquireOpHoldsAtCurrentFloorBatch(names);
      }
      if (!admission.ok()) break;
      holds.emplace_back(std::move(gc_slot), std::move(names));
    }
  }
  std::unique_lock delivery(staged_add_l0_replay_mu_);
  mutex_.Lock();
  const bool stale =
      storage_failover_frozen_.load(std::memory_order_relaxed) ||
      batch_epoch != storage_failover_epoch_.load(std::memory_order_relaxed);
  OrderedVersionEdit ordered_for_copy;
  if (admission.ok() && !stale) {
    if (ordered_outbox_copy_->Epoch() != stream_epoch ||
        ordered_outbox_copy_->NextEditId() != edit_id) {
      admission = Status::IOError("copy outbox changed during GC admission");
    } else {
      const auto current_owners = SnapshotSlotOwners();
      for (auto& peer : peers) {
        const auto current = std::find_if(
            current_owners->begin(), current_owners->end(),
            [&](const auto& owner) { return owner.slot == peer.slot; });
        if (current == current_owners->end()) {
          admission =
              Status::IOError("copy target changed during GC admission");
          break;
        }
        peer = *current;
      }
    }
    if (admission.ok())
      admission = ordered_outbox_copy_->Append(vel, &ordered_for_copy);
  }
  if (admission.ok() && !stale) {
    for (auto& [slot, queue] : staged_add_l0_by_slot_) {
      for (auto& work : queue) work.BindCoveringEdit(ordered_for_copy);
    }
  }
  delivery.unlock();
  if (!admission.ok() || stale) {
    if (!admission.ok() && !stale) RecordBackgroundError(admission);
    batch->version->Unref();
    batch->version = nullptr;
    mutex_.Unlock();
    sync_signal.Notify();
    return;
  }

  PendingObsoleteEdit pending;
  pending.edit_id = ordered_for_copy.edit_id;
  pending.deleted_file_numbers.reserve(vel.deleted_files_.size());
  for (const auto& [level, number] : vel.deleted_files_) {
    pending.deleted_file_numbers.push_back(number);
  }
  pending_obsolete_edits_copy_.push_back(std::move(pending));

  auto* wait = new CopySyncWait;
  wait->version = std::exchange(batch->version, nullptr);
  wait->gc_holds = std::move(holds);
  for (const auto& peer : peers) {
    wait->pending_slots.emplace(peer.slot, peer.owner_epoch);
  }
  const RpcObjectHandle copy_sync =
      rpc_objects_.Register(wait, RpcObjectKind::kCopySync);
  active_copy_sync_ = copy_sync;
  active_copy_edit_id_ = ordered_for_copy.edit_id;
  copy_sync_awaiting_ack_.store(true, std::memory_order_relaxed);
  mutex_.Unlock();

  SyncVersionArg arg;
  RpcObjectHandleToPb(copy_sync, arg.mutable_copy_sync());
  arg.set_source_copy(source_copy);
  OrderedVersionEditToPb(ordered_for_copy, arg.mutable_ordered_edit(), true);
  std::vector<SyncVersionArg> peer_args(copy_n, arg);
  std::vector<std::unique_ptr<AsyncClientCallBaseWithType<SyncVersionReply>>>
      gf(copy_n);
  std::vector<uint64_t> copy_wm(copy_n, 0);
  bool copy_gap = false;
  for (int i = 0; i < copy_n; ++i) {
    if (!IsComputeNodeExplicitlyLive(peers[i].owner_node_id)) continue;
    auto* this_client = peers[i].client;
    peer_args[i].set_target_slot(peers[i].slot);
    peer_args[i].set_owner_epoch(peers[i].owner_epoch);
    XzGrpcAttemptOptions opts;
    opts.deadline = std::chrono::system_clock::now() + std::chrono::seconds(15);
    gf[i] = this_client->CallAsync<SyncVersionArg, SyncVersionReply>(
        &XzxzServiceTest::Stub::PrepareAsyncSyncVersion, peer_args[i], nullptr,
        nullptr, opts);
  }

  for (size_t i = 0; i < gf.size(); ++i) {
    if (!gf[i]) continue;
    gf[i]->Wait();
    if (!gf[i]->GetStatus()->ok()) continue;
    const auto& reply = gf[i]->GetReplyConstRef();
    const bool valid_owner = reply.owner_epoch() == peers[i].owner_epoch;
    const uint64_t target = ordered_for_copy.edit_id;
    if (valid_owner && (reply.applied_watermark() >= target ||
                        reply.accepted_edit_id() >= target)) {
      copy_wm[i] = reply.applied_watermark();
    } else if (valid_owner) {
      copy_gap = true;
    }
  }
  mutex_.Lock();
  const auto current_owners = SnapshotSlotOwners();
  const bool cancel_copy =
      storage_failover_frozen_.load(std::memory_order_relaxed) ||
      batch_epoch != storage_failover_epoch_.load(std::memory_order_relaxed);
  if (copy_gap && !cancel_copy) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "copy stream gap detected, edit:", ordered_for_copy.edit_id);
    RecordBackgroundError(Status::Corruption("copy ordered stream gap"));
  }
  if (cancel_copy) {
    mutex_.Unlock();
    return;
  }
  std::vector<StagedAddL0Obligation> released;
  for (int i = 0; i < copy_n; ++i) {
    if (copy_wm[i] > 0) {
      const int slot = peers[i].slot;
      if (std::none_of(current_owners->begin(), current_owners->end(),
                       [&](const auto& current) {
                         return current.slot == slot &&
                                current.owner_epoch == peers[i].owner_epoch;
                       }))
        continue;
      AcknowledgeCopyWatermarkLocked(slot, copy_wm[i], &released);
    }
  }
  {
    uint64_t min_copy_wm = GetMinCopyAckedWatermarkLocked();
    ordered_outbox_copy_->TruncateUpTo(min_copy_wm);
  }

  if (batch->shutting_down_sync) {
    mutex_.Unlock();
    sync_signal.Wait();
    sync_signal.Notify();
    mutex_.Lock();
    thread_safe_print::ThreadSafePrintLine("shutting down sync ok");
  }
  mutex_.Unlock();
  ReleaseStagedAddL0(std::move(released));
  if (flush_after_failover) {
    thread_safe_print::FaTs("copy_sync_run_done",
                            " type=", static_cast<int>(type));
    spdk_env::DumpFaCqErrSummary("copy_sync_run_done");
  }
}

void DBImpl::CopySyncLoop() {
  for (;;) {
    CopySyncBatch* batch = nullptr;
    {
      std::unique_lock<std::mutex> lk(copy_sync_mu_);
      copy_sync_cv_.wait(
          lk, [&] { return copy_sync_exit_ || !copy_sync_queue_.empty(); });
      if (copy_sync_exit_ && copy_sync_queue_.empty()) {
        return;
      }
      batch = copy_sync_queue_.front();
      copy_sync_queue_.pop_front();
    }
    RunCopySyncBatch(batch);
    delete batch;
    copy_sync_batches_.fetch_sub(1, std::memory_order_relaxed);
    copy_sync_cv_.notify_all();
  }
}

void DBImpl::InitFollowerPropagationWatermarks(uint64_t watermark) {
  mutex_.AssertHeld();
  assert(!propagation_cq_);
  follower_propagation_.clear();
  follower_propagation_.resize(options_.client_cnt);
  for (auto& follower : follower_propagation_) {
    follower.progress = FollowerEditProgress(watermark);
  }
  last_broadcast_edit_id_ = watermark;
}

void DBImpl::StartPropagationWorker() {
  mutex_.AssertHeld();
  if (propagation_cq_ || propagation_exit_) return;
  assert(follower_propagation_.size() == grpc_to_client_node.size());
  for (size_t i = 0; i < follower_propagation_.size(); ++i) {
    follower_propagation_[i].cancellation = &XzGrpcRegisterPeer(
        std::string(options_.client_rpc_server_ip[i]) + ":" +
        std::to_string(options_.client_rpc_server_port[i]));
  }
  propagation_cq_ = std::make_unique<grpc::CompletionQueue>();
  propagation_thread_ = std::thread(&DBImpl::PropagationLoop, this);
}

void DBImpl::WakePropagationLocked() {
  mutex_.AssertHeld();
  if (!propagation_cq_ || propagation_wake_pending_ || propagation_exit_)
    return;
  propagation_wake_pending_ = true;
  propagation_wake_.Set(propagation_cq_.get(), std::chrono::system_clock::now(),
                        &propagation_wake_);
}

void DBImpl::StopPropagationLocked() {
  mutex_.AssertHeld();
  WakePropagationLocked();
  propagation_exit_ = true;
  for (auto& follower : follower_propagation_) follower.CancelIfOffline(false);
}

void DBImpl::UpdateFollowerPropagationLocked() {
  mutex_.AssertHeld();
  for (size_t i = 0; i < follower_propagation_.size(); ++i) {
    auto& follower = follower_propagation_[i];
    follower.CancelIfOffline(IsComputeFollowerLive(i));
  }
  const uint64_t min_wm = GetMinAckedWatermarkLocked();
  if (ordered_outbox_) ordered_outbox_->TruncateUpTo(min_wm);
  ordered_edit_inflight_.store(last_broadcast_edit_id_ - min_wm,
                               std::memory_order_relaxed);
  commit_window_cv_.notify_all();
}

bool DBImpl::IsComputeFollowerLive(size_t client_idx) const {
  if (client_idx >= client_follower_node_ids_.size()) {
    return false;
  }
  return IsComputeNodeExplicitlyLive(client_follower_node_ids_[client_idx]);
}

bool DBImpl::IsComputeNodeExplicitlyLive(uint32_t node_id) const {
  if (type == kMain &&
      node_id == self_compute_id_.load(std::memory_order_relaxed)) {
    return true;
  }
  std::lock_guard lock(membership_live_mu_);
  return explicit_live_followers_.contains(node_id);
}

void DBImpl::PropagationLoop() {
  BIND_TO_NUMA_1();
  pthread_setname_np(pthread_self(), "ordered_edits");
  using Clock = std::chrono::steady_clock;
  using Call = AsyncClientCallBaseWithType<ReportVersionEditPbReply>;
  std::map<uint64_t, ReportVersionEditPbArg> requests;
  auto& cq = *propagation_cq_;

  for (;;) {
    const auto now = Clock::now();
    auto next_retry = Clock::time_point::max();
    uint64_t min_wm;
    {
      MutexLock lock(&mutex_);
      if (propagation_exit_) {
        cq.Shutdown();
        break;
      }
      min_wm = GetMinAckedWatermarkLocked();
    }
    requests.erase(requests.begin(), requests.upper_bound(min_wm));
    for (size_t i = 0; i < follower_propagation_.size(); ++i) {
      auto& follower = follower_propagation_[i];
      std::vector<OrderedVersionEdit> missing;
      RpcObjectHandle handle;
      uint64_t target;
      auto request = requests.end();
      Call* call = nullptr;
      bool missing_history = false;
      {
        MutexLock lock(&mutex_);
        if (propagation_exit_ ||
            !follower.progress.CanSend(last_broadcast_edit_id_,
                                       IsComputeFollowerLive(i)))
          continue;
        if (follower.retry_at > now) {
          next_retry = std::min(next_retry, follower.retry_at);
          continue;
        }
        target = follower.progress.next_edit_id_to_send();
        handle = LookupRemotePin(target, i);
        request = requests.find(target);
        if (handle.empty() ||
            (request == requests.end() &&
             (!ordered_outbox_->GetEdits(target, target, &missing).ok() ||
              missing.empty()))) {
          follower.retry_at =
              now + std::chrono::milliseconds(kReservationHeartbeatMs);
          next_retry = std::min(next_retry, follower.retry_at);
          missing_history =
              !std::exchange(follower.missing_history_reported, true);
        } else {
          follower.missing_history_reported = false;
          follower.progress.Start();
          follower.call = std::make_unique<Call>();
          call = follower.call.get();
          call->rep_.context.set_deadline(
              std::chrono::system_clock::now() +
              std::chrono::milliseconds(kReservationHeartbeatMs));
        }
      }

      if (call == nullptr) {
        if (missing_history) {
          thread_safe_print::ThreadSafePrintLineToAllert(
              "ordered history unavailable for follower:",
              client_follower_node_ids_[i], " edit:", target);
        }
        continue;
      }
      if (request == requests.end()) {
        request = requests.try_emplace(target).first;
        OrderedVersionEditToPb(missing.front(),
                               request->second.mutable_ordered_edit(), true);
      }
      RpcObjectHandleToPb(handle, request->second.mutable_remote_version());
      auto& rpc = call->rep_;
      rpc.cancellation.Bind(*follower.cancellation, rpc.context);
      rpc.response_reader = grpc_to_client_node[i]
                                ->GetNextStub<kHighParallelChannelCnt>()
                                ->PrepareAsyncReportVersionEditPb(
                                    &rpc.context, request->second, &cq);
      rpc.response_reader->StartCall();
      rpc.response_reader->Finish(&rpc.reply, &rpc.status, &follower);
    }

    void* tag = nullptr;
    bool ok = false;
    if (next_retry == Clock::time_point::max()) {
      if (!cq.Next(&tag, &ok)) break;
    } else {
      const auto event = cq.AsyncNext(
          &tag, &ok,
          std::chrono::system_clock::now() + (next_retry - Clock::now()));
      if (event == grpc::CompletionQueue::TIMEOUT) continue;
      if (event == grpc::CompletionQueue::SHUTDOWN) break;
    }
    MutexLock lock(&mutex_);
    if (tag == &propagation_wake_) {
      propagation_wake_pending_ = false;
      continue;
    }
    auto& follower = *static_cast<FollowerPropagation*>(tag);
    const auto index =
        static_cast<size_t>(&follower - follower_propagation_.data());
    const uint64_t target = follower.progress.next_edit_id_to_send();
    const bool current = follower.progress.Finish();
    const auto& rpc = follower.call->rep_;
    if (current && ok && rpc.status.ok() && IsComputeFollowerLive(index)) {
      const auto applied =
          std::min(rpc.reply.applied_watermark(), last_broadcast_edit_id_);
      follower.progress.Ack(applied, rpc.reply.accepted_edit_id());
      UpdateFollowerPropagationLocked();
    }
    follower.call.reset();
    follower.retry_at = follower.progress.next_edit_id_to_send() == target
                            ? Clock::now() + std::chrono::milliseconds(50)
                            : Clock::time_point{};
  }

  void* tag;
  bool ok;
  while (cq.Next(&tag, &ok)) {
    if (tag != &propagation_wake_) {
      MutexLock lock(&mutex_);
      static_cast<FollowerPropagation*>(tag)->call.reset();
    }
  }
  ordered_edit_inflight_.store(0, std::memory_order_relaxed);
}

void DBImpl::NotifyOrderedReportWaiters(uint64_t applied_wm, bool drain_all) {
  std::vector<OrderedReportWaiter> ready;
  {
    std::lock_guard<std::mutex> lock(ordered_report_waiters_mu_);
    if (drain_all) {
      ready.swap(ordered_report_waiters_);
    } else {
      auto first_ready = std::partition(
          ordered_report_waiters_.begin(), ordered_report_waiters_.end(),
          [applied_wm](const OrderedReportWaiter& waiter) {
            return waiter.target_id > applied_wm;
          });
      ready.assign(std::make_move_iterator(first_ready),
                   std::make_move_iterator(ordered_report_waiters_.end()));
      ordered_report_waiters_.erase(first_ready, ordered_report_waiters_.end());
    }
  }
  for (auto& waiter : ready) {
    waiter.resp->set_applied_watermark(
        std::max(waiter.resp->applied_watermark(), applied_wm));
    waiter.completion();
  }
}

void DBImpl::CloseOrderedReportWaiters() {
  std::vector<OrderedReportWaiter> waiters;
  {
    std::lock_guard<std::mutex> lock(ordered_report_waiters_mu_);
    ordered_report_waiters_closed_ = true;
    waiters.swap(ordered_report_waiters_);
  }
  const uint64_t wm =
      ordered_stream_ != nullptr ? ordered_stream_->AppliedWatermark() : 0;
  for (auto& waiter : waiters) {
    waiter.resp->set_applied_watermark(
        std::max(waiter.resp->applied_watermark(), wm));
    waiter.completion();
  }
}

void DBImpl::HandleReportVersionEditPb(const ReportVersionEditPbArg& req,
                                       ReportVersionEditPbReply* resp,
                                       XzGrpcDeferredCompletion completion) {
  if (!req.has_ordered_edit() || req.ordered_edit().edit_id() == 0 ||
      ordered_stream_ == nullptr) {
    // §1.7: the unordered path was removed — a message without an ordered
    // edit has no applicable payload. Ack current state and alarm loudly.
    thread_safe_print::ThreadSafePrintLineToAllert(
        "report without ordered edit rejected");
    if (ordered_stream_ != nullptr) {
      resp->set_applied_watermark(ordered_stream_->AppliedWatermark());
    }
    completion();
    return;
  }
  OrderedVersionEdit oe;
  OrderedVersionEditFromPb(req.ordered_edit(), &oe,
                           internal_comparator_.user_comparator(),
                           versions_->L0BloomResolver());
  if (req.has_remote_version()) {
    oe.payload.remote_version = RpcObjectHandleFromPb(req.remote_version());
  }

  // Serialize receipt and registration with apply-failure notifications.
  std::unique_lock<std::mutex> lock(ordered_report_waiters_mu_);
  if (wait_main_.waiting.load() || oe.epoch != ordered_stream_->Epoch()) {
    lock.unlock();
    completion();
    return;
  }
  auto r = ordered_stream_->OnReceive(oe);
  resp->set_applied_watermark(r.watermark);
  resp->set_accepted_edit_id(r.accepted_id);
  bool enqueue = false;
  switch (r.action) {
    case VersionEditStream::Action::kEnqueue:
      enqueue = true;
      break;
    case VersionEditStream::Action::kDuplicate:
      enqueue = VersionEditStream::ShouldReenqueueOwnedPredecessor(oe.edit_id,
                                                                   r.watermark);
      break;
    case VersionEditStream::Action::kCacheFull:
    case VersionEditStream::Action::kCached:
    case VersionEditStream::Action::kDeferOwned:
      break;
  }

  bool deferred = false;
  const bool should_wait =
      r.watermark < oe.edit_id && r.accepted_id >= oe.edit_id;
  if (should_wait) {
    const uint64_t now_wm = ordered_stream_->AppliedWatermark();
    const bool closing = ordered_report_waiters_closed_ ||
                         shutting_down_.load(std::memory_order_acquire) ||
                         ordered_apply_exit_.load(std::memory_order_acquire);
    if (now_wm >= oe.edit_id || closing) {
      resp->set_applied_watermark(std::max(r.watermark, now_wm));
    } else {
      ordered_report_waiters_.push_back(
          {oe.edit_id, resp, std::move(completion)});
      deferred = true;
    }
  }
  for (auto& dropped : r.dropped_cache) {
    EnqueueRemotePinRelease(dropped.payload.remote_version);
  }
  if (r.action == VersionEditStream::Action::kCacheFull) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "ordered stream cache full, rejecting edit:", oe.edit_id);
  }
  if (enqueue) {
    auto* edit = new VersionEdit{};
    edit->deleted_files_ = std::move(oe.payload.deleted_files_);
    edit->new_files_ = std::move(oe.payload.new_files_);
    edit->remote_version = oe.payload.remote_version;
    edit->gc_meta = oe.payload.gc_meta;
    auto* arg = new LazyAppendLogArg{};
    arg->edit = edit;
    arg->has_ordered = true;
    arg->ordered_edit_id = oe.edit_id;
    EnqueuePendingEdit(arg);
  } else {
    WakeOrderedApplyWorker();
  }
  lock.unlock();
  if (!deferred) completion();
}
void DBImpl::ReleaseRemoteVersion(high_parallel_client_type* main,
                                  const RpcObjectHandle& remote_version) {
  if (remote_version.empty()) {
    return;
  }
  UnrefRemoteVersionArg arg;
  RpcObjectHandleToPb(remote_version, arg.mutable_remote_version());
  const auto call = XZ_GRPC_SYNC_CALL(main, UnrefRemoteVersion, arg);
  if (!call->GetStatus()->ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "UnrefRemoteVersion RPC failed:", call->GetStatus()->error_message());
  }
}

}  // namespace leveldb
