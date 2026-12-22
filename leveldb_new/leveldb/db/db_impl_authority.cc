// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/compaction_schedule.h"
#include "db/compaction_plan_digest.h"
#include "db/membership.h"
#include "db/planner_shard.h"
#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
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
#include "thread_safe_printx.h"
#include "util/mutexlock.h"
#include "util/coding.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xz_grpc_retry.h"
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
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

static const char kFailClosedMembership[] = "membership";
static const char kFailClosedZk[] = "zk";
static int FailClosedReasonCode(const char* reason) {
  if (reason == kFailClosedMembership) {
    return 1;
  }
  if (reason == kFailClosedZk) {
    return 2;
  }
  if (reason != nullptr) {
    return 3;
  }
  return 0;
}
uint64_t DBImpl::AllocateFileNumber(bool for_sstable) {
  mutex_.AssertHeld();
  return AllocateFileNumberImpl(for_sstable);
}

// The follower refill unlocks mutex_ around the lease RPC; the static
// analysis cannot model the unlock/relock pair, so this part of the
// allocation is excluded from it. Callers hold DBImpl::mutex_.
NO_THREAD_SAFETY_ANALYSIS
uint64_t DBImpl::AllocateFileNumberImpl(bool for_sstable) {
  if (file_number_cache_.Empty()) {
    if (wait_main_.waiting.load(std::memory_order_relaxed)) return 0;
    if (type == kMain) {
      // In-process Authority: Peek -> AppendLease + Sync -> CommitTake.
      // The ledger Sync inside is disk I/O: drop DBImpl::mutex_ around the
      // grant exactly like the follower RPC branch below. Concurrent main
      // refillers serialize inside the Authority and get disjoint ranges;
      // whichever reacquires mutex_ first fills the single-slot cache, the
      // other registers its grant and skips installing (numbers stay unique:
      // the issuer has already committed past every granted limit).
      FileNumberRange range;
      Status s;
      {
        mutex_.Unlock();
        s = authority_->LeaseFileNumbers(
            authority_->epoch().epoch, authority_->membership_epoch(),
            {self_compute_id_.load(std::memory_order_relaxed),
             ProcessBootInc()},
            &range);
        mutex_.Lock();
      }
      if (!s.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "file number lease failed", s.ToString());
        RecordBackgroundError(s);
        return 0;
      }
      // M6FIX: main runs the shared-tree GC; register the whole grant so
      // any number that turns into an in-flight SST is never listed as
      // garbage. Skipped-install (raced) grants are covered too: their
      // numbers are globally unique and merely linger here, like WAL-only
      // entries do.
      InsertFileNumbersIntoPending(&pending_outputs_, range);
      const bool forward_grant = range.start >= file_number_issued_hi_;
      if (file_number_issued_hi_ < range.limit) {
        file_number_issued_hi_ = range.limit;
      }
      // Lease high-water is the exclusive limit. LogAndApply requires
      // log_number < next_file_number_; NewFileNumber no longer does
      // next_file_number_++, so a grant must raise the VersionSet watermark
      // (same rule Recover applies to recovered_file_number_hi).
      versions_->MarkFileNumberUsed(range.limit - 1);
      if (file_number_cache_.Empty() && forward_grant) {
        file_number_cache_.Install(range);
      }
    } else {
      // Follower refill: the lease RPC must not run under mutex_ (same
      // pattern as ReportFlush) to avoid deadlocking against installs.
      uint64_t grant_start = 0;
      uint64_t grant_limit = 0;
      Status lease_status;
      {
        mutex_.Unlock();
        const uint64_t epoch = authority_epoch_.load(std::memory_order_acquire);
        LeaseFileNumbersArg arg;
        LeaseFileNumbersReply reply;
        arg.set_epoch(epoch);
        arg.set_membership_epoch(CurrentMembershipEpoch());
        arg.set_count(kFileNumberLeaseCount);
        spdk_env::EncodeProcessIdentity(
            {self_compute_id_.load(std::memory_order_relaxed),
             ProcessBootInc()},
            arg.mutable_requester());
        const auto call =
            XZ_GRPC_SYNC_CALL(grpc_to_db_manager_node, LeaseFileNumbers, arg);
        mutex_.Lock();
        if (wait_main_.waiting.load(std::memory_order_relaxed)) return 0;
        const bool delivered = call->GetStatus()->ok();
        if (delivered) call->GetReplyMove(reply);
        if (ClassifyMainReply(delivered, reply.status()) ==
            MainReply::kWaitMain) {
          EnterWaitMainLocked(epoch);
          return 0;
        }
        if (!reply.status().empty()) {
          lease_status = Status::IOError(reply.status());
        } else {
          grant_start = reply.start();
          grant_limit = reply.limit();
        }
      }
      if (!lease_status.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "file number lease rpc failed:", lease_status.ToString());
        RecordBackgroundError(lease_status);
        return 0;
      }
      // A concurrent refill on this node may have refilled the single-slot
      // cache while this thread's RPC was in flight. Install only when the
      // slot is empty AND this grant is not older than anything already
      // consumed (file_number_issued_hi_) -- otherwise TakeOne would hand
      // numbers backwards. A raced/older grant is simply dropped: its range
      // is globally unique (the Authority committed past its limit) and no
      // number from it was handed out, so nothing else needs protecting.
      const bool forward_grant = grant_start >= file_number_issued_hi_;
      if (grant_limit > file_number_issued_hi_) {
        file_number_issued_hi_ = grant_limit;
      }
      if (grant_limit >= 1) {
        versions_->MarkFileNumberUsed(grant_limit - 1);
      }
      if (file_number_cache_.Empty() && forward_grant) {
        file_number_cache_.Install({grant_start, grant_limit});
      }
    }
  }
  const uint64_t n = wait_main_.TakeFileNumber(file_number_cache_);
  if (n && for_sstable) {
    pending_outputs_.insert(n);
  }
  return n;
}
void DBImpl::DoLeaseFileNumbers(const LeaseFileNumbersArg& request,
                                LeaseFileNumbersReply* response) {
  const Status epoch =
      CheckControlPlaneEpoch(request.epoch(), request.membership_epoch());
  if (!epoch.ok()) {
    response->set_status(epoch.ToString());
    return;
  }
  if (request.count() != kFileNumberLeaseCount) {
    response->set_status("lease count must be 4096");
    return;
  }
  // The grant's ledger Sync is disk I/O and runs only under the Authority's
  // internal lease lock; holding DBImpl::mutex_ across it convoyed every
  // writer at load scale. DBImpl::mutex_ is taken afterwards, briefly, for
  // the pending_outputs_ registration below.
  FileNumberRange range;
  const auto requester = spdk_env::DecodeProcessIdentity(request.requester());
  if (std::find(compute_node_ids_.begin(), compute_node_ids_.end(),
                requester.physical_node_id) == compute_node_ids_.end()) {
    response->set_status("lease requester is outside the compute topology");
    return;
  }
  // Drain grants through pending registration, including the gap between
  // releasing the ledger lock and acquiring mutex_ below.
  ExecutorActivity activity(this,
                            {requester.physical_node_id, requester.boot_inc});
  if (!activity.admitted()) {
    response->set_status("file number lease owner is fenced");
    return;
  }
  const Status s = authority_->LeaseFileNumbers(
      request.epoch(), request.membership_epoch(), requester, &range);
  if (!s.ok()) {
    response->set_status(s.ToString());
    return;
  }
  mutex_.Lock();
  // The range becomes visible to the caller now, so every number in it may
  // turn into an in-flight SST on a follower that main's GC could list in
  // the shared tree before the flush edit installs. Register the whole
  // grant in main's pending_outputs_ here; that set is still the in-flight
  // SST protection (not an attempt-lease substitute).
  InsertFileNumbersIntoPending(&pending_outputs_, range);
  if (range.valid()) {
    if (file_number_issued_hi_ < range.limit) {
      file_number_issued_hi_ = range.limit;
    }
    versions_->MarkFileNumberUsed(range.limit - 1);
  }
  mutex_.Unlock();
  response->set_start(range.start);
  response->set_limit(range.limit);
}

void DBImpl::NotifyProtectionDrain() {
  if (protection_drain_waiters_.load(std::memory_order_acquire) == 0) return;
  MutexLock lock(&mutex_);
  NotifyProtectionDrainLocked();
}

void DBImpl::NotifyProtectionDrainLocked() {
  if (protection_drain_waiters_.load(std::memory_order_relaxed) > 0) {
    background_work_finished_signal_.SignalAll();
  }
}

NO_THREAD_SAFETY_ANALYSIS
Status DBImpl::PersistCompactionReleaseLocked(
    uint64_t job_id, uint64_t attempt, bool committed, uint32_t shard_id,
    const Slice& cursor, std::chrono::steady_clock::duration* mutex_unlocked) {
  mutex_.AssertHeld();
  std::vector<std::pair<uint32_t, std::string>> cursors;
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    const auto& c = versions_->ShardCursor(shard);
    if (!c.empty()) cursors.emplace_back(shard, c);
  }
  const uint64_t generation = ++cursor_snapshot_generation_;
  const auto unlock_start = mutex_unlocked != nullptr
                                ? std::chrono::steady_clock::now()
                                : std::chrono::steady_clock::time_point{};
  mutex_.Unlock();
  Status s = authority_->PersistAndReleaseJob(job_id, attempt, committed,
                                              shard_id, cursor, !cursor.empty(),
                                              cursors, generation);
  if (s.ok() || (!committed && s.IsNotFound())) {
    const auto released = ReleaseSubworkHold({job_id, attempt});
    if (!released.ok()) s = released;
  }
  mutex_.Lock();
  NotifyProtectionDrainLocked();
  if (mutex_unlocked != nullptr) {
    *mutex_unlocked += std::chrono::steady_clock::now() - unlock_start;
  }
  if (s.ok()) {
    versions_->BumpReservationGeneration();
    if (committed &&
        versions_->installed_compaction_attempts_.contains({job_id, attempt})) {
      versions_->settled_attempts_.emplace(job_id, attempt);
    }
  }
  return s;
}

DBImpl::ExecutorOwner DBImpl::ComputeIncarnation(uint32_t node) {
  if (node == LocalProcessIdentity().physical_node_id) {
    return {node, LocalProcessIdentity().boot_inc};
  }
  std::lock_guard lock(membership_live_mu_);
  const auto it = follower_boot_incarnations_.find(node);
  return {node, it == follower_boot_incarnations_.end() ? 0 : it->second};
}

Status DBImpl::AcquireSubworkHold(uint32_t owner, CompactionAttempt attempt,
                                  int slot, uint64_t vt_seq) {
  if (spdk_env_ == nullptr || spdk_env_->GetZookeeperClient() == nullptr) {
    return Status::OK();
  }
  const auto gc = GetOrCreateGcSlot(spdk_env_->GetPoolIncarnation(slot), slot);
  if (!gc) return Status::IOError("subcompaction GC slot unavailable");
  const auto name = "subwork_" + std::to_string(attempt.first) + "_" +
                    std::to_string(attempt.second);
  const Status status = gc->AcquireOpHold(name, vt_seq);
  if (status.ok()) {
    std::lock_guard lock(executor_outputs_mu_);
    subwork_holds_.emplace(attempt, SubworkHold{owner, gc});
  }
  return status;
}

Status DBImpl::ReleaseSubworkHold(CompactionAttempt attempt, bool drained) {
  std::shared_ptr<VersionBlockGcSlot> slot;
  {
    std::lock_guard lock(executor_outputs_mu_);
    const auto it = subwork_holds_.find(attempt);
    if (it == subwork_holds_.end() ||
        (!drained &&
         it->second.owner != LocalProcessIdentity().physical_node_id &&
         confirmed_compute_failures_.contains(it->second.owner))) {
      return Status::OK();
    }
    slot = it->second.slot;
  }
  const auto name = "subwork_" + std::to_string(attempt.first) + "_" +
                    std::to_string(attempt.second);
  const Status status = slot->ReleaseOpHold(name);
  if (status.ok()) {
    std::lock_guard lock(executor_outputs_mu_);
    subwork_holds_.erase(attempt);
  }
  return status;
}

void DBImpl::FillSubworkReceiptAttempts(ReportCreditArg* arg) {
  std::lock_guard lock(executor_outputs_mu_);
  for (const auto& [owner, receipts] : subwork_output_receipts_) {
    if (IsExecutorFencedLocked(owner)) continue;
    for (const auto& [attempt, receipt] : receipts) {
      auto* out = arg->add_subwork_receipts();
      out->set_job_id(attempt.first);
      out->set_attempt(attempt.second);
    }
  }
}

void DBImpl::PruneSubworkReceipts(const ReportCreditReply& reply) {
  if (reply.retired_subwork().empty()) return;
  std::lock_guard lock(executor_outputs_mu_);
  for (auto it = subwork_output_receipts_.begin();
       it != subwork_output_receipts_.end();) {
    auto& [owner, receipts] = *it;
    if (!IsExecutorFencedLocked(owner)) {
      for (const auto& retired : reply.retired_subwork()) {
        receipts.erase({retired.job_id(), retired.attempt()});
      }
    }
    if (receipts.empty())
      it = subwork_output_receipts_.erase(it);
    else
      ++it;
  }
}

namespace {
void FillRetiredSubwork(CompactionAuthority* authority,
                        const ReportCreditArg& arg, ReportCreditReply* reply) {
  if (arg.subwork_receipts().empty()) return;
  std::vector<CompactionAttempt> attempts;
  attempts.reserve(arg.subwork_receipts_size());
  for (const auto& receipt : arg.subwork_receipts()) {
    attempts.emplace_back(receipt.job_id(), receipt.attempt());
  }
  for (const auto& [job, attempt] : authority->RetiredAttempts(attempts)) {
    auto* out = reply->add_retired_subwork();
    out->set_job_id(job);
    out->set_attempt(attempt);
  }
}
}  // namespace

void DBImpl::FinishCommittedJobOnAuthority(uint64_t job_id, uint64_t attempt,
                                           uint32_t shard_id,
                                           const Slice& cursor) {
  mutex_.AssertHeld();
  if (shard_id < kPlannerShardCount && !cursor.empty()) {
    versions_->SetShardCursor(shard_id, cursor);
  }
  const Status s =
      PersistCompactionReleaseLocked(job_id, attempt, true, shard_id, cursor);
  if (!s.ok()) RecordBackgroundError(s);
}

uint64_t DBImpl::CurrentAuthorityEpoch() const {
  if (type == kMain && authority_ != nullptr) {
    return authority_->epoch().epoch;
  }
  return authority_epoch_.load(std::memory_order_acquire);
}

uint64_t DBImpl::CurrentMembershipEpoch() const {
  if (type == kMain && authority_ != nullptr) {
    return authority_->membership_epoch();
  }
  return membership_epoch_.load(std::memory_order_acquire);
}

uint64_t DBImpl::NowMs() const { return env_posix_->NowMicros() / 1000; }

Status DBImpl::CheckControlPlaneEpoch(uint64_t arg_authority_epoch,
                                      uint64_t arg_membership_epoch) const {
  if (authority_ != nullptr) {
    return authority_->CheckEpochs(arg_authority_epoch, arg_membership_epoch);
  }
  if (arg_authority_epoch != authority_epoch_.load(std::memory_order_acquire)) {
    return Status::InvalidArgument("stale authority epoch");
  }
  if (arg_membership_epoch !=
      membership_epoch_.load(std::memory_order_acquire)) {
    return Status::InvalidArgument("stale membership epoch");
  }
  return Status::OK();
}

Status DBImpl::OpenMainAuthority() {
  auto* zk = spdk_env_->GetZookeeperClient();
  if (!zk) return Status::IOError("authority zk client unavailable");
  auto& r = main_authority_;
  const bool reopen =
      !options_.create_if_missing && main_authority_version_ >= 0;
  auto s = reopen ? Status::OK()
                  : zk->ReadMainAuthority(&r, &main_authority_version_);
  const bool bootstrap = s.IsNotFound();
  if (!bootstrap && !s.ok()) return s;
  if (r.state != MainAuthorityState::kReady)
    return Status::Aborted("takeover in progress");
  if (!bootstrap &&
      (r.main_node_id != LocalProcessIdentity().physical_node_id ||
       !std::is_permutation(r.ordered_live_compute_nodes.begin(),
                            r.ordered_live_compute_nodes.end(),
                            compute_node_ids_.begin(),
                            compute_node_ids_.end())))
    return Status::Aborted("reopen topology differs from durable authority");
  if (r.membership_epoch == UINT64_MAX || r.authority_epoch == UINT64_MAX)
    return Status::Aborted("authority epoch exhausted");
  ++r.authority_epoch;
  r.main_node_id = LocalProcessIdentity().physical_node_id;
  r.main_boot_inc = LocalProcessIdentity().boot_inc;
  const auto& config = my_config::g_xz_config;
  r.main_rpc_endpoint = config.GetMainNodeIp() + ":" +
                        std::to_string(config.GetDbRpcServerPort());
  s = BuildAndPublishMembership(compute_node_ids_,
                                bootstrap ? 1 : r.membership_epoch + 1);
  if (!s.ok()) return s;
  r.membership_epoch = membership_.membership_epoch;
  r.ordered_live_compute_nodes = membership_.ordered_compute_node_ids;
  r.capability_digest = membership_.capability_digest;
  if (!reopen) {
    r.current_primary_slot = options_.which_copy;
    r.replica_config_epoch = replica_config_epoch_.load();
    r.replica_slot_owners.clear();
    const auto& owners = config.GetReplicaSlotOwnerNodeIds();
    if (!owners.empty() &&
        owners.size() != static_cast<size_t>(options_.copy_cnt))
      return Status::InvalidArgument("replica slot owner count mismatch");
    for (int slot = 1; slot <= options_.copy_cnt; ++slot) {
      const uint32_t id =
          owners.empty() ? compute_node_ids_[slot % compute_node_ids_.size()]
                         : owners.at(slot - 1);
      r.replica_slot_owners.emplace_back(slot, id);
    }
  }
  if (bootstrap) {
    s = zk->CreateMainAuthority(r);
    main_authority_version_ = 0;
  } else {
    s = zk->WriteMainAuthorityCas(r, main_authority_version_,
                                  &main_authority_version_);
  }
  if (!s.ok()) return s;
  return OpenSharedIssuer();
}

Status DBImpl::OpenSharedIssuer() {
  auto* zk = spdk_env_->GetZookeeperClient();
  const auto& r = main_authority_;
  authority_->SetEpoch({r.main_node_id, r.authority_epoch});

  // Read after claiming the epoch. A prior issuer cannot commit past this CAS.
  std::string encoded;
  auto s = zk->GetNodeDataSyncWithStat(spdk_env::kIssuerPath, &encoded,
                                       &issuer_version_);
  if (s.ok()) {
    if (encoded.size() != 16)
      return Status::Corruption("invalid issuer high water");
    shared_file_hi_ = DecodeFixed64(encoded.data());
    shared_job_hi_ = DecodeFixed64(encoded.data() + 8);
    if (!shared_file_hi_ || !shared_job_hi_ || shared_job_hi_ > kJobIdLimit)
      return Status::Corruption("invalid issuer limits");
  }
  if (!s.ok()) return s;
  authority_->SetNextJobId(shared_job_hi_);
  authority_->SetHighWaterPersister([this](uint64_t file, uint64_t job) {
    return PersistIssuerHighWater(file, job);
  });
  return Status::OK();
}

Status DBImpl::PersistIssuerHighWater(uint64_t file, uint64_t job) {
  std::lock_guard lock(main_authority_mu_);
  using spdk_env::ZkMultiOp;
  if (issuer_version_ < 0 || issuer_version_ == INT32_MAX)
    return Status::Aborted("invalid issuer version");
  file = std::max(file, shared_file_hi_);
  job = std::max(job, shared_job_hi_);
  std::string data;
  PutFixed64(&data, file);
  PutFixed64(&data, job);
  std::vector<int32_t> versions;
  auto s = spdk_env_->GetZookeeperClient()->MultiSync(
      {{ZkMultiOp::kCheck,
        spdk_env::kMainAuthorityPath,
        main_authority_version_,
        {}},
       {ZkMultiOp::kSet, spdk_env::kIssuerPath, issuer_version_, data}},
      &versions);
  if (!s.ok()) return s;
  issuer_version_ = versions.back();
  shared_file_hi_ = file;
  shared_job_hi_ = job;
  return s;
}

// Called under mutex_ on control-plane transitions only.
Status DBImpl::PublishMainTopology(const AddReplicaArg* pending, bool clear,
                                   bool ready) {
  if (type != kMain || !spdk_env_) return Status::OK();
  const auto owners = SnapshotSlotOwners();
  std::lock_guard lock(main_authority_mu_);
  auto next = main_authority_;
  if (ready) next.state = MainAuthorityState::kReady;
  next.membership_epoch = membership_.membership_epoch;
  next.ordered_live_compute_nodes = membership_.ordered_compute_node_ids;
  next.capability_digest = membership_.capability_digest;
  next.replica_config_epoch = replica_config_epoch_.load();
  next.current_primary_slot = source_copy_;
  next.replica_slot_owners.clear();
  for (const auto& owner : *owners)
    next.replica_slot_owners.emplace_back(owner.slot, owner.owner_node_id);
  if (pending || clear) {
    next.has_pending_add_replica = pending != nullptr;
    next.pending_add_replica_slot = pending ? pending->slot() : 0;
    next.pending_add_replica_stage = pending ? pending->stage() : 0;
    next.pending_add_replica_target =
        pending ? pending->SerializeAsString() : "";
  }
  if (next == main_authority_) return Status::OK();
  auto s = spdk_env_->GetZookeeperClient()->WriteMainAuthorityCas(
      next, main_authority_version_, &main_authority_version_);
  if (s.ok()) main_authority_ = std::move(next);
  return s;
}

Status DBImpl::BuildAndPublishMembership(
    const std::vector<uint32_t>& compute_node_ids, uint64_t membership_epoch) {
  ClusterMembership built;
  Status s =
      BuildMembership(compute_node_ids, published_main_node_id_,
                      config::kPlannerOwnerCount, membership_epoch, &built);
  if (!s.ok()) {
    return s;
  }
  membership_ = built;
  membership_epoch_.store(membership_epoch, std::memory_order_release);
  auto participating =
      ParticipatingOwners(membership_.ordered_compute_node_ids,
                          membership_.main_node_id, config::kPlannerOwnerCount);
  {
    std::lock_guard lock(credit_mu_);
    versions_->participating_owners_ = std::move(participating);
  }
  versions_->rendezvous_epoch_.store(membership_epoch,
                                     std::memory_order_release);
  if (authority_ != nullptr) {
    authority_->SetMembershipEpoch(membership_epoch);
  }
  versions_->membership_confirmed_.store(true, std::memory_order_release);
  return Status::OK();
}

bool DBImpl::ConfirmMembership(const ClusterMembership& remote) {
  if (remote.membership_epoch <
      membership_epoch_.load(std::memory_order_acquire)) {
    return false;
  }
  ClusterMembership remote_norm;
  Status remote_status = BuildMembership(
      remote.ordered_compute_node_ids, remote.main_node_id,
      config::kPlannerOwnerCount, remote.membership_epoch, &remote_norm);
  if (!remote_status.ok() ||
      remote_norm.capability_digest != remote.capability_digest) {
    versions_->membership_confirmed_.store(false, std::memory_order_release);
    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_membership mismatch local=",
          remote_status.ok() ? remote_norm.capability_digest
                             : remote_status.ToString(),
          " remote=", remote.capability_digest);
    }
    return false;
  }
  membership_ = remote_norm;
  membership_epoch_.store(remote_norm.membership_epoch,
                          std::memory_order_release);
  auto participating =
      ParticipatingOwners(membership_.ordered_compute_node_ids,
                          membership_.main_node_id, config::kPlannerOwnerCount);
  {
    std::lock_guard lock(credit_mu_);
    versions_->participating_owners_ = std::move(participating);
  }
  versions_->rendezvous_epoch_.store(remote_norm.membership_epoch,
                                     std::memory_order_release);
  if (authority_ != nullptr) {
    authority_->SetMembershipEpoch(remote_norm.membership_epoch);
  }
  versions_->membership_confirmed_.store(true, std::memory_order_release);
  return true;
}

Status DBImpl::RegisterSelfAsMember() {
  if (type != kMain && type != kClient) {
    return Status::OK();
  }
  spdk_env::ZookeeperClient* zk =
      options_.distributed_env_app != nullptr
          ? options_.distributed_env_app->GetZkClient()
          : nullptr;
  if (zk == nullptr) {
    return Status::IOError("membership zk client unavailable");
  }
  const uint32_t self =
      versions_->self_node_id_.load(std::memory_order_relaxed);
  return zk->RegisterMemberEphemeral(std::to_string(self),
                                     membership_.capability_digest);
}

void DBImpl::FillLocalCredit(CreditSnapshot* snap) {
  mutex_.AssertHeld();
  snap->node_id = self_compute_id_.load(std::memory_order_relaxed);
  snap->inflight_jobs =
      static_cast<uint32_t>(AdmissionCompactionInFlight(bg_admission_));
  uint32_t queued = 0;
  const size_t n = std::min(subcompaction_dispatched_.size(),
                            subcompaction_completed_.size());
  for (size_t i = 0; i < n; ++i) {
    const uint64_t dispatched =
        subcompaction_dispatched_[i]->load(std::memory_order_relaxed);
    const uint64_t completed =
        subcompaction_completed_[i]->load(std::memory_order_relaxed);
    if (dispatched > completed) {
      queued += static_cast<uint32_t>(dispatched - completed);
    }
  }
  snap->queued_subtasks = queued;
}

uint32_t DBImpl::ApplyCreditSnapshot(const CreditSnapshot& snap)
    NO_THREAD_SAFETY_ANALYSIS {
  CreditSnapshot stored = snap;
  stored.recv_at_ms = NowMs();
  std::lock_guard<std::mutex> credit_lock(credit_mu_);
  credit_snapshots_[stored.node_id] = stored;
  return DecideYield(stored.inflight_jobs, versions_->participating_owners_,
                     credit_snapshots_, stored.node_id, stored.recv_at_ms,
                     kReservationHeartbeatMs,
                     config::kMaxQueuedOrRunningCompaction);
}

bool DBImpl::ShouldSkipNewReservation(const char** reason) {
  mutex_.AssertHeld();
  if (!compaction_open_ready_.load(std::memory_order_acquire) ||
      !versions_->membership_confirmed_.load(std::memory_order_acquire)) {
    *reason = kFailClosedMembership;
    return true;
  }
  spdk_env::ZookeeperClient* zk =
      options_.distributed_env_app != nullptr
          ? options_.distributed_env_app->GetZkClient()
          : nullptr;
  if (zk == nullptr ||
      zk->SessionState() != spdk_env::ZkSessionState::kConnected) {
    *reason = kFailClosedZk;
    return true;
  }
  *reason = nullptr;
  return false;
}

void DBImpl::MaybeLogFailClosed(const char* reason) {
  const int code = FailClosedReasonCode(reason);
  const int prev = last_fail_closed_reason_.exchange(code);
  if ((code == 1 || code == 2) && code != prev && enable_compaction_trace_) {
    thread_safe_print::ThreadSafePrintLineToStdErr("elsm_fail_closed reason=",
                                                   reason);
  }
}

bool DBImpl::ConsumeYieldNextPick() {
  return yield_next_pick_.exchange(false, std::memory_order_acq_rel);
}

void DBImpl::StartBgCheckThread() {
  if (type != kMain && type != kClient) {
    return;
  }
  compaction_open_ready_.store(true, std::memory_order_release);
  last_credit_local_.node_id = self_compute_id_.load(std::memory_order_relaxed);
  last_credit_pulse_ms_.store(0, std::memory_order_release);
  {
    std::lock_guard<std::mutex> credit_lock(credit_mu_);
    const uint64_t now = NowMs();
    for (uint32_t nid : versions_->participating_owners_) {
      if (credit_snapshots_.find(nid) == credit_snapshots_.end()) {
        CreditSnapshot snap;
        snap.node_id = nid;
        snap.recv_at_ms = now;
        credit_snapshots_[nid] = snap;
      }
    }
  }
  {
    MutexLock lock(&mutex_);
    if (versions_->current() != nullptr) {
      versions_->Finalize(versions_->current());
    }
    MaybeScheduleCompaction();
  }
  if (bg_check_thread_.joinable()) {
    return;
  }
  bg_check_stop_.store(false, std::memory_order_release);
  bg_check_thread_ = std::thread([this]() {
    pthread_setname_np(pthread_self(), "bg_check");
    while (!bg_check_stop_.load(std::memory_order_acquire)) {
      if (HasPendingEdit()) {
        auto* m = static_cast<std::mutex*>(mutex_.GetMutex());
        if (m->try_lock()) {
          mutex_.AssertHeld();
          MaybeScheduleCompaction();
          m->unlock();
        }
      }
      MaybePulseCredit();
      for (int i = 0; i < 10 && !bg_check_stop_.load(std::memory_order_acquire);
           ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
  });
}

void DBImpl::StopBgCheckThread() {
  compaction_open_ready_.store(false, std::memory_order_release);
  bg_check_stop_.store(true, std::memory_order_release);
  if (bg_check_thread_.joinable()) {
    bg_check_thread_.join();
  }
}

void DBImpl::MaybePulseCredit() {
  if (wait_main_.waiting.load(std::memory_order_acquire)) return;
  const uint64_t now = NowMs();
  uint64_t last = last_credit_pulse_ms_.load(std::memory_order_acquire);
  if (last != 0 && now < last + kReservationHeartbeatMs) {
    return;
  }
  if (!last_credit_pulse_ms_.compare_exchange_strong(
          last, now, std::memory_order_acq_rel, std::memory_order_acquire)) {
    return;
  }
  try {
    CreditSnapshot local = last_credit_local_;
    local.node_id = self_compute_id_.load(std::memory_order_relaxed);
    ReportCreditReply reply;
    uint32_t yield = 0;

    if (mutex_.TryLock()) {
      mutex_.AssertHeld();
      FillLocalCredit(&local);
      last_credit_local_ = local;
      mutex_.Unlock();
    }

    if (type == kMain) {
      yield = ApplyCreditSnapshot(local);
      reply.set_yield_next_job_to(yield);
      ReportCreditArg receipt_query;
      FillSubworkReceiptAttempts(&receipt_query);
      FillRetiredSubwork(authority_.get(), receipt_query, &reply);
      HandleCreditReply(reply);
    } else if (grpc_to_db_manager_node != nullptr) {
      if (!versions_->membership_confirmed_.load(std::memory_order_acquire)) {
        const uint64_t refresh_epoch = CurrentAuthorityEpoch();
        const RefreshMembershipArg refresh_arg;
        XzGrpcAttemptOptions refresh_opts;
        refresh_opts.deadline =
            std::chrono::system_clock::now() +
            std::chrono::milliseconds(kReservationHeartbeatMs);
        auto refresh =
            grpc_to_db_manager_node
                ->CallSync<RefreshMembershipArg, RefreshMembershipReply>(
                    &XzxzServiceTest::Stub::RefreshMembership, refresh_arg,
                    refresh_opts);
        if (!refresh || !refresh->GetStatus()->ok()) {
          EnterWaitMain(refresh_epoch);
          return;
        }
        {
          const auto& refreshed = refresh->GetReplyConstRef();
          ClusterMembership remote;
          remote.membership_epoch = refreshed.membership_epoch();
          remote.main_node_id = refreshed.main_node_id();
          remote.ordered_compute_node_ids.assign(
              refreshed.ordered_compute_node_ids().begin(),
              refreshed.ordered_compute_node_ids().end());
          remote.capability_digest = refreshed.capability_digest();
          MutexLock lock(&mutex_);
          if (ConfirmMembership(remote)) {
            if (versions_->current() != nullptr) {
              versions_->Finalize(versions_->current());
            }
            MaybeScheduleCompaction();
          }
        }
      }
      auto* credit_client = credit_grpc_client_.load(std::memory_order_acquire);
      if (credit_client == nullptr) {
        const std::string addr = options_.db_rpc_server_ip + ":" +
                                 std::to_string(options_.db_rpc_server_port);
        credit_client = grpc_client_cache.GetClientLowParallel(addr).get();
        credit_grpc_client_.store(credit_client, std::memory_order_release);
      }
      if (credit_rpc_ != nullptr && credit_rpc_->IsDone()) {
        const uint64_t rpc_epoch = credit_rpc_epoch_;
        const bool ok = credit_rpc_->GetStatus()->ok();
        if (rpc_epoch != CurrentAuthorityEpoch()) {
          credit_rpc_.reset();
        } else if (!ok) {
          credit_rpc_.reset();
          EnterWaitMain(rpc_epoch);
          return;
        } else {
          ReportCreditReply done_reply;
          credit_rpc_->GetReplyMove(done_reply);
          yield = done_reply.yield_next_job_to();
          HandleCreditReply(done_reply);
          credit_rpc_.reset();
        }
      }
      if (credit_rpc_ == nullptr && credit_client != nullptr &&
          !wait_main_.waiting.load(std::memory_order_acquire)) {
        const uint64_t send_epoch = CurrentAuthorityEpoch();
        ReportCreditArg arg;
        arg.set_epoch(send_epoch);
        arg.set_membership_epoch(CurrentMembershipEpoch());
        arg.set_node_id(local.node_id);
        arg.set_inflight_jobs(local.inflight_jobs);
        FillSubworkReceiptAttempts(&arg);
        XzGrpcAttemptOptions opts;
        opts.deadline = std::chrono::system_clock::now() +
                        std::chrono::milliseconds(kReservationHeartbeatMs);
        credit_rpc_epoch_ = send_epoch;
        credit_rpc_ =
            credit_client->CallAsync<ReportCreditArg, ReportCreditReply>(
                &XzxzServiceTest::Stub::PrepareAsyncReportCredit, arg, nullptr,
                nullptr, opts);
      }
    }

    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_credit node=", local.node_id, " inflight=", local.inflight_jobs,
          " queued=", local.queued_subtasks);
      thread_safe_print::ThreadSafePrintLineToStdErr("elsm_yield decided=",
                                                     yield);
    }
  } catch (...) {
    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_credit exception node=",
          self_compute_id_.load(std::memory_order_relaxed));
    }
  }
}

void DBImpl::HandleCreditReply(const ReportCreditReply& reply) {
  if (wait_main_.waiting.load(std::memory_order_acquire)) return;
  if (!reply.status().empty() && IsStaleEpochStatus(reply.status())) {
    versions_->membership_confirmed_.store(false, std::memory_order_release);
    elsm_stale_epoch_.fetch_add(1, std::memory_order_relaxed);
    return;
  }
  if (!reply.status().empty()) {
    return;
  }
  PruneSubworkReceipts(reply);
  if (type == kClient && mutex_.TryLock()) {
    if (versions_->HasDeferredCompactionRetry()) {
      versions_->BumpReservationGeneration();
      versions_->Finalize(versions_->current());
      MaybeScheduleCompaction();
    }
    mutex_.Unlock();
  }
  if (reply.yield_next_job_to() != 0) {
    yield_next_pick_.store(true, std::memory_order_release);
  }
}

namespace {

template <typename Request, typename Response>
bool CheckEpochOrReject(const DBImpl& db, const Request& request,
                        Response* response) {
  const Status epoch =
      db.CheckControlPlaneEpoch(request.epoch(), request.membership_epoch());
  if (epoch.ok()) return true;
  response->set_status(epoch.ToString());
  return false;
}

}  // namespace

void DBImpl::DoReportCreditRpc(const ReportCreditArg& request,
                               ReportCreditReply* response) {
  if (!CheckEpochOrReject(*this, request, response)) return;
  CreditSnapshot snap;
  snap.node_id = request.node_id();
  snap.inflight_jobs = request.inflight_jobs();
  response->set_yield_next_job_to(ApplyCreditSnapshot(snap));
  FillRetiredSubwork(authority_.get(), request, response);
}

void DBImpl::DoAbortCompactionRpc(const AbortCompactionArg& request,
                                  AbortCompactionReply* response) {
  ReserveRequest job;
  if (!reservation_table_->GetJob(request.job_id(), &job, nullptr) ||
      job.attempt != request.attempt()) {
    if (request.epoch() != CurrentAuthorityEpoch()) return;
    const auto released =
        ReleaseSubworkHold({request.job_id(), request.attempt()});
    if (!released.ok()) response->set_status(released.ToString());
    return;
  }
  ExecutorActivity activity(this, ComputeIncarnation(job.owner_node_id));
  if (!activity.admitted()) return;
  const Status check =
      authority_->CheckCommit(request.job_id(), request.attempt(),
                              request.epoch(), request.membership_epoch());
  if (!check.ok()) {
    if (!check.IsNotFound()) response->set_status(check.ToString());
    return;
  }
  mutex_.Lock();
  const Status s =
      PersistCompactionReleaseLocked(request.job_id(), request.attempt(), false,
                                     kInvalidPlannerShard, Slice());
  if (s.ok()) {
    versions_->Finalize(versions_->current());
    MaybeScheduleCompaction();
  } else if (!s.IsNotFound()) {
    RecordBackgroundError(s);
    response->set_status(s.ToString());
  }
  mutex_.Unlock();
}

void DBImpl::DoCommitCompactionRpc(const CommitCompactionArg& request,
                                   CommitCompactionReply* response,
                                   XzGrpcDeferredCompletion completion) {
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion), [response](const Status& status) {
        if (!status.ok()) response->set_status(status.ToString());
      });
  ReserveRequest job_req;
  ReservationState job_state;
  if (!reservation_table_->GetJob(request.job_id(), &job_req, &job_state)) {
    finish->Complete(Status::NotFound("compaction reservation"));
    return;
  }
  auto activity = std::make_shared<ExecutorActivity>(
      this, ComputeIncarnation(job_req.owner_node_id));
  if (!activity->admitted()) {
    finish->Complete(Status::NotFound("compaction manager is fenced"));
    return;
  }
  const uint32_t manager = job_req.owner_node_id;
  mutex_.Lock();
  Status check =
      authority_->CheckCommit(request.job_id(), request.attempt(),
                              request.epoch(), request.membership_epoch());
  if (check.ok() &&
      (!reservation_table_->GetJob(request.job_id(), &job_req, &job_state) ||
       job_req.attempt != request.attempt() ||
       job_req.owner_node_id != manager ||
       !ReservationHoldsTokens(job_state))) {
    check = Status::NotFound("compaction reservation");
  }
  const uint64_t storage_epoch =
      storage_failover_epoch_.load(std::memory_order_relaxed);
  mutex_.Unlock();
  if (!check.ok()) {
    finish->Complete(check);
    return;
  }

  StagingHandle gc_staging;
  std::shared_ptr<VersionBlockGcSlot> gc_slot;
  if (request.has_gc_staging()) {
    const auto& ref = request.gc_staging();
    const uint64_t attempt_id =
        CompactionGcAttemptId(request.job_id(), request.attempt());
    const int slot = request.storage_slot();
    const int total_slots = slot_copy_state_.empty()
                                ? (options_.copy_cnt + 1)
                                : static_cast<int>(slot_copy_state_.size());
    if (slot < 0 || slot >= total_slots || attempt_id == 0 ||
        ref.slot_id() != slot || ref.block_count() == 0 ||
        ref.chunk_count() == 0 ||
        ref.attempt_id() != VersionBlockGcSlot::StagingName(
                                request.job_id(), request.attempt()) ||
        ref.pool_incarnation() != spdk_env_->GetPoolIncarnation(slot) ||
        ref.db_incarnation() == 0 ||
        ref.db_incarnation() != EnsureGcDbIncarnation()) {
      finish->Complete(
          Status::InvalidArgument("invalid compaction GC staging"));
      return;
    }
    gc_slot = GetOrCreateGcSlot(ref.pool_incarnation(), slot);
    if (gc_slot == nullptr) {
      finish->Complete(Status::IOError("compaction GC slot unavailable"));
      return;
    }
    gc_staging = {ref.db_incarnation(),
                  ref.pool_incarnation(),
                  slot,
                  ref.attempt_id(),
                  attempt_id,
                  ref.chunk_count(),
                  ref.block_count()};
  }

  // Install through the same ordered path as local jobs: R9 outbox append,
  // LogAndApply (compaction_install so consecutive Syncs merge; this RPC
  // waits until a covering MANIFEST Sync finishes), ordered propagation,
  // pending_obsolete pinning.
  VersionEditLight vel_light;
  VersionEditLightFromPb(request.vel(), &vel_light,
                         internal_comparator_.user_comparator(),
                         versions_->L0BloomResolver());
  const std::unordered_set<uint64_t> reserved(job_req.input_files.begin(),
                                              job_req.input_files.end());
  for (const auto& [level, number] : vel_light.deleted_files_) {
    if (!reserved.contains(number) ||
        (level != job_req.source_level &&
         (job_req.is_l0_intra || level != job_req.source_level + 1))) {
      finish->Complete(
          Status::InvalidArgument("compaction deleted unreserved file"));
      return;
    }
  }
  const int output_level = job_req.is_l0_intra ? 0 : job_req.source_level + 1;
  for (const auto& [level, file] : vel_light.new_files_) {
    if (level != output_level) {
      finish->Complete(
          Status::InvalidArgument("invalid compaction output level"));
      return;
    }
  }
  auto* edit = new VersionEdit{};
  edit->new_files_ = std::move(vel_light.new_files_);
  edit->deleted_files_ = std::move(vel_light.deleted_files_);
  std::vector<uint64_t> committed_outputs;
  committed_outputs.reserve(edit->new_files_.size());
  for (const auto& new_file : edit->new_files_) {
    committed_outputs.push_back(new_file.second.number);
  }

  const RemoteCompactionCommit remote{
      request.job_id(), request.attempt(), request.epoch(),
      request.membership_epoch(), request.storage_slot()};
  auto settle = ExecutorActivity::HoldUntilSettled(
      std::move(activity),
      [this, finish, manager, remote, shard = request.shard_id(),
       cursor = request.cursor(),
       outputs = std::move(committed_outputs)](const Status& status) {
        if (status.ok()) {
          authority_->RecordCommitted(manager, {remote.job_id, remote.attempt});
          {
            MutexLock lock(&mutex_);
            for (uint64_t output : outputs) pending_outputs_.erase(output);
            FinishCommittedJobOnAuthority(remote.job_id, remote.attempt, shard,
                                          cursor);
            versions_->Finalize(versions_->current());
            MaybeScheduleCompaction();
          }
          if (enable_compaction_trace_) {
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "elsm_job job_id=", remote.job_id, " phase=commit status=ok");
          }
        }
        finish->Complete(status);
      });

  {
    MutexLock lock(&mutex_);
    check = bg_error_;
    if (shutting_down_) check = Status::Aborted("DB is shutting down");
    if (check.ok()) {
      EnqueuePendingEdit(
          new LazyAppendLogArg{.edit = edit,
                               .compaction_install = true,
                               .storage_failover_epoch = storage_epoch,
                               .remote_commit = remote,
                               .gc_staging = std::move(gc_staging),
                               .gc_slot = std::move(gc_slot),
                               .apply_completion = std::move(settle)});
      MaybeScheduleCompaction();
      return;
    }
  }
  delete edit;
  settle(check);
}

Status DBImpl::CheckCompactionReservationState(const ReserveRequest& request,
                                               uint64_t storage_epoch,
                                               uint64_t storage_transition) {
  mutex_.AssertHeld();
  if (storage_failover_frozen_.load(std::memory_order_acquire) ||
      storage_epoch !=
          storage_failover_epoch_.load(std::memory_order_acquire) ||
      storage_transition !=
          storage_freeze_transition_id_.load(std::memory_order_acquire)) {
    return Status::Aborted("storage changed during compaction reservation");
  }
  const char* fail_reason = nullptr;
  if (ShouldSkipNewReservation(&fail_reason)) {
    MaybeLogFailClosed(fail_reason);
    return Status::InvalidArgument("fail closed");
  }
  if (type == kMain) return Status::OK();
  if (request.epoch != CurrentAuthorityEpoch()) {
    return Status::InvalidArgument("stale authority epoch");
  }
  if (request.membership_epoch != CurrentMembershipEpoch()) {
    return Status::InvalidArgument("stale membership epoch");
  }
  return Status::OK();
}

Status DBImpl::TryReserveCompactionLocked(ReserveRequest* request,
                                          uint64_t storage_epoch,
                                          uint64_t storage_transition,
                                          const Version* input_version) {
  mutex_.AssertHeld();
  Status s = CheckCompactionReservationState(*request, storage_epoch,
                                             storage_transition);
  if (!s.ok()) return s;
  if (input_version != versions_->current() &&
      !versions_->CompactionInputsAreLive(*request)) {
    return Status::NotFound(kReserveInputNotLive);
  }
  return authority_->TryReserveInMemory(request);
}

void DBImpl::DoReserveCompactionRpc(const ReserveCompactionArg& request,
                                    ReserveCompactionReply* response) {
  if (!CheckEpochOrReject(*this, request, response)) return;
  const uint64_t storage_epoch =
      storage_failover_epoch_.load(std::memory_order_acquire);
  const uint64_t storage_transition =
      storage_freeze_transition_id_.load(std::memory_order_acquire);
  ReserveRequest req;
  req.job_id = request.job_id();
  req.attempt = request.attempt();
  req.epoch = request.epoch();
  req.membership_epoch = request.membership_epoch();
  req.shard_id = request.shard_id();
  req.owner_node_id = request.owner_node_id();
  ExecutorActivity activity(this, ComputeIncarnation(req.owner_node_id));
  if (!activity.admitted()) {
    response->set_status(
        Status::NotFound("compaction manager is fenced").ToString());
    return;
  }
  req.source_level = request.source_level();
  req.is_l0_intra = request.is_l0_intra();
  req.source_input_count = request.source_input_count();
  if (req.source_level < 0 || req.source_level >= config::kNumLevels - 1 ||
      req.source_input_count == 0 ||
      req.source_input_count >
          static_cast<uint32_t>(request.input_files_size()) ||
      request.output_level() !=
          (req.source_input_count ==
                   static_cast<uint32_t>(request.input_files_size())
               ? -1
               : req.source_level + 1) ||
      (request.grandparent_level() != -1 &&
       (request.grandparent_level() != req.source_level + 2 ||
        request.grandparent_level() >= config::kNumLevels)) ||
      (req.is_l0_intra &&
       (req.source_level != 0 || request.output_level() != -1 ||
        request.grandparent_level() != -1))) {
    response->set_status(
        "InvalidArgument: invalid compaction reservation levels");
    return;
  }
  req.input_files.assign(request.input_files().begin(),
                         request.input_files().end());
  const int32_t source_level = request.source_level();
  req.source_write = {request.source_lo(), request.source_hi(), source_level,
                      false, req.is_l0_intra};
  if (request.output_level() >= 0) {
    req.output_write = {request.output_lo(), request.output_hi(),
                        request.output_level(), false};
  } else {
    req.output_write.level = -1;
  }
  if (request.grandparent_level() >= 0) {
    req.grandparent_read = {request.grandparent_lo(), request.grandparent_hi(),
                            request.grandparent_level(), true};
  } else {
    req.grandparent_read.level = -1;
  }
  auto fill_reserved_snapshot = [&]() {
    std::vector<uint64_t> reserved_files;
    reservation_table_->CopyReservedFiles(&reserved_files);
    for (uint64_t file_number : reserved_files) {
      response->add_reserved_files(file_number);
    }
    std::vector<ClosedInterval> reserved_intervals;
    reservation_table_->CopyReservedIntervals(&reserved_intervals);
    for (const ClosedInterval& interval : reserved_intervals) {
      auto* out = response->add_reserved_intervals();
      out->set_level(interval.level);
      out->set_lo(interval.lo);
      out->set_hi(interval.hi);
      out->set_is_read(interval.is_read);
      out->set_is_l0_intra(interval.is_l0_intra);
    }
  };
  mutex_.Lock();
  Status s = TryReserveCompactionLocked(&req, storage_epoch, storage_transition,
                                        nullptr);
  const auto input_gc = versions_->current()->GcMeta();
  const int storage_slot = options_.which_copy;
  mutex_.Unlock();
  if (s.ok()) {
    s = AcquireSubworkHold(req.owner_node_id, {req.job_id, req.attempt},
                           storage_slot, input_gc.vt_seq);
    if (s.ok())
      s = authority_->PersistReserve(req);
    else
      reservation_table_->Release(req.job_id, req.attempt, false);
    if (!s.ok()) {
      NotifyProtectionDrain();
      const auto release = ReleaseSubworkHold({req.job_id, req.attempt});
      if (!release.ok()) s = release;
    }
  }
  fill_reserved_snapshot();
  response->set_preserve_tombstones(req.window.preserve_tombstones);
  response->set_window_min_cutoff(req.window.window_min_cutoff);
  if (!s.ok()) {
    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_rsv result=conflict nfiles=", req.input_files.size(),
          " src_level=", req.source_level, " err=", s.ToString());
    }
    const std::string status = s.ToString();
    response->set_status(
        s.IsNotFound() &&
                status == Status::NotFound(kReserveInputNotLive).ToString()
            ? kReserveInputNotLive
            : status);
    return;
  }
  response->set_job_id(req.job_id);
}

}  // namespace leveldb
