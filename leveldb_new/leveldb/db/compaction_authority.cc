#include "db/compaction_authority.h"

#include <algorithm>
#include <cassert>
#include "util/coding.h"

#include "db/compaction_ledger.h"
#include "db/planner_shard.h"
#include "db/tombstone_gc.h"

namespace leveldb {

std::string EncodeMainAuthority(const MainAuthorityRecord& r) {
  std::string out;
  PutFixed64(&out, r.authority_epoch);
  PutFixed32(&out, static_cast<uint32_t>(r.state));
  PutFixed32(&out, r.main_node_id);
  PutFixed64(&out, r.main_boot_inc);
  PutLengthPrefixedSlice(&out, r.main_rpc_endpoint);
  PutFixed64(&out, r.membership_epoch);
  PutFixed32(&out, r.ordered_live_compute_nodes.size());
  for (auto id : r.ordered_live_compute_nodes) PutFixed32(&out, id);
  PutFixed64(&out, r.replica_config_epoch);
  PutFixed32(&out, r.current_primary_slot);
  PutFixed32(&out, r.replica_slot_owners.size());
  for (auto [slot, owner] : r.replica_slot_owners) {
    PutFixed32(&out, slot);
    PutFixed32(&out, owner);
  }
  PutFixed32(&out, r.has_pending_add_replica);
  PutFixed32(&out, r.pending_add_replica_slot);
  PutFixed32(&out, r.pending_add_replica_stage);
  PutLengthPrefixedSlice(&out, r.pending_add_replica_target);
  PutLengthPrefixedSlice(&out, r.capability_digest);
  return out;
}

Status DecodeMainAuthority(Slice data, MainAuthorityRecord* record) {
  MainAuthorityRecord r;
  const auto invalid = [] {
    return Status::Corruption("invalid main authority");
  };
  auto number = [&](auto& value) {
    if (data.size() < sizeof(value)) return false;
    value = sizeof(value) == 8 ? DecodeFixed64(data.data())
                               : DecodeFixed32(data.data());
    data.remove_prefix(sizeof(value));
    return true;
  };
  auto str = [&](std::string& value) {
    Slice part;
    if (!GetLengthPrefixedSlice(&data, &part)) return false;
    value = part.ToString();
    return true;
  };
  uint32_t state, count, pending;
  if (!number(r.authority_epoch) || !r.authority_epoch || !number(state) ||
      state > 1 || !number(r.main_node_id) || !number(r.main_boot_inc) ||
      !str(r.main_rpc_endpoint) || !number(r.membership_epoch) ||
      !number(count) || count > data.size() / 4)
    return invalid();
  r.state = static_cast<MainAuthorityState>(state);
  r.ordered_live_compute_nodes.resize(count);
  for (auto& id : r.ordered_live_compute_nodes)
    if (!number(id)) return invalid();
  if (!number(r.replica_config_epoch) || !number(r.current_primary_slot) ||
      !number(count) || count > data.size() / 8)
    return invalid();
  r.replica_slot_owners.resize(count);
  for (auto& [slot, owner] : r.replica_slot_owners) {
    if (!number(slot) || !number(owner)) return invalid();
  }
  if (!number(pending) || pending > 1 || !number(r.pending_add_replica_slot) ||
      !number(r.pending_add_replica_stage) ||
      !str(r.pending_add_replica_target) || !str(r.capability_digest) ||
      !data.empty())
    return invalid();
  r.has_pending_add_replica = pending;
  *record = std::move(r);
  return Status::OK();
}

Status CheckMainAuthorityCas(const MainAuthorityRecord* old, int32_t version,
                             int32_t expected,
                             const MainAuthorityRecord& next) {
  const auto reject = [] {
    return Status::Aborted("invalid main authority transition");
  };
  if (version != expected || !next.main_boot_inc || !next.authority_epoch ||
      next.main_rpc_endpoint.empty())
    return reject();
  const bool ready = next.state == MainAuthorityState::kReady;
  if (!ready && next.state != MainAuthorityState::kRecovering) return reject();
  if (!old) {
    return version == -1 && ready && next.authority_epoch == 1 ? Status::OK()
                                                               : reject();
  }
  if (version < 0 || version == INT32_MAX) return reject();
  const bool same = old->main_node_id == next.main_node_id &&
                    old->main_boot_inc == next.main_boot_inc;
  if (next.authority_epoch == old->authority_epoch) {
    return ready && same && old->main_rpc_endpoint == next.main_rpc_endpoint &&
                   next.membership_epoch >= old->membership_epoch &&
                   next.replica_config_epoch >= old->replica_config_epoch
               ? Status::OK()
               : reject();
  }
  if (old->state != MainAuthorityState::kReady || same ||
      next.authority_epoch != old->authority_epoch + 1 ||
      (!ready &&
       (old->ordered_live_compute_nodes.size() < 2 || !old->main_boot_inc)))
    return reject();
  return Status::OK();
}

uint64_t ComputeSafeFileNumberFloor(uint64_t manifest_next, uint64_t shared_hi,
                                    uint64_t discovered, uint64_t reported) {
  return std::max({manifest_next, shared_hi,
                   discovered == UINT64_MAX ? UINT64_MAX : discovered + 1,
                   reported});
}

CompactionAuthority::CompactionAuthority(CompactionReservationTable* table,
                                         CompactionLedger* ledger,
                                         FileNumberIssuer* issuer)
    : table_(table), ledger_(ledger), issuer_(issuer) {}

Status CompactionAuthority::CheckEpochs(
    uint64_t request_epoch, uint64_t request_membership_epoch) const {
  std::lock_guard<std::mutex> lk(epoch_mu_);
  if (request_epoch != epoch_.epoch) {
    return Status::InvalidArgument("stale authority epoch");
  }
  if (request_membership_epoch != membership_epoch_) {
    return Status::InvalidArgument("stale membership epoch");
  }
  return Status::OK();
}

Status CompactionAuthority::RecoverLedger(
    std::vector<std::pair<uint64_t, ReservationState>>* states,
    std::vector<std::string>* cursors, uint64_t* file_number_hi,
    std::vector<RecoveredReservation>* jobs) {
  std::lock_guard<std::mutex> lk(ledger_mu_);
  std::vector<RecordedFileNumberLease> leases;
  Status status =
      ledger_->Recover(states, cursors, file_number_hi, jobs, &leases);
  if (!status.ok()) return status;
  file_number_leases_.clear();
  for (const auto& lease : leases) {
    file_number_leases_.emplace_back(lease.requester, lease.range);
  }
  if (jobs != nullptr) {
    for (const auto& job : *jobs) {
      if (job.req.job_id >= kJobIdLimit || job.req.attempt > UINT16_MAX)
        return Status::Corruption("invalid ledger job identity");
      if (ReservationHoldsTokens(job.state)) {
        active_attempts_[job.req.owner_node_id].emplace(job.req.job_id,
                                                        job.req.attempt);
      } else {
        retired_attempts_.emplace(job.req.job_id, job.req.attempt);
        if (job.state == ReservationState::kCommitted) {
          committed_attempts_[job.req.owner_node_id].emplace(job.req.job_id,
                                                             job.req.attempt);
        }
      }
    }
  }
  return status;
}

Status CompactionAuthority::OpenLedgerForAppend() {
  std::lock_guard<std::mutex> lk(ledger_mu_);
  return ledger_->OpenForAppend();
}

Status CompactionAuthority::LeaseFileNumbers(uint64_t request_epoch,
                                             uint64_t request_membership_epoch,
                                             ProcessIdentity requester,
                                             FileNumberRange* out) {
  std::lock_guard<std::mutex> lk(ledger_mu_);
  if (fenced_owners_.contains(requester.physical_node_id)) {
    return Status::Aborted("file number lease owner is fenced");
  }
  Status epoch_status = CheckEpochs(request_epoch, request_membership_epoch);
  if (!epoch_status.ok()) {
    return epoch_status;
  }
  const FileNumberRange range = issuer_->Peek(kFileNumberLeaseCount);
  if (!range.valid()) return Status::IOError("file numbers exhausted");
  if (persist_hi_) {
    Status persisted = persist_hi_(range.limit, 0);
    if (!persisted.ok()) return persisted;
  }
  // Persist BEFORE the numbers become visible: a crash between Peek and the
  // ledger append would otherwise re-issue the same range after restart and
  // collide with files already written (the known EEXIST failure).
  Status s =
      ledger_->AppendLease(range.start, kFileNumberLeaseCount, requester);
  if (s.ok()) {
    s = ledger_->Sync();
  }
  if (!s.ok()) {
    return s;
  }
  issuer_->CommitTake(range);
  file_number_leases_.emplace_back(requester, range);
  *out = range;
  return Status::OK();
}

void CompactionAuthority::RevokeLeasesForProcess(ProcessIdentity requester) {
  std::lock_guard lock(ledger_mu_);
  std::erase_if(file_number_leases_,
                [&](const auto& lease) { return lease.first == requester; });
}

std::vector<FileNumberRange> CompactionAuthority::FileNumberLeasesFor(
    ProcessIdentity requester) {
  std::lock_guard lock(ledger_mu_);
  std::vector<FileNumberRange> ranges;
  for (const auto& [owner, range] : file_number_leases_) {
    if (owner == requester) ranges.push_back(range);
  }
  return ranges;
}

Status CompactionAuthority::BeginProtection(
    uint64_t token, std::vector<CompactionAttempt>* drain_l5_out) {
  drain_l5_out->clear();
  std::unique_lock lock(protection_mu_);
  const bool first = protection_holders_.empty();
  protection_holders_.insert(token);
  if (!first) {
    protection_drained_.wait(lock, [&] { return !protection_draining_; });
    return protection_holders_.contains(token)
               ? Status::OK()
               : Status::Aborted("global compaction drain failed");
  }
  for (const auto& job : table_->LiveJobs()) {
    if (job.source_level == kBottomOutputInputLevel) {
      drain_l5_out->emplace_back(job.job_id, job.attempt);
    }
  }
  protection_draining_ = !drain_l5_out->empty();
  return Status::OK();
}

void CompactionAuthority::CompleteProtectionDrain(const Status& status) {
  std::lock_guard lock(protection_mu_);
  assert(protection_draining_);
  if (!status.ok()) protection_holders_.clear();
  protection_draining_ = false;
  protection_drained_.notify_all();
}

void CompactionAuthority::EndProtection(uint64_t token) {
  std::lock_guard lock(protection_mu_);
  protection_holders_.erase(token);
}

Status CompactionAuthority::TryReserveInMemory(ReserveRequest* req) {
  Status epoch_status = CheckEpochs(req->epoch, req->membership_epoch);
  if (!epoch_status.ok()) {
    return epoch_status;
  }
  if (req->attempt > UINT16_MAX || req->job_id >= kJobIdLimit ||
      (persist_hi_ && req->job_id != 0))
    return Status::InvalidArgument("invalid job identity");
  if (req->job_id == 0) {
    std::lock_guard lock(job_mu_);
    if (next_job_id_ >= kJobIdLimit)
      return Status::IOError("job ids exhausted");
    if (persist_hi_ && next_job_id_ >= job_limit_) {
      const auto limit = std::min(kJobIdLimit, next_job_id_ + 1024);
      Status persisted = persist_hi_(0, limit);
      if (!persisted.ok()) return persisted;
      job_limit_ = limit;
    }
    req->job_id = next_job_id_++;
  }
  req->attempt = 1;
  std::lock_guard lock(protection_mu_);
  req->window = {!protection_holders_.empty(), 0};
  return table_->TryReserve(*req);
}

Status CompactionAuthority::PersistReserve(const ReserveRequest& req) {
  std::lock_guard<std::mutex> lk(ledger_mu_);
  Status s = CheckEpochs(req.epoch, req.membership_epoch);
  if (s.ok() && fenced_owners_.contains(req.owner_node_id)) {
    s = Status::NotFound("compaction reservation was fenced");
  }
  if (s.ok())
    s = CheckCommit(req.job_id, req.attempt, req.epoch, req.membership_epoch);
  if (s.ok()) s = ledger_->AppendReserve(req);
  if (s.ok()) s = ledger_->Sync();
  if (s.ok()) {
    active_attempts_[req.owner_node_id].emplace(req.job_id, req.attempt);
    retired_attempts_.erase({req.job_id, req.attempt});
  } else {
    table_->Release(req.job_id, req.attempt, false);
  }
  return s;
}

Status CompactionAuthority::PersistAndReleaseJob(
    uint64_t job_id, uint64_t attempt, bool committed, uint32_t shard_id,
    const Slice& cursor, bool has_cursor,
    const std::vector<std::pair<uint32_t, std::string>>& all_cursors_snapshot,
    uint64_t cursor_snapshot_generation) {
  std::lock_guard<std::mutex> lk(ledger_mu_);
  ReserveRequest req;
  if (!table_->GetJob(job_id, &req, nullptr) || req.attempt != attempt) {
    return Status::NotFound("unknown or already released compaction job");
  }
  if (committed)
    committed_attempts_[req.owner_node_id].emplace(job_id, attempt);
  const bool persist_cursor =
      committed && has_cursor && shard_id < kPlannerShardCount &&
      !cursor.empty() &&
      cursor_snapshot_generation >= persisted_cursor_generations_[shard_id];
  Status s = ledger_->AppendRelease(job_id, attempt, committed);
  if (s.ok() && persist_cursor) s = ledger_->AppendCursor(shard_id, cursor);
  if (s.ok()) s = ledger_->Sync();
  if (!s.ok()) return s;

  s = table_->Release(job_id, attempt, committed);
  if (!s.ok()) return s;
  active_attempts_[req.owner_node_id].erase({job_id, attempt});
  retired_attempts_.emplace(job_id, attempt);
  if (persist_cursor) {
    persisted_cursor_generations_[shard_id] = cursor_snapshot_generation;
  }
  // Callers capture under DBImpl::mutex_, then may reach ledger_mu_ out of
  // order.
  if (cursor_snapshot_generation >= cursor_snapshot_generation_) {
    cursor_snapshot_generation_ = cursor_snapshot_generation;
    checkpoint_cursors_ = all_cursors_snapshot;
  }
  if (table_->ReservedJobCount() == 0) {
    s = ledger_->RotateWithCheckpoint(issuer_->next(), checkpoint_cursors_);
  }
  return s;
}

void CompactionAuthority::FenceOwner(uint32_t owner) {
  std::lock_guard lock(ledger_mu_);
  fenced_owners_.insert(owner);
}

void CompactionAuthority::RecordCommitted(uint32_t owner,
                                          CompactionAttempt attempt) {
  std::lock_guard lock(ledger_mu_);
  committed_attempts_[owner].insert(attempt);
}

Status CompactionAuthority::AbortOwner(
    uint32_t owner, std::vector<CompactionAttempt>* aborted) {
  std::lock_guard lock(ledger_mu_);
  if (!fenced_owners_.contains(owner)) {
    return Status::InvalidArgument("compaction owner has not been fenced");
  }
  auto& active = active_attempts_[owner];
  const auto& committed = committed_attempts_[owner];
  for (auto it = active.begin(); it != active.end();) {
    const auto [job_id, attempt] = *it;
    const bool installed = committed.contains(*it);
    Status s = ledger_->AppendRelease(job_id, attempt, installed);
    if (s.ok()) s = ledger_->Sync();
    if (!s.ok()) return s;
    s = table_->Release(job_id, attempt, installed);
    if (!s.ok() && !s.IsNotFound()) return s;
    if (!installed) aborted->push_back(*it);
    retired_attempts_.insert(*it);
    it = active.erase(it);
  }
  return Status::OK();
}

std::set<CompactionAttempt> CompactionAuthority::CommittedAttempts(
    uint32_t owner) {
  std::lock_guard lock(ledger_mu_);
  return committed_attempts_[owner];
}

std::vector<CompactionAttempt> CompactionAuthority::RetiredAttempts(
    const std::vector<CompactionAttempt>& attempts) {
  if (attempts.empty()) return {};
  // A stale lower bound can only defer pruning until the next credit RPC.
  uint64_t next;
  {
    std::lock_guard lock(job_mu_);
    next = next_job_id_;
  }
  std::lock_guard lock(ledger_mu_);
  std::vector<CompactionAttempt> retired;
  for (const auto& attempt : attempts) {
    if (retired_attempts_.contains(attempt)) {
      retired.push_back(attempt);
      continue;
    }
    // Checkpoints discard releases, but the durable issuer never reuses IDs.
    // Receipts can only originate after PersistReserve. Recovery populates
    // active_attempts_ before restoring tokens, and live reserves do the
    // reverse.
    const auto [id, number] = attempt;
    if (id == 0 || id >= next) continue;
    if (std::any_of(
            active_attempts_.begin(), active_attempts_.end(),
            [&](const auto& owner) { return owner.second.contains(attempt); }))
      continue;
    ReserveRequest req;
    if (!table_->GetJob(id, &req, nullptr) || number < req.attempt)
      retired.push_back(attempt);
  }
  return retired;
}

void CompactionAuthority::SetNextJobId(uint64_t next) {
  std::lock_guard lock(job_mu_);
  next_job_id_ = std::max(next_job_id_, next);
}

Status CompactionAuthority::CheckCommit(uint64_t job_id, uint64_t attempt,
                                        uint64_t request_epoch,
                                        uint64_t request_membership_epoch) {
  ReserveRequest req;
  if (!table_->GetJob(job_id, &req, nullptr) || req.attempt != attempt) {
    return Status::NotFound("unknown compaction job for commit check");
  }
  std::lock_guard lock(epoch_mu_);
  if (request_epoch != epoch_.epoch) {
    return Status::InvalidArgument("stale authority epoch");
  }
  if (request_membership_epoch < req.membership_epoch ||
      request_membership_epoch > membership_epoch_) {
    return Status::InvalidArgument("stale membership epoch");
  }
  return Status::OK();
}

}  // namespace leveldb
