#include "db/compaction_reservation.h"

#include <cassert>

namespace leveldb {

bool UserKeyIntervalsOverlap(const Comparator* cmp, const Slice& a_lo,
                             const Slice& a_hi, const Slice& b_lo,
                             const Slice& b_hi) {
  assert(cmp != nullptr);
  return cmp->Compare(a_lo, b_hi) <= 0 && cmp->Compare(b_lo, a_hi) <= 0;
}

CompactionReservationTable::CompactionReservationTable(
    const Comparator* user_cmp)
    : user_cmp_(user_cmp) {
  assert(user_cmp_ != nullptr);
}

bool CompactionReservationTable::IntervalConflicts(
    const ClosedInterval& a, const ClosedInterval& b) const {
  if (a.level < 0 || b.level < 0 || a.level != b.level) {
    return false;
  }
  if ((a.is_read && b.is_read) ||
      (a.level == 0 && a.is_l0_intra && b.is_l0_intra)) {
    return false;
  }
  return UserKeyIntervalsOverlap(user_cmp_, Slice(a.lo), Slice(a.hi),
                                 Slice(b.lo), Slice(b.hi));
}

bool CompactionReservationTable::ConflictsLocked(
    const ReserveRequest& req) const {
  for (uint64_t file_number : req.input_files) {
    if (files_.find(file_number) != files_.end()) {
      return true;
    }
  }

  for (const ClosedInterval& existing : intervals_) {
    if (IntervalConflicts(existing, req.source_write) ||
        IntervalConflicts(existing, req.output_write) ||
        IntervalConflicts(existing, req.grandparent_read)) {
      return true;
    }
  }
  return false;
}

bool CompactionReservationTable::IntervalConflicts(
    const ClosedInterval& candidate) const {
  if (candidate.level < 0) return false;
  std::lock_guard<std::mutex> lock(mu_);
  for (const ClosedInterval& existing : intervals_) {
    if (IntervalConflicts(existing, candidate)) return true;
  }
  return false;
}

void CompactionReservationTable::InsertTokensLocked(const ReserveRequest& req) {
  for (uint64_t file_number : req.input_files) {
    files_.insert(file_number);
  }
  if (req.source_write.level >= 0) {
    intervals_.push_back(req.source_write);
  }
  if (req.output_write.level >= 0) {
    intervals_.push_back(req.output_write);
  }
  if (req.grandparent_read.level >= 0) {
    intervals_.push_back(req.grandparent_read);
  }
}

void CompactionReservationTable::RebuildTokensLocked() {
  files_.clear();
  intervals_.clear();
  for (const LiveJob& job : jobs_) {
    if (!ReservationHoldsTokens(job.state)) {
      continue;
    }
    InsertTokensLocked(job.req);
  }
}

CompactionReservationTable::LiveJob* CompactionReservationTable::FindJobLocked(
    uint64_t job_id, uint64_t attempt) {
  for (LiveJob& job : jobs_) {
    if (job.req.job_id == job_id && job.req.attempt == attempt) {
      return &job;
    }
  }
  return nullptr;
}

const CompactionReservationTable::LiveJob*
CompactionReservationTable::FindJobLocked(uint64_t job_id,
                                          uint64_t attempt) const {
  for (const LiveJob& job : jobs_) {
    if (job.req.job_id == job_id && job.req.attempt == attempt) {
      return &job;
    }
  }
  return nullptr;
}

Status CompactionReservationTable::TryReserve(const ReserveRequest& req) {
  std::lock_guard<std::mutex> lock(mu_);
  if (ConflictsLocked(req)) {
    return Status::InvalidArgument("compaction reservation conflict");
  }

  LiveJob job;
  job.req = req;
  job.owner_node_id = req.owner_node_id;
  jobs_.push_back(std::move(job));
  InsertTokensLocked(req);
  return Status::OK();
}

Status CompactionReservationTable::Release(uint64_t job_id, uint64_t attempt,
                                           bool committed) {
  std::lock_guard<std::mutex> lock(mu_);
  LiveJob* found = FindJobLocked(job_id, attempt);
  if (found == nullptr || !ReservationHoldsTokens(found->state)) {
    return Status::OK();
  }

  found->state =
      committed ? ReservationState::kCommitted : ReservationState::kAborted;
  RebuildTokensLocked();
  return Status::OK();
}

void CompactionReservationTable::ReleaseAll() {
  std::lock_guard<std::mutex> lock(mu_);
  jobs_.clear();
  RebuildTokensLocked();
}

bool CompactionReservationTable::ContainsFile(uint64_t file_number) const {
  std::lock_guard<std::mutex> lock(mu_);
  return files_.find(file_number) != files_.end();
}

void CompactionReservationTable::CopyReservedFiles(
    std::vector<uint64_t>* out) const {
  std::lock_guard<std::mutex> lock(mu_);
  out->assign(files_.begin(), files_.end());
}

void CompactionReservationTable::CopyReservedIntervals(
    std::vector<ClosedInterval>* out) const {
  std::lock_guard<std::mutex> lock(mu_);
  out->assign(intervals_.begin(), intervals_.end());
}

bool CompactionReservationTable::HasAnyL0Reservation() const {
  std::lock_guard<std::mutex> lock(mu_);
  for (const LiveJob& job : jobs_) {
    if (ReservationHoldsTokens(job.state) && job.req.source_level == 0) {
      return true;
    }
  }
  return false;
}

int CompactionReservationTable::ReservedJobCount() const {
  std::lock_guard<std::mutex> lock(mu_);
  int count = 0;
  for (const LiveJob& job : jobs_) {
    if (ReservationHoldsTokens(job.state)) {
      ++count;
    }
  }
  return count;
}

bool CompactionReservationTable::ContainsJob(uint64_t job_id,
                                             uint64_t attempt) const {
  std::lock_guard<std::mutex> lock(mu_);
  const LiveJob* found = FindJobLocked(job_id, attempt);
  return found != nullptr && found->state == ReservationState::kReserved;
}

bool CompactionReservationTable::GetJob(uint64_t job_id, ReserveRequest* req,
                                        ReservationState* state) const {
  std::lock_guard<std::mutex> lock(mu_);
  for (const LiveJob& job : jobs_) {
    if (job.req.job_id != job_id || !ReservationHoldsTokens(job.state)) {
      continue;
    }
    if (req != nullptr) {
      *req = job.req;
    }
    if (state != nullptr) {
      *state = job.state;
    }
    return true;
  }
  return false;
}

std::vector<ReserveRequest> CompactionReservationTable::LiveJobs() const {
  std::lock_guard lock(mu_);
  std::vector<ReserveRequest> reservations;
  for (const auto& job : jobs_) {
    if (ReservationHoldsTokens(job.state)) reservations.push_back(job.req);
  }
  return reservations;
}

}  // namespace leveldb
