#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "leveldb/comparator.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"

namespace leveldb {

enum class ReservationState {
  kReserved,
  kCommitted,
  kAborted,
};

inline bool ReservationHoldsTokens(ReservationState state) {
  return state == ReservationState::kReserved;
}

inline constexpr const char kReserveInputNotLive[] = "input file not live";

inline constexpr uint64_t kReservationHeartbeatMs = 3000;

inline bool IsStaleMirrorReserveStatus(const Slice& status) {
  return status == kReserveInputNotLive;
}

inline bool IsStaleEpochStatus(const Slice& status) {
  return status.starts_with("InvalidArgument: stale ");
}

struct ClosedInterval {
  std::string lo;
  std::string hi;
  int level = 0;
  bool is_read = false;
  bool is_l0_intra = false;
};

struct WindowProtection {
  bool preserve_tombstones = false;
  uint64_t window_min_cutoff = 0;
};

struct ReserveRequest {
  uint64_t job_id = 0;
  uint64_t epoch = 1;
  uint64_t membership_epoch = 1;
  uint64_t attempt = 1;
  int source_level = 0;
  uint32_t shard_id = 0;
  uint32_t owner_node_id = 0;
  uint32_t source_input_count = 0;
  std::vector<uint64_t> input_files;
  ClosedInterval source_write;
  ClosedInterval output_write;
  ClosedInterval grandparent_read;
  bool is_l0_intra = false;
  WindowProtection window;
};

class CompactionReservationTable {
 public:
  explicit CompactionReservationTable(const Comparator* user_cmp);

  Status TryReserve(const ReserveRequest& req);
  Status Release(uint64_t job_id, uint64_t attempt, bool committed);
  // Drop every live job and rebuild tokens. Failover installs a copy
  // fileset whose numbers collide with in-flight jobs on the dead slot;
  // those reservations must not participate in the new Version's score.
  void ReleaseAll();

  bool ContainsFile(uint64_t file_number) const;
  bool IntervalConflicts(const ClosedInterval& candidate) const;
  void CopyReservedFiles(std::vector<uint64_t>* out) const;
  void CopyReservedIntervals(std::vector<ClosedInterval>* out) const;
  bool HasAnyL0Reservation() const;
  int ReservedJobCount() const;
  // True when the (job_id, attempt) pair still holds a live (kReserved) token.
  bool ContainsJob(uint64_t job_id, uint64_t attempt) const;
  bool GetJob(uint64_t job_id, ReserveRequest* req,
              ReservationState* state) const;
  std::vector<ReserveRequest> LiveJobs() const;

 private:
  struct LiveJob {
    ReserveRequest req;
    ReservationState state = ReservationState::kReserved;
    uint32_t owner_node_id = 0;
  };

  bool ConflictsLocked(const ReserveRequest& req) const;
  bool IntervalConflicts(const ClosedInterval& a,
                         const ClosedInterval& b) const;
  void RebuildTokensLocked();
  LiveJob* FindJobLocked(uint64_t job_id, uint64_t attempt);
  const LiveJob* FindJobLocked(uint64_t job_id, uint64_t attempt) const;
  void InsertTokensLocked(const ReserveRequest& req);

  const Comparator* user_cmp_;
  mutable std::mutex mu_;
  std::unordered_set<uint64_t> files_;
  std::vector<ClosedInterval> intervals_;
  std::vector<LiveJob> jobs_;
};

bool UserKeyIntervalsOverlap(const Comparator* cmp, const Slice& a_lo,
                             const Slice& a_hi, const Slice& b_lo,
                             const Slice& b_hi);

}  // namespace leveldb
