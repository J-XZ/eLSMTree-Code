#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "db/cluster_join.h"
#include "db/compaction_reservation.h"
#include "db/file_number_lease.h"
#include "db/planner_shard.h"

namespace leveldb {

class Env;
class WritableFile;

namespace log {
class Writer;
}

struct RecoveredReservation {
  ReserveRequest req;
  ReservationState state = ReservationState::kAborted;
};

struct RecordedFileNumberLease {
  ProcessIdentity requester;
  FileNumberRange range;
};

class CompactionLedger {
 public:
  CompactionLedger(Env* env, std::string fname);
  ~CompactionLedger();

  Status OpenForAppend();
  Status AppendReserve(const ReserveRequest& req);
  Status AppendRelease(uint64_t job_id, uint64_t attempt, bool committed);
  // Persist the per-shard cursor (InternalKey::Encode() bytes; an empty slice
  // clears). Caller must Sync(); shard_id must be < kPlannerShardCount.
  Status AppendCursor(uint32_t shard_id, const Slice& cursor_encoded);
  Status AppendLease(uint64_t start, uint64_t count, ProcessIdentity requester);
  Status Sync();

  // Replays job states into *out_last. Optional outputs: per-shard cursors
  // (resized to kPlannerShardCount, later records win), the file-number
  // high-water (max over type=5 end and type=6 next), and the full last
  // ReserveRequest per job (max attempt wins). Inflight jobs stay
  // kReserved here; DBImpl marks them kExpired when refilling the table.
  // Unknown record types after a valid prefix are still treated as a torn tail.
  Status Recover(std::vector<std::pair<uint64_t, ReservationState>>* out_last,
                 std::vector<std::string>* out_cursors = nullptr,
                 uint64_t* out_file_number_hi = nullptr,
                 std::vector<RecoveredReservation>* out_jobs = nullptr,
                 std::vector<RecordedFileNumberLease>* out_leases = nullptr);
  Status RotateWithCheckpoint(
      uint64_t file_number_watermark,
      const std::vector<std::pair<uint32_t, std::string>>& shard_cursors);

  const std::string& filename() const { return fname_; }

 private:
  Env* env_;
  std::string fname_;
  WritableFile* dest_ = nullptr;
  log::Writer* writer_ = nullptr;
};

}  // namespace leveldb
