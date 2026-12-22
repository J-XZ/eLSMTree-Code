// P1-01 module 6: in-process Version Authority facade.
//
// One code path for every authority operation so the main process cannot
// drift from the RPC surface. It serializes durable reservation and lease
// updates for the DB's reservation table and ledger.
#ifndef STORAGE_LEVELDB_DB_COMPACTION_AUTHORITY_H_
#define STORAGE_LEVELDB_DB_COMPACTION_AUTHORITY_H_

#include <array>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "db/cluster_join.h"
#include "db/compaction_reservation.h"
#include "db/file_number_lease.h"
#include "db/planner_shard.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"

namespace leveldb {

class CompactionLedger;
struct RecoveredReservation;

enum class MainAuthorityState { kReady, kRecovering };

struct MainAuthorityRecord {
  uint64_t authority_epoch = 0;
  MainAuthorityState state = MainAuthorityState::kReady;
  uint32_t main_node_id = 0;
  uint64_t main_boot_inc = 0;
  std::string main_rpc_endpoint;
  uint64_t membership_epoch = 1;
  std::vector<uint32_t> ordered_live_compute_nodes;
  uint64_t replica_config_epoch = 1;
  uint32_t current_primary_slot = 0;
  std::vector<std::pair<uint32_t, uint32_t>> replica_slot_owners;
  bool has_pending_add_replica = false;
  uint32_t pending_add_replica_slot = 0;
  int32_t pending_add_replica_stage = 0;
  std::string pending_add_replica_target;
  std::string capability_digest;
  bool operator==(const MainAuthorityRecord&) const = default;
};

std::string EncodeMainAuthority(const MainAuthorityRecord& record);
Status DecodeMainAuthority(Slice data, MainAuthorityRecord* record);
Status CheckMainAuthorityCas(const MainAuthorityRecord* current,
                             int32_t version, int32_t expected,
                             const MainAuthorityRecord& next);

constexpr uint64_t kJobIdLimit = uint64_t{1} << 47;
uint64_t ComputeSafeFileNumberFloor(uint64_t manifest_next, uint64_t shared_hi,
                                    uint64_t max_discovered_file,
                                    uint64_t reported_lease_hi);

struct AuthorityEpoch {
  uint32_t owner_node_id = 0;
  uint64_t epoch = 1;
};

using CompactionAttempt = std::pair<uint64_t, uint64_t>;

class CompactionAuthority {
 public:
  CompactionAuthority(CompactionReservationTable* table,
                      CompactionLedger* ledger, FileNumberIssuer* issuer);

  void SetEpoch(AuthorityEpoch e) {
    std::lock_guard<std::mutex> lk(epoch_mu_);
    epoch_ = e;
  }
  AuthorityEpoch epoch() const {
    std::lock_guard<std::mutex> lk(epoch_mu_);
    return epoch_;
  }
  void SetMembershipEpoch(uint64_t e) {
    std::lock_guard<std::mutex> lk(epoch_mu_);
    membership_epoch_ = e;
  }
  uint64_t membership_epoch() const {
    std::lock_guard<std::mutex> lk(epoch_mu_);
    return membership_epoch_;
  }

  Status CheckEpochs(uint64_t request_epoch,
                     uint64_t request_membership_epoch) const;

  Status RecoverLedger(
      std::vector<std::pair<uint64_t, ReservationState>>* states,
      std::vector<std::string>* cursors, uint64_t* file_number_hi,
      std::vector<RecoveredReservation>* jobs);
  Status OpenLedgerForAppend();

  // Ledger operations run without DBImpl::mutex_; the table lock is a leaf.
  Status LeaseFileNumbers(uint64_t request_epoch,
                          uint64_t request_membership_epoch,
                          ProcessIdentity requester, FileNumberRange* out);
  void RevokeLeasesForProcess(ProcessIdentity requester);
  std::vector<FileNumberRange> FileNumberLeasesFor(ProcessIdentity requester);
  Status BeginProtection(uint64_t token,
                         std::vector<CompactionAttempt>* drain_l5_out);
  void CompleteProtectionDrain(const Status& status);
  void EndProtection(uint64_t token);

  Status TryReserveInMemory(ReserveRequest* req);
  Status PersistReserve(const ReserveRequest& req);
  Status PersistAndReleaseJob(
      uint64_t job_id, uint64_t attempt, bool committed, uint32_t shard_id,
      const Slice& cursor, bool has_cursor,
      const std::vector<std::pair<uint32_t, std::string>>& all_cursors_snapshot,
      uint64_t cursor_snapshot_generation = 0);
  // Installed once during recovery. Zero leaves the other issuer unchanged.
  using PersistHighWater = std::function<Status(uint64_t, uint64_t)>;
  void SetHighWaterPersister(PersistHighWater persist) {
    persist_hi_ = std::move(persist);
  }
  void SetNextJobId(uint64_t next);
  void FenceOwner(uint32_t owner);
  void RecordCommitted(uint32_t owner, CompactionAttempt attempt);
  Status AbortOwner(uint32_t owner, std::vector<CompactionAttempt>* aborted);
  std::set<CompactionAttempt> CommittedAttempts(uint32_t owner);
  std::vector<CompactionAttempt> RetiredAttempts(
      const std::vector<CompactionAttempt>& attempts);

  Status CheckCommit(uint64_t job_id, uint64_t attempt, uint64_t request_epoch,
                     uint64_t request_membership_epoch);

 private:
  std::mutex protection_mu_;
  std::set<uint64_t> protection_holders_;
  std::condition_variable protection_drained_;
  bool protection_draining_ = false;

  CompactionReservationTable* table_;
  CompactionLedger* ledger_;
  FileNumberIssuer* issuer_;
  mutable std::mutex epoch_mu_;
  AuthorityEpoch epoch_{};
  uint64_t membership_epoch_ = 1;
  std::mutex ledger_mu_;
  std::map<uint32_t, std::set<CompactionAttempt>> active_attempts_;
  std::map<uint32_t, std::set<CompactionAttempt>> committed_attempts_;
  std::set<CompactionAttempt> retired_attempts_;
  std::set<uint32_t> fenced_owners_;
  std::vector<std::pair<ProcessIdentity, FileNumberRange>> file_number_leases_;
  uint64_t cursor_snapshot_generation_ = 0;
  std::vector<std::pair<uint32_t, std::string>> checkpoint_cursors_;
  std::array<uint64_t, kPlannerShardCount> persisted_cursor_generations_{};
  // Module 7: Authority-side job-id allocator (main process only).
  PersistHighWater persist_hi_;
  std::mutex job_mu_;
  uint64_t next_job_id_ = 1;
  uint64_t job_limit_ = 1;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_COMPACTION_AUTHORITY_H_
