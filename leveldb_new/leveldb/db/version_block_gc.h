#ifndef STORAGE_LEVELDB_DB_VERSION_BLOCK_GC_H_
#define STORAGE_LEVELDB_DB_VERSION_BLOCK_GC_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "distributed_env_util/zookeeper_client.h"
#include "leveldb/status.h"

namespace leveldb {

inline constexpr size_t kGcStagingChunkMaxPayloadBytes = 192 * 1024;
inline constexpr size_t kGcMaxZkPacketBytes = 1024 * 1024;
inline constexpr size_t kGcReleaseBatchBlocks = 4096;

class VersionBlockGcZk {
 public:
  virtual ~VersionBlockGcZk() = default;
  virtual Status EnsureParentPaths(const std::vector<std::string>& paths) = 0;
  virtual Status CreateNode(const std::string& path, const std::string& data,
                            spdk_env::ZkRequestPriority priority,
                            int32_t* out_version = nullptr) = 0;
  virtual Status GetNode(const std::string& path, std::string* data,
                         int32_t* out_version = nullptr) = 0;
  virtual Status Sync(
      const std::string&,
      spdk_env::ZkRequestPriority = spdk_env::ZkRequestPriority::kForeground) {
    return Status::OK();
  }
  virtual Status SetNode(const std::string& path, const std::string& data,
                         int32_t expected_version,
                         spdk_env::ZkRequestPriority priority,
                         int32_t* out_version = nullptr) = 0;
  virtual Status DeleteNode(const std::string& path, int32_t expected_version,
                            spdk_env::ZkRequestPriority priority) = 0;
  virtual Status GetChildren(const std::string& path,
                             std::vector<std::string>* children,
                             spdk_env::ZkRequestPriority priority) = 0;
  virtual Status Multi(const std::vector<spdk_env::ZkMultiOp>& ops,
                       spdk_env::ZkRequestPriority priority,
                       std::vector<int32_t>* out_versions = nullptr) = 0;
};

class ZookeeperVersionBlockGcZk final : public VersionBlockGcZk {
 public:
  explicit ZookeeperVersionBlockGcZk(spdk_env::ZookeeperClient* client)
      : client_(client) {}

  Status EnsureParentPaths(const std::vector<std::string>& paths) override;
  Status CreateNode(const std::string& path, const std::string& data,
                    spdk_env::ZkRequestPriority priority,
                    int32_t* out_version) override;
  Status GetNode(const std::string& path, std::string* data,
                 int32_t* out_version) override;
  Status Sync(const std::string& path,
              spdk_env::ZkRequestPriority priority) override;
  Status SetNode(const std::string& path, const std::string& data,
                 int32_t expected_version, spdk_env::ZkRequestPriority priority,
                 int32_t* out_version) override;
  Status DeleteNode(const std::string& path, int32_t expected_version,
                    spdk_env::ZkRequestPriority priority) override;
  Status GetChildren(const std::string& path,
                     std::vector<std::string>* children,
                     spdk_env::ZkRequestPriority priority) override;
  Status Multi(const std::vector<spdk_env::ZkMultiOp>& ops,
               spdk_env::ZkRequestPriority priority,
               std::vector<int32_t>* out_versions) override;

 private:
  spdk_env::ZookeeperClient* client_;
};

struct GcSlotState {
  uint64_t admission_ver = 0;
  uint64_t scan_cursor_vt_seq = 0;
  uint64_t admission_floor_vt_seq = 0;
  uint64_t applied_vt_seq = 0;
  uint64_t alloc_hi_seq = 0;
};

enum class VtDecisionState : uint8_t { kPending, kCommitted, kAborted };

struct VtRecord {
  uint64_t vt_seq = 0;
  uint64_t attempt_id = 0;
  std::string staging_dir;
  uint32_t chunk_count = 0;
  uint64_t block_count = 0;
  VtDecisionState state = VtDecisionState::kPending;
};

struct StagingHandle {
  uint64_t db_incarnation = 0;
  uint64_t pool_incarnation = 0;
  int32_t slot_id = 0;
  std::string staging_name;
  uint64_t attempt_id = 0;
  uint32_t chunk_count = 0;
  uint64_t block_count = 0;
  int32_t staging_version = -1;
};

struct GcReclaimStats {
  uint64_t scanned_vts = 0;
  uint64_t skipped_aborted = 0;
  uint64_t reclaimed_vts = 0;
  uint64_t reclaimed_blocks = 0;
  uint64_t cas_retries = 0;
  bool paused_missing_holder = false;
  bool has_more = false;
};

Status EncodeRetiredOffsetsToChunks(const std::vector<uint64_t>& offsets,
                                    std::vector<std::string>* chunks);
Status DecodeRetiredOffsetsFromChunks(const std::vector<std::string>& chunks,
                                      uint32_t expected_chunk_count,
                                      uint64_t expected_block_count,
                                      uint64_t pool_block_limit,
                                      std::vector<uint64_t>* offsets);

class VersionBlockGcSlot {
 public:
  using BlockReleaseFn =
      std::function<Status(uint64_t vt_seq, const std::vector<uint64_t>& blocks,
                           uint32_t batch_index, bool is_final_batch)>;

  VersionBlockGcSlot(VersionBlockGcZk* zk, uint64_t db_incarnation,
                     uint64_t pool_incarnation, int32_t slot_id);

  const std::string& RootPath() const { return root_; }
  static std::string ComputeHolderName(uint32_t node_id, uint64_t boot_inc);
  static std::string SlotOwnerHolderName(uint32_t node_id,
                                         uint64_t incarnation);
  static std::string PinHoldName(int32_t slot, uint64_t owner_epoch,
                                 uint64_t pin_seq);
  static std::string CopyHoldName(int32_t dest_slot, uint64_t stream_epoch,
                                  const std::string& kind,
                                  uint64_t edit_or_flush_id, uint64_t attempt);
  static std::string SnapshotHoldName(uint64_t generation, uint64_t attempt);
  static std::string SubworkHoldName(uint64_t job, uint64_t attempt);
  static std::string StagingName(uint64_t job, uint64_t attempt);
  static std::string VtName(uint64_t seq);

  Status InitializeLayout();
  Status StageRetiredBlocks(uint64_t attempt_id,
                            const std::string& staging_name,
                            const std::vector<uint64_t>& offsets,
                            uint64_t pool_block_limit, StagingHandle* out);
  Status SealPending(const StagingHandle& staging, uint64_t* out_vt_seq);
  Status CommitPendingBatch(const std::vector<uint64_t>& vt_seqs);
  Status AbortPending(uint64_t vt_seq, const std::string& staging_name);
  Status CleanupUnsealedStaging(const std::string& staging_name);
  Status CleanupStaging(const std::string& staging_name);

  Status AdmitOrRegisterHolder(const std::string& holder_name,
                               uint64_t floor_vt_seq);
  Status UpdateHolderFloorMonotonic(const std::string& holder_name,
                                    uint64_t new_floor_vt_seq);
  Status UnregisterHolder(const std::string& holder_name);
  Status AcquireOpHold(const std::string& hold_name, uint64_t pinned_vt_seq,
                       bool require_new = false);
  Status AcquireOpHoldsBatch(
      const std::vector<std::pair<std::string, uint64_t>>& holds);
  Status AcquireOpHoldAtCurrentFloor(const std::string& hold_name);
  Status AcquireOpHoldsAtCurrentFloorBatch(
      const std::vector<std::string>& hold_names);
  Status ReleaseOpHold(const std::string& hold_name);
  Status ReleaseOpHoldsBatch(const std::vector<std::string>& hold_names);

  Status ResolvePendingVts(const std::set<uint64_t>& installed);
  Status RecoverPrimary(const std::set<uint64_t>& installed,
                        const std::set<std::string>& expected_holders,
                        uint64_t pool_block_limit,
                        const BlockReleaseFn& release_fn);
  Status DrainAdmittedPrefix(const std::set<std::string>& expected_holders,
                             uint64_t pool_block_limit,
                             const BlockReleaseFn& release_fn);
  Status ListSubworkOpHolds(uint64_t next_job_id,
                            std::set<std::pair<uint64_t, uint64_t>>* out);
  Status ReleaseTakeoverHolds(
      uint64_t epoch, uint64_t boot, const std::set<int>& destinations,
      const std::set<std::pair<uint64_t, uint64_t>>& attempts,
      uint64_t next_job_id);
  Status ReconcilePendingVtsOnTakeover(
      const std::set<uint64_t>& authoritative_attempt_ids,
      const std::string& old_slot_owner_holder,
      const std::string& new_slot_owner_holder,
      uint64_t new_owner_floor_vt_seq);
  Status ReclaimOnce(const std::set<std::string>& expected_holders,
                     uint64_t pool_block_limit,
                     const BlockReleaseFn& release_fn, uint32_t max_window,
                     GcReclaimStats* stats = nullptr);

 private:
  std::string StatePath() const { return root_ + "/gc_state"; }
  std::string VtPath(uint64_t seq) const {
    return root_ + "/vts/" + VtName(seq);
  }
  Status ReadState(GcSlotState* state, int32_t* version);
  Status ReadStateLocked(GcSlotState* state, int32_t* version);
  void CacheStateWriteLocked(const Status& status, const GcSlotState& state,
                             int32_t version);
  Status ReadVt(uint64_t seq, VtRecord* vt, int32_t* version = nullptr);
  Status ListVts(spdk_env::ZkRequestPriority priority,
                 std::vector<uint64_t>* seqs);
  Status AdmitHolder(const std::string& holder_name, uint64_t floor,
                     const std::string& replaced_holder,
                     bool replace_stale_slot_owners = false);
  Status AcquireOpHolds(
      const std::vector<std::pair<std::string, uint64_t>>& holds,
      bool use_current_floor, bool require_new = false);
  Status ReadFloors(const std::string& parent,
                    const std::set<std::string>& expected_holders,
                    uint64_t* min_floor, bool* missing);
  Status ApplyVt(const VtRecord& vt, uint64_t pool_block_limit,
                 const BlockReleaseFn& release_fn);
  Status CleanupVt(const VtRecord& vt);
  Status CleanupVtsBatch(const std::vector<VtRecord>& vts);
  Status CleanScannedVts(const GcSlotState& state);

  VersionBlockGcZk* zk_;
  const uint64_t db_incarnation_;
  const uint64_t pool_incarnation_;
  const int32_t slot_id_;
  const std::string root_;
  std::mutex reclaim_mu_;
  std::mutex state_mu_;
  std::optional<GcSlotState> cached_state_;
  int32_t cached_state_version_ = -1;
  std::unordered_map<uint64_t, VtRecord> cached_pending_vts_;
  bool cleaned_initial_backlog_ = false;
};

class HolderFloorTracker {
 public:
  void ResetForPool(uint64_t pool_incarnation, int32_t slot_id);
  bool TracksPool(uint64_t pool_incarnation, int32_t slot_id) const;
  uint64_t PublishedFloor() const;
  uint64_t EffectiveFloor() const;
  bool TryReservePendingFloor(uint64_t sampled_min_live_vt_seq,
                              uint64_t* out_floor);
  void OnFloorPublished(uint64_t floor);
  void OnFloorPublishFailed(uint64_t floor);
  bool CanAdmitLocalVersion(uint64_t vt_seq,
                            bool has_continuous_pin_or_op_hold) const;

 private:
  mutable std::mutex mu_;
  std::pair<uint64_t, int32_t> pool_{0, -1};
  uint64_t published_floor_ = 0;
  uint64_t pending_floor_ = 0;
  bool publishing_ = false;
};

}  // namespace leveldb

#endif
