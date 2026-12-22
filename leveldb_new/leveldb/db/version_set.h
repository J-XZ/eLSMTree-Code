// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// The representation of a DBImpl consists of a set of Versions.  The
// newest version is called "current".  Older versions may be kept
// around to provide a consistent view to live iterators.
//
// Each Version keeps track of a set of Table files per level.  The
// entire set of versions is maintained in a VersionSet.
//
// Version,VersionSet are thread-compatible, but require external
// synchronization on all accesses.

#ifndef STORAGE_LEVELDB_DB_VERSION_SET_H_
#define STORAGE_LEVELDB_DB_VERSION_SET_H_

#include <algorithm>
#include <array>
#include <bitset>

#include "distributed_env_util/rpc_setup.h"
#include "db/compaction_reservation.h"
#include "db/dbformat.h"
#include "db/membership.h"
#include "db/planner_shard.h"
#include "db/version_edit.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/options.h"
#include "port/thread_annotations.h"
#include "xzxz.pb.h"
#include <boost/lockfree/queue.hpp>
#include <atomic>
#include <mutex>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <gsl/assert>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <unordered_set>
#include <vector>

// [xzxz] idle fingerprint (`mirror_digest`). Default off.
// #define PRINT_MIRROR_DIGEST

extern std::atomic<bool> not_compact_mode;

namespace leveldb {

class DBImpl;

struct FileSetAndMeta {
  std::vector<std::vector<FileMetaData>> fileset;
  RpcObjectHandle remote_version{};
  VersionGcMeta gc_meta{};
  uint64_t last_sequence = 0;
  uint64_t latest_edit_id = 0;
  uint64_t authority_epoch = 0;
  uint64_t copy_latest_edit_id = 0;
  uint64_t membership_epoch = 0;
  std::vector<uint32_t> ordered_compute_node_ids;
  uint32_t main_node_id = 0;
  std::string capability_digest;
};

inline void FileSetAndMeta2RecoverVersionReply(
    const FileSetAndMeta& fileset_and_meta,
    RecoverVersionReply* recover_version_reply) {
  for (const auto& fileset : fileset_and_meta.fileset) {
    auto* new_file_list = recover_version_reply->add_file_meta_data_list_list();
    for (const auto& file : fileset) {
      auto* new_file = new_file_list->add_file_meta_data_list();
      FileMetaDataToPb(file, new_file);
    }
  }
  RpcObjectHandleToPb(fileset_and_meta.remote_version,
                      recover_version_reply->mutable_remote_version());
  VersionGcMetaToPb(fileset_and_meta.gc_meta,
                    recover_version_reply->mutable_gc_meta());
  recover_version_reply->set_last_sequence(fileset_and_meta.last_sequence);
  recover_version_reply->set_latest_edit_id(fileset_and_meta.latest_edit_id);
  recover_version_reply->set_authority_epoch(fileset_and_meta.authority_epoch);
  recover_version_reply->set_copy_latest_edit_id(
      fileset_and_meta.copy_latest_edit_id);
  recover_version_reply->set_membership_epoch(
      fileset_and_meta.membership_epoch);
  for (uint32_t nid : fileset_and_meta.ordered_compute_node_ids) {
    recover_version_reply->add_ordered_compute_node_ids(nid);
  }
  recover_version_reply->set_main_node_id(fileset_and_meta.main_node_id);
  recover_version_reply->set_capability_digest(
      fileset_and_meta.capability_digest);
}

inline void RecoverVersionReply2FileSetAndMeta(
    const RecoverVersionReply& recover_version_reply,
    FileSetAndMeta* fileset_and_meta) {
  fileset_and_meta->fileset.reserve(
      recover_version_reply.file_meta_data_list_list_size());
  for (const auto& fileset : recover_version_reply.file_meta_data_list_list()) {
    std::vector<FileMetaData> new_file_list;
    new_file_list.reserve(fileset.file_meta_data_list_size());
    for (const auto& file : fileset.file_meta_data_list()) {
      FileMetaData new_file;
      FileMetaDataFromPb(file, &new_file);
      new_file_list.push_back(new_file);
    }
    fileset_and_meta->fileset.push_back(new_file_list);
  }
  fileset_and_meta->remote_version =
      RpcObjectHandleFromPb(recover_version_reply.remote_version());
  fileset_and_meta->gc_meta =
      VersionGcMetaFromPb(recover_version_reply.gc_meta());
  fileset_and_meta->last_sequence = recover_version_reply.last_sequence();
  fileset_and_meta->latest_edit_id = recover_version_reply.latest_edit_id();
  fileset_and_meta->authority_epoch = recover_version_reply.authority_epoch();
  fileset_and_meta->copy_latest_edit_id =
      recover_version_reply.copy_latest_edit_id();
  fileset_and_meta->membership_epoch = recover_version_reply.membership_epoch();
  fileset_and_meta->ordered_compute_node_ids.assign(
      recover_version_reply.ordered_compute_node_ids().begin(),
      recover_version_reply.ordered_compute_node_ids().end());
  fileset_and_meta->main_node_id = recover_version_reply.main_node_id();
  fileset_and_meta->capability_digest =
      recover_version_reply.capability_digest();
}

namespace log {
class Writer;
}  // namespace log

class Compaction;
class Iterator;
class MemTable;
class TableBuilder;
class TableCache;
class Version;
class VersionSet;
class CompactionReservationTable;
class WritableFile;

Status DecodeIndexEntryDataBlockOffsets(Slice value, uint64_t pool_block_limit,
                                        std::vector<uint64_t>* offsets);
Status CollectFileDataBlockOffsets(TableCache* table_cache,
                                   uint64_t file_number, uint64_t file_size,
                                   int storage_slot, uint64_t pool_block_limit,
                                   std::vector<uint64_t>* offsets,
                                   uint64_t* resolved_file_size = nullptr);

// Return the smallest index i such that files[i]->largest >= key.
// Return files.size() if there is no such file.
// REQUIRES: "files" contains a sorted list of non-overlapping files.
int FindFile(const InternalKeyComparator& icmp,
             const std::vector<FileMetaData*>& files, const Slice& key);

// Returns true iff some file in "files" overlaps the user key range
// [*smallest,*largest].
// smallest==nullptr represents a key smaller than all keys in the DB.
// largest==nullptr represents a key largest than all keys in the DB.
// REQUIRES: If disjoint_sorted_files, files[] contains disjoint ranges
//           in sorted order.
bool SomeFileOverlapsRange(const InternalKeyComparator& icmp,
                           bool disjoint_sorted_files,
                           const std::vector<FileMetaData*>& files,
                           const Slice* smallest_user_key,
                           const Slice* largest_user_key);

struct L0Run {
  uint64_t run_id = 0;
  uint32_t tier = 0;
  uint64_t order_min = 0;
  uint64_t order_max = 0;
  std::vector<FileMetaData*> files;
};

class Version {
 public:
  struct GetMatch {
    SequenceNumber sequence;
    ValueType type;
  };

  // Append to *iters a sequence of iterators that will
  // yield the contents of this Version when merged together.
  // REQUIRES: This version has been saved (see VersionSet::SaveTo)
  void AddIterators(const ReadOptions&, std::vector<Iterator*>* iters,
                    const InternalKeyComparator* comparator = nullptr);

  // Lookup the value for key.  If found, store it in *val and
  // return OK.  Else return a non-OK status.
  // REQUIRES: lock is not held
  Status Get(const ReadOptions&, const LookupKey& key, std::string* val);
  Status GetLatest(const ReadOptions&, const LookupKey& key, std::string* val,
                   std::optional<GetMatch>* match);

  // Reference count management (so Versions do not disappear out from
  // under live iterators)
  void Ref();
  void Unref();

  const VersionGcMeta& GcMeta() const { return gc_meta_; }
  uint64_t GcVtSeq() const { return gc_meta_.vt_seq; }
  void SetGcMeta(const VersionGcMeta& meta) { gc_meta_ = meta; }

  void GetOverlappingInputs(
      int level,
      const InternalKey* begin,  // nullptr means before all keys
      const InternalKey* end,    // nullptr means after all keys
      std::vector<FileMetaData*>* inputs);

  // Returns true iff some file in the specified level overlaps
  // some part of [*smallest_user_key,*largest_user_key].
  // smallest_user_key==nullptr represents a key smaller than all the DB's keys.
  // largest_user_key==nullptr represents a key largest than all the DB's keys.
  bool OverlapInLevel(int level, const Slice* smallest_user_key,
                      const Slice* largest_user_key);

  // Return the level at which we should place a new memtable compaction
  // result that covers the range [smallest_user_key,largest_user_key].
  int PickLevelForMemTableOutput(const Slice& smallest_user_key,
                                 const Slice& largest_user_key);

  [[nodiscard]] int NumFiles(int level) const { return files_[level].size(); }

  // Return a human readable string that describes this version's contents.
  [[nodiscard]] std::string DebugString() const;

 private:
  friend class Compaction;
  friend class VersionSet;
  friend struct std::default_delete<Version>;

  class LevelFileNumIterator;

  bool MayContainKey(const Slice& user_key, FileMetaData* file) const;

  explicit Version(VersionSet* vset)
      : vset_(vset),
        next_(this),
        prev_(this),
        refs_(0),
        compaction_score_(-1),
        compaction_level_(-1) {
    for (int i = 0; i < config::kNumLevels; ++i) {
      debt_bytes_[i] = 0;
      debt_files_[i] = 0;
    }
  }

  Version(const Version&) = delete;
  Version& operator=(const Version&) = delete;

  ~Version();

  Iterator* NewConcatenatingIterator(
      const ReadOptions&, const std::vector<FileMetaData*>& files,
      const InternalKeyComparator& comparator) const;

  // Call func(arg, level, f) for every file that overlaps user_key in
  // order from newest to oldest.  If an invocation of func returns
  // false, makes no more calls.
  //
  // REQUIRES: user portion of internal_key == user_key.
  void ForEachOverlapping(Slice user_key, Slice internal_key, void* arg,
                          bool (*func)(void*, int, FileMetaData*, bool));

  VersionSet* vset_;  // VersionSet to which this Version belongs
  Version* next_;     // Next version in linked list
  Version* prev_;     // Previous version in linked list
  VersionGcMeta gc_meta_{};

 public:
  int refs_;  // Number of live refs to this version

 public:
  // List of files per level
  std::vector<FileMetaData*> files_[config::kNumLevels];
  std::vector<L0Run> l0_runs_;

  [[nodiscard]] auto GetCompactionScore() const -> double {
    return compaction_score_;
  }
  [[nodiscard]] auto GetCompactionLevel() const -> int {
    return compaction_level_;
  }

  [[nodiscard]] uint64_t DebtBytes(int level) const {
    return debt_bytes_[level];
  }
  [[nodiscard]] int DebtFiles(int level) const { return debt_files_[level]; }

 private:
  // Level that should be compacted next and its compaction score.
  // Score < 1 means compaction is not strictly needed.  These fields
  // are initialized by Finalize().
  double compaction_score_;

  uint64_t debt_bytes_[config::kNumLevels];
  int debt_files_[config::kNumLevels];

  int compaction_level_;

 public:
  RpcObjectHandle remote_version{};
};

class VersionSet {
 public:
  ClientType type;
  bool is_replica_slot = false;
  VersionSet(const std::string& dbname, const Options* options,
             TableCache* table_cache, const InternalKeyComparator*,
             DBImpl* owner);
  VersionSet(const VersionSet&) = delete;
  VersionSet& operator=(const VersionSet&) = delete;

  ~VersionSet();

  Status LogAndApply(VersionEdit* edit, port::Mutex* mu, bool sync = true,
                     const VersionGcMeta* prepared_gc_meta = nullptr,
                     bool* did_sync = nullptr) EXCLUSIVE_LOCKS_REQUIRED(mu);

  // fsync the current MANIFEST. Unlocks *mu during the IO.
  // REQUIRES: *mu is held on entry.
  Status SyncDescriptor(port::Mutex* mu) EXCLUSIVE_LOCKS_REQUIRED(mu);

  // Recover the last saved descriptor from persistent storage.
  Status NewDB(uint64_t manifest_number, uint64_t generation);
  Status Recover(bool* save_manifest, bool takeover = false,
                 uint64_t generation = 0);
  Status ReservePromotionManifest(Env* target, uint64_t generation,
                                  uint64_t floor);
  Status PersistPromotion(VersionEdit* edit, port::Mutex* mu)
      EXCLUSIVE_LOCKS_REQUIRED(mu);
  Status ReserveTakeoverManifest(uint64_t floor);

  // Return the current version.
  Version* current() const { return current_; }

  const VersionGcMeta& LastInstalledGcMeta() const {
    return LatestStagedVersion()->GcMeta();
  }
  const std::set<uint64_t>& RecoveredGcAttemptIds() const {
    return recovered_gc_attempt_ids_;
  }
  void SetVersionDestroyedCallback(std::function<void()> callback) {
    on_version_destroyed_ = std::move(callback);
  }
  static bool IsNoopEdit(const VersionEdit& edit);
  VersionGcMeta GcMetaForEdit(const VersionEdit& edit) const;
  uint64_t MinLiveVersionGcSeqLocked(uint64_t pool_incarnation,
                                     int32_t slot_id) const;

  void RegisterL0Bloom(uint64_t number,
                       std::shared_ptr<const L0BloomHolder> holder) {
    l0_bloom_registry_.Put(number, std::move(holder));
  }
  std::shared_ptr<const L0BloomHolder> LookupL0Bloom(uint64_t number) const {
    return l0_bloom_registry_.Get(number);
  }
  L0BloomHolder::SourceBloomResolver L0BloomResolver() const {
    return [this](uint64_t number) { return LookupL0Bloom(number); };
  }
  void AttachL0BloomIfMissing(
      uint64_t number, const std::shared_ptr<const L0BloomHolder>& holder);

  // Return the current manifest file number
  uint64_t ManifestFileNumber() const { return manifest_file_number_; }

  // Module 6: read-only view of next_file_number_ for the lease issuer.
  uint64_t NextFileNumberForAuthority() const { return next_file_number_; }

  // Allocate and return a new file number
  uint64_t NewFileNumber(bool for_sstable = false);

  // Arrange to reuse "file_number" unless a newer file number has
  // already been allocated.
  // REQUIRES: "file_number" was returned by a call to NewFileNumber().
  // Module 6: file numbers come from 4096-wide lease ranges, so holes are
  // expected and rewinding the shared watermark would re-issue live numbers
  // (duplicate-file EEXIST). Deliberately a no-op; existing call sites stay.
  void ReuseFileNumber(uint64_t /*file_number*/) {}

  // Return the number of Table files at the specified level.
  uint64_t ReplicaOutboxEpoch() const { return replica_outbox_epoch_; }
  uint64_t ReplicaWatermark() const { return replica_watermark_; }
  const std::optional<GcVersionBoundary>& GetGcVersionBoundary() const {
    return gc_boundary_;
  }
  const std::map<SourceTableKey, SourceTableCompletion>&
  SourceTableCompletions() const {
    return source_table_completions_;
  }
  void AcknowledgeSourceTables(ProcessIdentity source, uint64_t acked_mem_seq,
                               VersionEdit* edit) const;
  bool SettleSourceTableSlot(const SourceTableKey& key, int slot,
                             SlotAddL0ObligationState state);
  void RecordSourceTableHolderRetirement(const SourceTableKey& key,
                                         ProcessIdentity holder);
  void SetSurvivingCompletionHolders(std::set<ProcessIdentity> holders) {
    surviving_completion_holders_ = std::move(holders);
  }
  void ClearSurvivingCompletionHolders() {
    surviving_completion_holders_.reset();
  }
  void SetSourceTableHarvestInProgress(bool active) {
    source_table_harvest_in_progress_ = active;
  }
  void PruneRetiredSourceTableCompletions();

  int NumLevelFiles(int level) const;
  int NumLevelRuns(int level) const;
  uint64_t DurableEditId() const { return durable_edit_id_; }
  Version* DurableVersion() const { return current_; }
  Version* LatestStagedVersion() const {
    return staged_versions_.empty() ? current_ : staged_versions_.back();
  }
  size_t StagedManifestBytes() const { return staged_manifest_bytes_; }
  uint64_t EffectiveLogNumber() const {
    return std::max(log_number_, pending_metadata_.log_number_);
  }
  uint64_t EffectiveClientLogNumber(uint64_t client) const;
  const auto& InstalledCompactionAttempts() const {
    return installed_compaction_attempts_;
  }
  const auto& OwnerMaxInstalledSequences() const {
    return owner_max_installed_sequences_;
  }

  uint64_t AllocateL0Order() { return next_l0_order_++; }
  void NoteL0OrderUsed(uint64_t order);
  void StampL0File(FileMetaData* file);

  // Return the combined file size of all files at the specified level.
  int64_t NumLevelBytes(int level) const;

  // Return the last sequence number.
  [[nodiscard]] uint64_t LastSequence() const {
    return last_sequence_.load(std::memory_order_acquire);
  }

  // Set the last sequence number to s.
  void SetLastSequence(uint64_t s) {
    uint64_t current = last_sequence_.load(std::memory_order_relaxed);
    while (current < s && !last_sequence_.compare_exchange_weak(
                              current, s, std::memory_order_release,
                              std::memory_order_relaxed)) {
    }
  }

  void PrepareCloseEdit(SequenceNumber cluster_sequence, VersionEdit* edit) {
    SetLastSequence(cluster_sequence);
    // A follower can be ahead of the last main flush. An empty edit would
    // be skipped before LogAndApply stamps the MANIFEST sequence.
    edit->SetLastSequence(LastSequence());
  }

  // Mark the specified file number as used.
  void MarkFileNumberUsed(uint64_t number);

  // Return the current log file number.
  uint64_t LogNumber() const { return log_number_; }

  // P1-04: latest recovered edit_id from RecoverVersion (for follower watermark
  // init)
  uint64_t latest_recovered_edit_id_ = 0;
  // P1-04: authority epoch reported alongside latest_edit_id
  uint64_t recovered_authority_epoch_ = 0;
  // P1-04: latest replica-stream watermark reported during recovery.
  uint64_t recovered_copy_edit_id_ = 0;
  ClusterMembership recovered_membership_;
  std::atomic<bool> membership_confirmed_{false};

  // Physical id of this compute process (LastOctetAfterPrefix-1). A local
  // ReplicaSlotOwner VersionSet leaves it 0 and keeps participating_owners_
  // empty because replica slots do not plan compactions. Set once at Open;
  // read from worker threads.
  std::atomic<uint32_t> self_node_id_{0};
  std::vector<uint32_t> participating_owners_;
  std::atomic<uint64_t> rendezvous_epoch_{0};

  // Pick level and inputs for a new compaction.
  // Returns nullptr if there is no compaction to be done.
  // Otherwise returns a pointer to a heap-allocated object that
  // describes the compaction.  Caller should delete the result.
  NO_THREAD_SAFETY_ANALYSIS Compaction* PickCompaction();

  // Returns true when this process is a participating rendezvous owner and
  // membership has been confirmed. Copy processes keep participating empty.
  bool ThisProcessPlansCompactions() const {
    if (!membership_confirmed_.load(std::memory_order_acquire)) {
      return false;
    }
    const uint32_t self = self_node_id_.load(std::memory_order_relaxed);
    for (uint32_t nid : participating_owners_) {
      if (nid == self) {
        return true;
      }
    }
    return false;
  }

  bool ThisProcessOwnsShard(uint32_t shard_id) const {
    return OwnsShardRendezvous(
        shard_id, self_node_id_.load(std::memory_order_relaxed),
        participating_owners_,
        rendezvous_epoch_.load(std::memory_order_acquire));
  }

  static constexpr size_t kMainOnlyLargeL0SeedFiles = 16;

  bool ThisProcessOwnsL0Seed(const CompactionSeed& seed) const {
    if (!seed.is_l0_intra && seed.files.size() >= kMainOnlyLargeL0SeedFiles) {
      return type == kMain;
    }
    return ThisProcessOwnsShard(seed.shard_id);
  }

  // Return a compaction object for compacting the range [begin,end] in
  // the specified level.  Returns nullptr if there is nothing in that
  // level that overlaps the specified range.  Caller should delete
  // the result.
  Compaction* CompactRange(int level, const InternalKey* begin,
                           const InternalKey* end);

  // Return the maximum overlapping data (in bytes) at next level for any
  // file at a level >= 1.
  int64_t MaxNextLevelOverlappingBytes();

  // Create an iterator that reads over the compaction inputs for "*c".
  // The caller should delete the iterator when no longer needed.
  Iterator* MakeInputIterator(Compaction* c);

  // Returns true iff OwnedUnreservedScore >= 1 for some level (L0: global
  // trigger if this owner has a seed; L1+: owned bytes vs MaxBytes/N).
  // compaction-idle uses GlobalCompactionScore so main waits until the
  // whole tree is under MaxBytes, not just this owner's slice.
  [[nodiscard]] bool NeedsCompaction() const {
    if (GSL_UNLIKELY(not_compact_mode == true)) {
      return false;
    }

    Version* v = current_;
    return (v->compaction_score_ >= 1);
  }

  // All-shard score of `current_`. compaction-idle only; Pick uses
  // OwnedUnreservedScore (fair-share MaxBytes on L1+).
  [[nodiscard]] double GlobalCompactionScore() const;
  [[nodiscard]] double L1PlusCompactionScore() const;

  // Add all files listed in any live version to *live.
  // May also mutate some internal state.
  void AddLiveFiles(std::set<uint64_t>* live);
  void SnapshotVersionsLocked(std::vector<Version*>* out);
  static void AddLiveFilesFromVersion(const Version* v,
                                      std::set<uint64_t>* live);
  static void AddLiveFilesFromVersions(const std::vector<Version*>& versions,
                                       std::set<uint64_t>* live);
  void AddLiveFilesExcludingLocked(
      const std::unordered_set<const Version*>& seen, std::set<uint64_t>* live);

  FileSetAndMeta GetAllFilesMeta(DBImpl* version_registry_owner = nullptr);
  void InstallFailoverFileset(const FileSetAndMeta& meta);
  void LeakDescriptorHandles();
  void EvictCurrentSst();
  uint64_t MaxFileNumber() const;
  Status CollectDataBlocksUsed(
      const std::vector<std::vector<FileMetaData>>& fileset,
      std::vector<uint64_t>* used_blocks);
  Status ReportCurrentDataBlocksUsed();
  Status ReportDataBlocksUsed(const std::vector<uint64_t>& used_blocks);

  // Return the approximate offset in the database of the data for
  // "key" as of version "v".
  uint64_t ApproximateOffsetOf(Version* v, const InternalKey& key);

  // Return a human-readable short (single-line) summary of the number
  // of files per level.  Uses *scratch as backing store.
  struct LevelSummaryStorage {
    char buffer[100];
  };
  const char* LevelSummary(LevelSummaryStorage* scratch) const;

  const InternalKeyComparator* GetIcmp() { return &icmp_; }

  void Finalize(Version* v);

  void SetReservationTable(CompactionReservationTable* reservation_table) {
    reservation_table_ = reservation_table;
  }

  void CopyReservedFiles(std::vector<uint64_t>* out) const;

 private:
  class Builder;

  friend class Compaction;
  friend class Version;
  friend class DBImpl;
  friend class VersionSetL0SeedTest_RetriesAfterReservationRelease_Test;

  bool ReuseManifest(const std::string& dscname, const std::string& dscbase);
  bool IsSourceTableCompletionPrunable(
      const SourceTableCompletion& completion) const;

  bool GetRange(const std::vector<FileMetaData*>& inputs, InternalKey* smallest,
                InternalKey* largest);

  bool GetRange2(const std::vector<FileMetaData*>& inputs1,
                 const std::vector<FileMetaData*>& inputs2,
                 InternalKey* smallest, InternalKey* largest);

  void SetupOtherInputs(Compaction* c, bool advance_cursor);

  class PickCompactionLock;
  struct CompactionPickSnapshot {
    Version* version;
    uint64_t storage_epoch;
    uint64_t storage_transition;
    uint64_t authority_epoch;
    uint64_t membership_epoch;
  };
  // Shard/cursor-driven core of PickCompaction: plans one job inside the
  // already-chosen best_level from the given pre-enumerated seeds. Returns
  // nullptr when nothing can be reserved. *stop_pick means the Version
  // mirror is stale; the caller must end this Pick, not walk more levels.
  NO_THREAD_SAFETY_ANALYSIS Compaction* PickCompactionForShard(
      const CompactionPickSnapshot& snapshot, int level,
      const std::vector<CompactionSeed>& seeds, PickCompactionLock& lock,
      bool* stop_pick);

  void ApplyReservedFileSnapshot(const ReserveCompactionReply& reply);
  bool CompactionInputsAreLive(const ReserveRequest& request) const;

 private:
  friend class VersionSetReservationTest;
  NO_THREAD_SAFETY_ANALYSIS Compaction* PickCompaction(port::Mutex* mutex);
  bool FileIsReserved(uint64_t file_number) const;
  // One CopyReservedFiles + remote set; scoring/pick must not call
  // ContainsFile (table mu_) once per SST while holding DBImpl::mutex_.
  void SnapshotReservedFiles(std::unordered_set<uint64_t>* out) const;
  bool RemoteIntervalConflicts(
      const ClosedInterval& interval,
      const std::vector<ClosedInterval>& reservations) const;
  bool RequestConflictsRemote(const ReserveRequest& req) const;
  bool ShardIsBlocked(int level, uint32_t shard) const;
  double LevelScore(const Version* v, int level) const;
  struct ScoreInputs {
    std::unordered_set<uint64_t> reserved_files;
    std::array<std::bitset<kPlannerShardCount>, config::kNumLevels> available;
    size_t owners = 1;
    uint64_t generation = 0;
    uint32_t self = 0;
    std::bitset<kPlannerShardCount> owned;
    std::bitset<kPlannerShardCount> blocked_l0;
    bool is_main = false;
    bool has_l0_reservation = false;

    bool OwnsL0Seed(const CompactionSeed& seed) const {
      if (!seed.is_l0_intra && seed.files.size() >= kMainOnlyLargeL0SeedFiles) {
        return is_main;
      }
      return owned[seed.shard_id];
    }
  };
  ScoreInputs CaptureScoreInputs() const;
  void FinalizeWithInputs(Version* v, const ScoreInputs& inputs);
  double OwnedUnreservedScore(Version* v, int level, const ScoreInputs& inputs);

  void CollectAvailableOwnedSeeds(Version* v, int level,
                                  std::vector<CompactionSeed>* available);

  // Replace pick_blocked_generation_[level] (whole-level) with per-shard
  // blocks so one failed seed does not zero the rest of the level.
  void BlockShard(int level, uint32_t shard);
  void SetupNextLevelInputs(Compaction* c, InternalKey* smallest,
                            InternalKey* largest);

 public:
  // Save current contents to *log
  Status WriteSnapshot(log::Writer* log,
                       std::vector<SourceTableKey>* pruned = nullptr);

  void AppendVersion(Version* v);

  Env* const env_;
  Env* const env_posix_;
  Env* const spdk_env_;
  DBImpl* const owner_;

  const std::string dbname_;
  const Options* const options_;
  TableCache* const table_cache_;
  const InternalKeyComparator icmp_;

 public:
  uint64_t next_file_number_;

 private:
  void LinkVersion(Version* v);
  void AdvanceDurableVersion(Version* synced = nullptr);
  void ClearManifestBatch();
  void RollbackManifestBatch();
  void ApplyManifestMetadata(const VersionEdit& edit);
  VersionEdit pending_metadata_;
  std::vector<Version*> staged_versions_;
  std::map<uint64_t, std::shared_ptr<const L0BloomHolder>>
      staged_l0_bloom_adds_;
  std::set<uint64_t> staged_l0_bloom_deletes_;
  size_t staged_manifest_bytes_ = 0;
  uint64_t durable_edit_id_ = 0;
  uint64_t latest_installed_edit_id_ = 0;
  std::map<uint32_t, uint64_t> owner_max_installed_sequences_;
  std::set<VersionEdit::Attempt> installed_compaction_attempts_;
  std::set<VersionEdit::Attempt> settled_attempts_;
  uint64_t next_l0_order_ = 1;
  uint64_t replica_outbox_epoch_ = 0;
  uint64_t replica_watermark_ = 0;
  std::optional<GcVersionBoundary> gc_boundary_;
  VersionGcMeta last_installed_gc_meta_{};
  std::map<SourceTableKey, SourceTableCompletion> source_table_completions_;
  std::set<SourceTableKey> dirty_source_table_completions_;
  bool source_table_harvest_in_progress_ = false;
  std::optional<std::set<ProcessIdentity>> surviving_completion_holders_;
  uint64_t manifest_file_number_;
  uint64_t manifest_generation_ = 0;
  int32_t current_version_ = -1;
  std::atomic<uint64_t> last_sequence_;
  uint64_t log_number_;

 public:
  std::map<uint64_t, uint64_t> log_number_of_each_client_;

 private:
  // Opened lazily
  WritableFile* descriptor_file_;
  log::Writer* descriptor_log_;
  uint64_t manifest_edit_bytes_ = 0;
  std::set<uint64_t> recovered_gc_attempt_ids_;
  std::function<void()> on_version_destroyed_;
  L0BloomRegistry l0_bloom_registry_;
  Version dummy_versions_;  // Head of circular doubly-linked list of versions.
  Version* current_;        // == dummy_versions_.prev_

  // Per-shard scheduling cursor replacing the old per-level
  // compact_pointer_[]. Either an empty string or InternalKey::Encode() bytes.
  // Advanced in-memory at the end of SetupOtherInputs (before commit) and
  // persisted through the job ledger on successful commits only.
  std::string shard_cursors_[kPlannerShardCount];

 public:
  const std::string& ShardCursor(uint32_t shard_id) const {
    return shard_cursors_[shard_id];
  }

  // Module 7: a delegated manager commits its locally advanced cursor; main
  // writes it into the authoritative in-memory table before persisting.
  void SetShardCursor(uint32_t shard_id, const Slice& cursor) {
    assert(shard_id < kPlannerShardCount);
    shard_cursors_[shard_id].assign(cursor.data(), cursor.size());
  }

  // Module 7 (S5): build the shadow Compaction for a chosen seed without
  // reserving or advancing any cursor (VersionSet constructs Compaction).
  Compaction* BuildShadowCompaction(int level, uint32_t shard,
                                    const CompactionSeed& seed);

  // Installs cursors recovered from the job ledger. size must be exactly
  // kPlannerShardCount.
  void LoadShardCursors(const std::vector<std::string>& cursors) {
    if (cursors.size() != kPlannerShardCount) {
      assert(false);
      std::abort();
    }
    for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
      shard_cursors_[shard] = cursors[shard];
    }
  }

 private:
#ifdef PRINT_MIRROR_DIGEST
  std::string last_mirror_digest_;
#endif

 public:
  void BumpReservationGeneration() {
    reservation_generation_++;
    // A version install / job finish invalidates the last Reserve snapshot
    // so a delegated planner cannot hide now-free work forever.
    remote_reserved_files_.clear();
    remote_reserved_intervals_.clear();
  }

  bool HasDeferredCompactionRetry() const {
    if (!remote_reserved_files_.empty() ||
        !remote_reserved_intervals_.empty()) {
      return true;
    }
    for (const auto& level : pick_blocked_shard_gen_) {
      for (uint64_t generation : level) {
        if (generation == reservation_generation_) return true;
      }
    }
    return false;
  }

 private:
  uint64_t reservation_generation_ = 1;
  uint64_t pick_blocked_shard_gen_[config::kNumLevels][kPlannerShardCount] = {};
  CompactionReservationTable* reservation_table_ = nullptr;
  // Delegated planner snapshot of Authority reserved files and intervals
  // (local table stays empty on non-main; it is not a production token
  // store). Cleared when the reservation generation advances.
  std::unordered_set<uint64_t> remote_reserved_files_;
  std::vector<ClosedInterval> remote_reserved_intervals_;
  // Profiling only (ELSMTREE_COMPACTION_TRACE). Debounces identical elsm_score.
  mutable std::mutex trace_mu_;
  std::string last_elsm_score_;
  std::string last_elsm_pick_;
};

// A Compaction encapsulates information about a compaction.
class Compaction {
 public:
  ~Compaction();

  int level() const { return level_; }
  int output_level() const { return output_level_; }
  bool is_l0_intra() const { return is_l0_intra_; }
  const Comparator* user_comparator() const {
    return input_version_->vset_->GetIcmp()->user_comparator();
  }
  uint32_t output_l0_tier() const { return output_l0_tier_; }
  uint64_t input_l0_order_min() const { return input_l0_order_min_; }
  uint64_t input_l0_order_max() const { return input_l0_order_max_; }
  const std::vector<std::vector<FileMetaData*>>& l0_input_runs() const {
    return l0_input_runs_;
  }

  // Return the object that holds the edits to the descriptor done
  // by this compaction.
  VersionEdit* edit() { return &edit_; }

  // "which" must be either 0 or 1
  int num_input_files(int which) const { return inputs_[which].size(); }

  // Return the ith input file at "level()+which" ("which" must be 0 or 1).
  FileMetaData* input(int which, int i) const { return inputs_[which][i]; }

  // Maximum size of files to build during this compaction.
  uint64_t MaxOutputFileSize() const { return max_output_file_size_; }

  // Is this a trivial compaction that can be implemented by just
  // moving a single input file to the next level (no merging or splitting)
  bool IsTrivialMove() const;

  // Add all inputs to this compaction as delete operations to *edit.
  void AddInputDeletions(VersionEdit* edit);

  // Returns true if the information we have available guarantees that
  // the compaction is producing data in "level+1" for which no data exists
  // in levels greater than "level+1".
  bool IsBaseLevelForKey(const Slice& user_key);

  // Returns true iff we should stop building the current output
  // before processing "internal_key".
  bool ShouldStopBefore(const Slice& internal_key);

  // Release the input version for the compaction, once the compaction
  // is successful.
  void ReleaseInputs();

 private:
  friend class Version;
  friend class VersionSet;

  Compaction(const Options* options, int level, int output_level = -1);

  int level_;
  int output_level_;
  bool is_l0_intra_ = false;
  uint32_t output_l0_tier_ = 0;
  uint64_t input_l0_order_min_ = 0;
  uint64_t input_l0_order_max_ = 0;
  uint64_t max_output_file_size_;

 public:
  Version* input_version_;
  WindowProtection window_protection_;
  uint64_t reservation_job_id_ = 0;
  uint64_t reservation_attempt_ = 1;
  // Manager-side Authority wait (S7): reserve RPC/in-process us, wall clock
  // us after reserve success, commit RPC/install start us. Job-level only.
  uint64_t auth_reserve_us_ = 0;
  uint64_t auth_wall_start_us_ = 0;
  uint64_t auth_commit_start_us_ = 0;
  // Planner shard this job was picked from; kInvalidPlannerShard for
  // CompactRange-built jobs, whose SetupOtherInputs must not touch shard
  // cursors.
  uint32_t planner_shard_id_ = kInvalidPlannerShard;

 private:
  VersionEdit edit_;

  // Each compaction reads inputs from "level_" and "level_+1"
  std::vector<FileMetaData*> inputs_[2];  // The two sets of inputs
  std::vector<std::vector<FileMetaData*>> l0_input_runs_;

  // State used to check for number of overlapping grandparent files
  // (parent == level_ + 1, grandparent == level_ + 2)
  std::vector<FileMetaData*> grandparents_;
  size_t grandparent_index_;  // Index in grandparent_starts_
  bool seen_key_;             // Some output key has been seen
  int64_t overlapped_bytes_;  // Bytes of overlap between current output
                              // and grandparent files

  // State for implementing IsBaseLevelForKey

  // level_ptrs_ holds indices into input_version_->levels_: our state
  // is that we are positioned at one of the file ranges for each
  // higher level than the ones involved in this compaction (i.e. for
  // all L >= level_ + 2).
  size_t level_ptrs_[config::kNumLevels];
};

struct CompactionState {
  // Files produced by compaction
  struct Output {
    uint64_t number;
    uint64_t file_size;
    InternalKey smallest, largest;
    bool deferred_reclaimed = false;
    bool cleanup_uncertain = false;
    std::shared_ptr<const L0BloomHolder> bloom_for_L0;
  };

  Output* current_output() { return &outputs[outputs.size() - 1]; }

  explicit CompactionState(Compaction* c)
      : compaction(c),
        smallest_snapshot(0),
        outfile(nullptr),
        builder(nullptr),
        total_bytes(0) {}

  Compaction* const compaction;
  int storage_slot = -1;
  bool may_drop_bottom_tombstones = false;

  // Sequence numbers < smallest_snapshot are not significant since we
  // will never have to service a snapshot below smallest_snapshot.
  // Therefore if we have seen a sequence number S <= smallest_snapshot,
  // we can drop all entries for the same key with sequence numbers < S.
  SequenceNumber smallest_snapshot;

  std::vector<Output> outputs;

  // State kept for output being generated
  WritableFile* outfile;
  TableBuilder* builder;

  uint64_t total_bytes;

  std::vector<spdk_env::BlockReturnExtent> new_data_extents;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_VERSION_SET_H_
