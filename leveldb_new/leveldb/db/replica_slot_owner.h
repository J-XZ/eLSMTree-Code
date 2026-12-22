#ifndef STORAGE_LEVELDB_DB_REPLICA_SLOT_OWNER_H_
#define STORAGE_LEVELDB_DB_REPLICA_SLOT_OWNER_H_

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "db/dbformat.h"
#include "db/replica_publish_state.h"
#include "db/version_block_gc.h"
#include "db/version_edit_stream.h"
#include "db/version_set.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "port/port.h"
#include "xzxz.pb.h"

namespace leveldb {

class DBImpl;
class TableCache;
class Version;
class VersionEdit;

std::vector<uint64_t> ObsoleteDeletedFilesForBlockRetirement(
    const VersionEdit& edit);
bool VerifyCompleteReplicaSst(Env* env, const std::string& name,
                              uint64_t expected_size);
Status WaitForReplicaBlockCopies(my_signal::MySignal& copied);

Status CopyReplicaSstBatch(
    Env* source_env, Env* dest_slot_env, const Options& options,
    const std::string& dbname, int target_slot, uint64_t attempt_id,
    const std::vector<int>& source_slots, std::vector<FileMetaData>* files,
    std::vector<std::vector<spdk_env::BlockReturnExtent>>* per_file_extents,
    uint64_t* failed_file_number = nullptr,
    std::vector<spdk_env::BlobfsDistributedFileMeta>* metas = nullptr,
    uint64_t* copied_block_count = nullptr,
    bool* emitted_copy_blocks_start = nullptr, int snapshot_source_slot = -1,
    uint64_t snapshot_total_files = 0);

class ReplicaSlotOwner : public std::enable_shared_from_this<ReplicaSlotOwner> {
 public:
  ReplicaSlotOwner(DBImpl* host_db, int slot, uint64_t owner_epoch = 1);
  ~ReplicaSlotOwner();

  ReplicaSlotOwner(const ReplicaSlotOwner&) = delete;
  ReplicaSlotOwner& operator=(const ReplicaSlotOwner&) = delete;

  Status OpenAndRecover(bool create_if_missing = true);
  Status AdoptWatermark(uint64_t epoch, uint64_t watermark);
  Status Resync(const FileSetAndMeta& snapshot, int source);
  void DescribeRecovery(TakeoverReplicaSlotReply* reply);
  struct VersionPin {
    std::shared_ptr<ReplicaSlotOwner> owner;
    Version* version;
    std::shared_ptr<VersionBlockGcSlot> gc_slot;
    std::string op_hold_name;
    ~VersionPin();
  };
  void Close();
  void HandleAddL0(const AddL0Arg& request, AddL0Reply* reply);
  void HandleSyncVersion(const SyncVersionArg& request,
                         SyncVersionReply* reply);
  void HandleReportReplicaFilesReady(const ReportReplicaFilesReadyArg& request,
                                     ReportReplicaFilesReadyReply* reply);
  void HandleGet(const GetArg& request, GetReply* reply);
  Status ScanLiveEntries(
      std::string_view start_key, bool include_start, uint32_t limit,
      std::vector<std::pair<std::string, std::string>>* entries, bool* has_more,
      std::string* next_key);
  void HandleRecoverVersion(const RecoverVersionArg& request,
                            RecoverVersionReply* reply);
  bool HandleAddReplica(const AddReplicaArg& request);
  void RegisterPendingOutput(uint64_t file_number, ProcessIdentity writer);
  void UnregisterPendingOutput(uint64_t file_number);
  void SetFrozen(bool frozen, uint64_t epoch, int fail_io_slot = -1);
  void PausePublish(bool paused);
  void RetryFailedExecutor(uint32_t node_id);
  uint64_t storage_generation() const { return storage_generation_; }
  Status CollectProtectedBlocks(std::set<uint64_t>* blocks,
                                ProcessIdentity dead,
                                std::set<uint64_t>* retained);
  bool RemoveObsoleteFiles();

  uint64_t owner_epoch() const { return owner_epoch_; }

 private:
  friend struct ReplicaSlotOwnerTestPeer;
  ReplicaSlotOwner(DBImpl* host_db, int slot, uint64_t owner_epoch,
                   std::unique_ptr<Env> slot_env, const Options& options,
                   const std::string& dbname, uint64_t generation);
  struct SyncTask {
    OrderedVersionEdit edit;
    RpcObjectHandle copy_sync;
    int source_slot = 0;
    bool snapshot = false;
    bool dispatch_complete = false;
    std::set<uint64_t> retry_files;
    bool local_retry = false;
    std::set<uint64_t> local_retries;
    std::map<uint64_t, uint32_t> executor_by_file;
    std::vector<FileMetaData> to_copy;
    uint64_t attempt_id = 0;
    std::map<uint64_t, uint64_t> file_sizes;
    std::set<uint64_t> ready_files;
    std::set<uint64_t> publishing_files;
  };

  Status CopyAndApply(const SyncTask& task, bool takeover = false);
  void TrackInstalledEdit(const VersionEdit& edit)
      EXCLUSIVE_LOCKS_REQUIRED(mutex_);
  Status Get(const ReadOptions& options, const Slice& key, std::string* value);
  Status CopyFile(FileMetaData* file, int source_slot, uint64_t attempt_id,
                  uint64_t storage_generation,
                  uint64_t* copied_block_count = nullptr,
                  bool* emitted_copy_blocks_start = nullptr,
                  uint64_t snapshot_total_files = 0,
                  const std::vector<int>* guarded_sources = nullptr,
                  bool takeover = false);
  bool BeginRetry(uint64_t edit_id, SyncTask& task);
  void DispatchUnreadySstFiles(uint64_t edit_id, uint64_t attempt_id,
                               bool force_local);
  Status ReadFileDataBlockOffsets(uint64_t file_number, uint64_t file_size,
                                  std::vector<uint64_t>* offsets);
  void ApplyLoop();
  void CleanupLoop();
  void GcLoop();
  void ReportCopySyncComplete(const RpcObjectHandle& copy_sync, bool failed);
  bool CheckOwnerEpoch(uint64_t request_epoch) const;

  DBImpl* host_db_;
  int slot_;
  const uint64_t owner_epoch_;
  uint32_t gc_attempt_sequence_ = 0;
  std::atomic<uint64_t> add_l0_gc_attempt_{1};
  const std::string dbname_;
  std::atomic<bool> publish_paused_{false};
  std::atomic<bool> frozen_{false};
  std::unique_ptr<Env> slot_env_;
  Options slot_options_;
  InternalKeyComparator internal_comparator_;
  port::Mutex mutex_;
  port::CondVar reads_drained_{&mutex_};
  size_t in_flight_reads_ GUARDED_BY(mutex_) = 0;
  bool draining_reads_ GUARDED_BY(mutex_) = false;
  std::mutex install_gate_;
  std::mutex sync_handler_mu_;
  std::unique_ptr<TableCache> table_cache_;
  std::unique_ptr<VersionSet> versions_;
  std::unique_ptr<VersionEditStream> ordered_stream_;
  struct LiveFile {
    int level;
    uint64_t size;
  };
  std::unordered_map<uint64_t, LiveFile> live_files_ GUARDED_BY(mutex_);
  std::set<uint64_t> pending_outputs_;
  std::map<uint64_t, ProcessIdentity> pending_flushes_;
  std::set<std::string> pending_obsolete_files_;
  std::mutex worker_mu_;
  const uint64_t storage_generation_;
  size_t in_flight_report_publishes_ = 0;
  size_t in_flight_snapshot_publishes_ = 0;
  std::condition_variable worker_cv_;
  std::map<uint64_t, SyncTask> pending_sync_;
  SyncTask* applying_sync_ = nullptr;
  ReplicaPublishStateMachine publish_sm_;
  std::deque<SyncTask> pending_snapshots_;
  std::thread apply_worker_;
  std::thread cleanup_worker_;
  std::shared_ptr<VersionBlockGcSlot> gc_slot_;
  uint64_t gc_pool_incarnation_ = 0;
  HolderFloorTracker floor_tracker_;
  std::string holder_name_;
  std::thread gc_worker_;
  std::atomic<bool> gc_dirty_{false};
  std::mutex gc_mu_;
  std::condition_variable gc_cv_;
  bool gc_exit_ = false;
  std::atomic<uint64_t> gc_reclaimed_vts_{0};
  std::atomic<uint64_t> gc_reclaimed_blocks_{0};
  std::atomic<bool> opened_{false};
  bool closing_ = false;
  bool cleanup_requested_ = false;
  uint64_t last_swept_manifest_number_ = 0;
};

}  // namespace leveldb

#endif
