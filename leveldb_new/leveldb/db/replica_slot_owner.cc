#include <gsl/gsl>
#include "db/replica_slot_owner.h"

#include "db/write_rpc_status.h"
#include <algorithm>
#include <chrono>
#include <charconv>
#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <tuple>
#include <utility>

#include "db/db_impl.h"
#include "db/db_iter.h"
#include "db/filename.h"
#include "db/table_cache.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/table.h"
#include "leveldb/table_builder_async.h"
#include "mytest/my_config.h"
#include "my_signal.h"
#include "spdk/elsmtree_copy.h"
#include "table/format.h"
#include "table/merger.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include "util/mutexlock.h"
#include "xzxz_grpc_client.h"

namespace leveldb {
namespace {

static constexpr std::chrono::milliseconds kSstEnqueueDeadline{10000};

int TableCacheSize(const Options& options) {
  return options.max_open_files - 10;
}

bool ParseStorageNodeId(const std::string& name, uint32_t* node_id) {
  if (name.size() <= 6 || name.compare(0, 4, "Node") != 0 ||
      name.compare(name.size() - 2, 2, "n1") != 0) {
    return false;
  }
  const char* begin = name.data() + 4;
  const char* end = name.data() + name.size() - 2;
  const auto result = std::from_chars(begin, end, *node_id);
  return result.ec == std::errc{} && result.ptr == end;
}

struct CopyCommand {
  int source_slot = 0;
  uint32_t source_storage_node_id = 0;
  std::string destination_storage_node;
  std::vector<elsmtree_copy_range> ranges;
};

struct BatchCopyGroupKey {
  int source_slot = 0;
  std::string from_storage;
  std::string to_storage;
  bool operator<(const BatchCopyGroupKey& other) const {
    return std::tie(source_slot, from_storage, to_storage) <
           std::tie(other.source_slot, other.from_storage, other.to_storage);
  }
};

struct PreparedReplicaSst {
  std::string table_name;
  std::unique_ptr<WritableFile> destination;
  std::unique_ptr<TableBuilderAsyncWithDataBlockPool> builder;
  Status finish_status;
};

}  // namespace

static Status ReadCompleteReplicaSst(
    Env* env, const std::string& name, uint64_t* file_size,
    const spdk_env::BlobfsDistributedFileMeta* prepared = nullptr,
    bool* reused = nullptr) {
  RandomAccessFile* raw = nullptr;
  const auto s = env->NewRandomAccessFile(name, &raw, 0);
  std::unique_ptr<RandomAccessFile> file(raw);
  if (!s.ok()) return s;
  if (!file) return Status::IOError("missing replica SST handle", name);
  const auto size = file->GetSize();
  char scratch[Footer::kEncodedLength];
  Slice footer;
  if (size < sizeof(scratch) ||
      !file->Read(size - sizeof(scratch), sizeof(scratch), &footer, scratch)
           .ok() ||
      footer.size() != sizeof(scratch) ||
      DecodeFixed64(footer.data() + footer.size() - 8) != kTableMagicNumber)
    return Status::Corruption("incomplete replica SST", name);
  if (prepared) {
    const auto* existing = file->GetBlobMeta();
    if (!existing || !existing->HasCompleteBlobfsMeta())
      return Status::Corruption("missing published replica placement", name);
    *reused =
        existing->GetStorageNodeName() != prepared->GetStorageNodeName() ||
        existing->GetClusterList() != prepared->GetClusterList();
  }
  *file_size = size;
  return Status::OK();
}

ReplicaSlotOwner::ReplicaSlotOwner(DBImpl* host_db, int slot,
                                   uint64_t owner_epoch)
    : ReplicaSlotOwner(
          host_db, slot, owner_epoch,
          std::unique_ptr<Env>(Env::NewSlotBoundEnv(host_db->spdk_env_, slot)),
          host_db->options_, host_db->dbname_,
          host_db->SlotRebindGeneration(slot)) {}

ReplicaSlotOwner::ReplicaSlotOwner(DBImpl* host_db, int slot,
                                   uint64_t owner_epoch,
                                   std::unique_ptr<Env> slot_env,
                                   const Options& options,
                                   const std::string& dbname,
                                   uint64_t generation)
    : host_db_(host_db),
      slot_(slot),
      owner_epoch_(owner_epoch),
      dbname_(dbname),
      slot_env_(std::move(slot_env)),
      slot_options_(options),
      internal_comparator_(slot_options_.comparator),
      storage_generation_(generation) {
  assert(slot_ >= 0);
  slot_options_.which_copy = slot_;
  slot_options_.spdk_env = slot_env_.get();
  slot_options_.env = slot_env_.get();
  slot_options_.block_cache = nullptr;
  if (host_db_ != nullptr) slot_options_.type = host_db_->type;
  table_cache_ = std::make_unique<TableCache>(
      dbname_, slot_options_, TableCacheSize(slot_options_), nullptr);
  versions_ =
      std::make_unique<VersionSet>(dbname_, &slot_options_, table_cache_.get(),
                                   &internal_comparator_, nullptr);
  versions_->type = slot_options_.type;
  versions_->is_replica_slot = true;
  ordered_stream_ = std::make_unique<VersionEditStream>();
}

ReplicaSlotOwner::~ReplicaSlotOwner() { Close(); }

Status ReplicaSlotOwner::OpenAndRecover(bool create_if_missing) {
  std::lock_guard<std::mutex> gate(install_gate_);
  if (opened_) return Status::OK();
  std::string manifest;
  Status s = (slot_env_->GetZookeeperClient() ||
              slot_env_->SupportsDeferredBlobPublish())
                 ? ReadCurrentFile(slot_env_.get(), dbname_,
                                   storage_generation_, &manifest)
                 : slot_env_->FileExists(CurrentFileName(dbname_));
  const bool fresh = s.IsNotFound();
  if (!s.ok() && (!fresh || !create_if_missing)) return s;
  if (fresh) {
    uint64_t number = 1;
    s = NextManifestNumber(slot_env_.get(), dbname_, &number);
    if (s.ok()) s = versions_->NewDB(number, storage_generation_);
    if (!s.ok()) return s;
  }

  bool save_manifest = false;
  s = versions_->Recover(&save_manifest, false, storage_generation_);
  if (!s.ok()) return s;
  if (host_db_ != nullptr && slot_env_->GetZookeeperClient() != nullptr) {
    const uint64_t pool = slot_env_->GetPoolIncarnation(slot_);
    const auto gc_slot = host_db_->GetOrCreateGcSlot(pool, slot_);
    if (gc_slot == nullptr)
      return Status::IOError("replica GC slot unavailable");
    const auto holder = VersionBlockGcSlot::SlotOwnerHolderName(
        host_db_->LocalProcessIdentity().physical_node_id, owner_epoch_);
    const uint64_t floor = versions_->LastInstalledGcMeta().vt_seq;
    if (fresh ||
        host_db_->main_authority_.state == MainAuthorityState::kRecovering) {
      if (!fresh)
        s = gc_slot->ResolvePendingVts(versions_->RecoveredGcAttemptIds());
      if (s.ok()) s = gc_slot->AdmitOrRegisterHolder(holder, floor);
    } else {
      s = gc_slot->ReconcilePendingVtsOnTakeover(
          versions_->RecoveredGcAttemptIds(), "", holder, floor);
    }
    if (!s.ok()) return s;
    gc_slot_ = gc_slot;
    gc_pool_incarnation_ = pool;
    holder_name_ = holder;
    floor_tracker_.ResetForPool(pool, slot_);
    floor_tracker_.OnFloorPublished(floor);
    for (uint64_t id : versions_->RecoveredGcAttemptIds()) {
      if ((id >> 32) == ((uint64_t{1} << 31) | owner_epoch_)) {
        gc_attempt_sequence_ =
            std::max(gc_attempt_sequence_, static_cast<uint32_t>(id));
      }
    }
  }
  if (versions_->ReplicaOutboxEpoch() != 0) {
    ordered_stream_->SetEpochAndWatermark(versions_->ReplicaOutboxEpoch(),
                                          versions_->ReplicaWatermark());
  }
  if (save_manifest) {
    VersionEdit edit;
    edit.SetLogNumber(versions_->LogNumber());
    mutex_.Lock();
    s = versions_->LogAndApply(&edit, &mutex_);
    mutex_.Unlock();
    if (!s.ok()) return s;
  }

  {
    std::lock_guard<std::mutex> lock(worker_mu_);
    closing_ = false;
    cleanup_requested_ = false;
  }
  last_swept_manifest_number_ = 0;
  {
    MutexLock lock(&mutex_);
    draining_reads_ = false;
    versions_->SetVersionDestroyedCallback([this] {
      gc_dirty_.store(true, std::memory_order_release);
      gc_cv_.notify_one();
    });
    live_files_.clear();
    for (int level = 0; level < config::kNumLevels; ++level) {
      for (const auto* file : versions_->current()->files_[level]) {
        live_files_.emplace(file->number, LiveFile{level, file->file_size});
      }
    }
  }
  opened_ = true;
  apply_worker_ = std::thread(&ReplicaSlotOwner::ApplyLoop, this);
  cleanup_worker_ = std::thread(&ReplicaSlotOwner::CleanupLoop, this);
  if (gc_slot_ != nullptr) {
    {
      std::lock_guard lock(gc_mu_);
      gc_exit_ = false;
    }
    gc_worker_ = std::thread(&ReplicaSlotOwner::GcLoop, this);
  }
  return Status::OK();
}

void ReplicaSlotOwner::Close() {
  {
    std::lock_guard<std::mutex> handler(sync_handler_mu_);
    std::lock_guard<std::mutex> gate(install_gate_);
    std::lock_guard<std::mutex> lock(worker_mu_);
    opened_ = false;
    closing_ = true;
  }
  PausePublish(true);
  if (apply_worker_.joinable()) apply_worker_.join();
  if (cleanup_worker_.joinable()) cleanup_worker_.join();
  {
    std::lock_guard lock(gc_mu_);
    gc_exit_ = true;
  }
  gc_cv_.notify_one();
  if (gc_worker_.joinable()) gc_worker_.join();
  {
    MutexLock lock(&mutex_);
    draining_reads_ = true;
    while (in_flight_reads_ != 0) reads_drained_.Wait();
    if (table_cache_) table_cache_->EvictSlot(slot_);
    versions_->SetVersionDestroyedCallback({});
  }
  if (gc_slot_ != nullptr) {
    const auto status = gc_slot_->UnregisterHolder(holder_name_);
    if (!status.ok()) {
      std::fprintf(stderr, "replica GC holder unregister failed: %s\n",
                   status.ToString().c_str());
    }
    gc_slot_.reset();
  }
}

ReplicaSlotOwner::VersionPin::~VersionPin() {
  {
    MutexLock lock(&owner->mutex_);
    version->Unref();
  }
  if (gc_slot != nullptr) {
    const auto status = gc_slot->ReleaseOpHold(op_hold_name);
    if (!status.ok()) {
      std::fprintf(stderr, "replica version GC hold release failed: %s\n",
                   status.ToString().c_str());
    }
  }
}

void ReplicaSlotOwner::GcLoop() {
  using namespace std::chrono_literals;
  using Clock = std::chrono::steady_clock;
  const auto pool = gc_pool_incarnation_;
  const std::set<std::string> expected_holders{holder_name_};
  auto last_floor = Clock::now();
  auto last_reclaim = last_floor;
  auto next_reclaim = last_reclaim + 1500ms;
  unsigned burst_passes = 0;
  auto active = [this] {
    std::lock_guard worker_lock(worker_mu_);
    return opened_ && !closing_ && !frozen_.load(std::memory_order_acquire) &&
           !publish_paused_.load(std::memory_order_acquire);
  };
  std::unique_lock lock(gc_mu_);
  while (!gc_exit_) {
    const auto now = Clock::now();
    const bool dirty = gc_dirty_.load(std::memory_order_acquire);
    const auto next_floor = last_floor + (dirty ? 250ms : 500ms);
    if (dirty) {
      next_reclaim =
          std::min(next_reclaim, std::max(next_floor, last_reclaim + 250ms));
    }
    const auto next_tick = std::min(next_floor, next_reclaim);
    if (now < next_tick) {
      gc_cv_.wait_until(lock, next_tick, [this, dirty] {
        return gc_exit_ ||
               (!dirty && gc_dirty_.load(std::memory_order_acquire));
      });
      continue;
    }
    lock.unlock();
    if (now >= next_floor) {
      gc_dirty_.exchange(false, std::memory_order_acq_rel);
      last_floor = Clock::now();
      if (active() && slot_env_->GetPoolIncarnation(slot_) == pool) {
        uint64_t min_live;
        {
          MutexLock version_lock(&mutex_);
          min_live = versions_->MinLiveVersionGcSeqLocked(pool, slot_);
        }
        uint64_t floor;
        if (floor_tracker_.TryReservePendingFloor(min_live, &floor)) {
          const auto status =
              gc_slot_->UpdateHolderFloorMonotonic(holder_name_, floor);
          if (status.ok()) {
            floor_tracker_.OnFloorPublished(floor);
          } else {
            floor_tracker_.OnFloorPublishFailed(floor);
          }
        }
      }
    }
    if (now >= next_reclaim) {
      lock.lock();
      if (gc_exit_) break;
      lock.unlock();
      bool has_more = false;
      bool reclaimed = false;
      if (active() && slot_env_->GetPoolIncarnation(slot_) == pool) {
        GcReclaimStats stats;
        const auto status = gc_slot_->ReclaimOnce(
            expected_holders, slot_env_->GetDataBlockCount(slot_),
            [this, pool](uint64_t seq, const std::vector<uint64_t>& blocks,
                         uint32_t batch, bool final_batch) {
              if (frozen_.load(std::memory_order_acquire) ||
                  publish_paused_.load(std::memory_order_acquire)) {
                return Status::Aborted("replica GC paused");
              }
              return slot_env_->ReleaseGcVersionBlocks(slot_, pool, seq, blocks,
                                                       batch, final_batch);
            },
            256, &stats);
        gc_reclaimed_vts_.fetch_add(stats.reclaimed_vts,
                                    std::memory_order_relaxed);
        gc_reclaimed_blocks_.fetch_add(stats.reclaimed_blocks,
                                       std::memory_order_relaxed);
        if (!status.ok() && !status.IsAborted() &&
            host_db_->enable_compaction_trace_) {
          std::fprintf(stderr, "replica GC reclaim failed slot=%d: %s\n", slot_,
                       status.ToString().c_str());
        }
        has_more = status.ok() && stats.has_more;
        reclaimed = stats.reclaimed_vts > 0;
      }
      last_reclaim = Clock::now();
      if (has_more && ++burst_passes < 4) {
        next_reclaim = last_reclaim + 50ms;
      } else {
        burst_passes = 0;
        next_reclaim =
            last_reclaim + ((has_more || reclaimed) ? 250ms : 1500ms);
      }
    }
    lock.lock();
  }
}

Status ReplicaSlotOwner::AdoptWatermark(uint64_t epoch, uint64_t watermark) {
  std::lock_guard<std::mutex> gate(install_gate_);
  MutexLock lock(&mutex_);
  if (!opened_ || epoch == 0 ||
      (versions_->ReplicaOutboxEpoch() != 0 &&
       (epoch < versions_->ReplicaOutboxEpoch() ||
        (epoch == versions_->ReplicaOutboxEpoch() &&
         watermark < versions_->ReplicaWatermark())))) {
    return Status::InvalidArgument("replica watermark moved backwards");
  }
  VersionEdit edit;
  edit.SetReplicaWatermark(epoch, watermark);
  const Status s = versions_->LogAndApply(&edit, &mutex_);
  if (!s.ok()) return s;
  ordered_stream_->SetEpochAndWatermark(epoch, watermark);
  return Status::OK();
}

Status ReplicaSlotOwner::Resync(const FileSetAndMeta& snapshot, int source) {
  std::lock_guard handler(sync_handler_mu_);
  if (!opened_ || !frozen_ || !publish_paused_ || source == slot_ ||
      snapshot.fileset.size() != config::kNumLevels ||
      !snapshot.authority_epoch)
    return Status::InvalidArgument("invalid frozen replica snapshot");
  SyncTask task;
  task.snapshot = true;
  task.source_slot = source;
  task.attempt_id = snapshot.authority_epoch;
  task.edit.epoch = snapshot.authority_epoch;
  task.edit.edit_id = snapshot.copy_latest_edit_id;
  {
    std::lock_guard gate(install_gate_);
    MutexLock lock(&mutex_);
    if (versions_->ReplicaOutboxEpoch() > task.edit.epoch ||
        versions_->ReplicaWatermark() > task.edit.edit_id)
      return Status::Aborted("stale replica snapshot");
    for (const auto& [number, file] : live_files_)
      task.edit.payload.deleted_files_.emplace(file.level, number);
    for (int level = 0; level < config::kNumLevels; ++level) {
      for (const auto& file : snapshot.fileset[level]) {
        task.edit.payload.deleted_files_.erase({level, file.number});
        task.edit.payload.new_files_.emplace_back(level, file);
      }
    }
  }
  auto status = CopyAndApply(task, true);
  if (!status.ok()) return status;
  {
    std::lock_guard lock(worker_mu_);
    pending_snapshots_.clear();
    pending_sync_.clear();
    publish_sm_ = {};
  }
  MutexLock lock(&mutex_);
  pending_outputs_.clear();
  pending_flushes_.clear();
  ordered_stream_->SetEpochAndWatermark(task.edit.epoch, task.edit.edit_id);
  return Status::OK();
}

void ReplicaSlotOwner::DescribeRecovery(TakeoverReplicaSlotReply* reply) {
  std::lock_guard<std::mutex> gate(install_gate_);
  MutexLock lock(&mutex_);
  unsigned files = 0;
  for (int level = 0; level < config::kNumLevels; ++level) {
    files += versions_->NumLevelFiles(level);
  }
  reply->set_recovered_files(files);
  reply->set_recovered_watermark(versions_->ReplicaWatermark());
  reply->set_owner_epoch(owner_epoch());
}

bool ReplicaSlotOwner::CheckOwnerEpoch(uint64_t request_epoch) const {
  return request_epoch == owner_epoch();
}

void ReplicaSlotOwner::HandleAddL0(const AddL0Arg& request, AddL0Reply* reply) {
  ReplicaGcHolds holds;
  auto release_holds =
      gsl::finally([&] { host_db_->ReleaseReplicaGcHolds(std::move(holds)); });
  std::unique_lock<std::mutex> gate(install_gate_);
  reply->set_owner_epoch(owner_epoch());
  if (request.stream_epoch() < ordered_stream_->Epoch() ||
      request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch()) || !opened_ ||
      frozen_.load(std::memory_order_acquire) ||
      publish_paused_.load(std::memory_order_acquire)) {
    reply->set_owner_epoch(0);
    return;
  }

  {
    std::lock_guard lock(worker_mu_);
    if (closing_ || publish_paused_.load(std::memory_order_acquire)) {
      reply->set_owner_epoch(0);
      return;
    }
    ++in_flight_snapshot_publishes_;
  }
  auto finish = gsl::finally([&] {
    std::lock_guard lock(worker_mu_);
    --in_flight_snapshot_publishes_;
    worker_cv_.notify_all();
  });

  VersionEditLight light;
  VersionEditLightFromPb(request.vel(), &light,
                         internal_comparator_.user_comparator(),
                         versions_->L0BloomResolver());
  if (light.new_files_.size() != 1 || light.new_files_.front().first != 0 ||
      !light.deleted_files_.empty()) {
    reply->set_owner_epoch(0);
    return;
  }

  VersionEdit edit;
  edit.new_files_ = light.new_files_;
  edit.deleted_files_ = light.deleted_files_;
  const uint64_t file_number = edit.new_files_[0].second.number;
  const auto superseded = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    return request.superseding_copy_edit_id() != 0 &&
           request.copy_outbox_epoch() == versions_->ReplicaOutboxEpoch() &&
           versions_->ReplicaWatermark() >= request.superseding_copy_edit_id();
  };
  bool already_installed = false;
  {
    MutexLock lock(&mutex_);
    const auto live = live_files_.find(file_number);
    already_installed = superseded() || live != live_files_.end();
    if (live != live_files_.end() && live->second.level == 0) {
      versions_->AttachL0BloomIfMissing(
          file_number, edit.new_files_.front().second.bloom_for_L0);
    }
  }
  if (already_installed) {
    host_db_->RetireMemReplicaForSlot(
        slot_, request.from_which_node(), request.from_which_mem(),
        request.config_epoch(), request.source_boot_inc());
    reply->set_owner_epoch(owner_epoch());
    return;
  }
  const std::string table_name = TableFileName(dbname_, file_number);
  RandomAccessFile* file = nullptr;
  Status s = slot_env_->NewRandomAccessFile(table_name, &file, slot_);
  uint64_t file_size = s.ok() && file != nullptr ? file->GetSize() : 0;
  delete file;
  if ((!s.ok() || file_size == 0) && host_db_->source_copy_ != slot_) {
    const int source = host_db_->source_copy_;
    const uint64_t generation = host_db_->SlotRebindGeneration(slot_);
    auto sources = host_db_->ReplicaCopySourceSlots(slot_, source);
    gate.unlock();
    auto source_guards = host_db_->AcquireReplicaCopySources(slot_, &sources);
    const auto attempt =
        add_l0_gc_attempt_.fetch_add(1, std::memory_order_relaxed);
    if (host_db_->spdk_env_->GetZookeeperClient() != nullptr) {
      if (request.stream_epoch() == 0) {
        reply->set_owner_epoch(0);
        return;
      }
      const auto name = VersionBlockGcSlot::CopyHoldName(
          slot_, request.stream_epoch(), "addl0", file_number, attempt);
      for (int candidate : sources) {
        const auto pool = host_db_->spdk_env_->GetPoolIncarnation(candidate);
        auto gc_slot = host_db_->GetOrCreateGcSlot(pool, candidate);
        if (gc_slot == nullptr) {
          reply->set_owner_epoch(0);
          return;
        }
        const Status admission =
            candidate == light.gc_meta.slot_id &&
                    pool == light.gc_meta.pool_incarnation
                ? gc_slot->AcquireOpHold(name, light.gc_meta.vt_seq)
                : gc_slot->AcquireOpHoldAtCurrentFloor(name);
        if (!admission.ok()) {
          reply->set_owner_epoch(0);
          return;
        }
        holds.emplace_back(std::move(gc_slot), std::vector<std::string>{name});
      }
    }
    gate.lock();
    if (!opened_ || frozen_.load(std::memory_order_acquire) ||
        publish_paused_.load(std::memory_order_acquire) ||
        generation != host_db_->SlotRebindGeneration(slot_)) {
      reply->set_owner_epoch(0);
      return;
    }
    {
      MutexLock lock(&mutex_);
      const auto live = live_files_.find(file_number);
      already_installed = superseded() || live != live_files_.end();
      if (live != live_files_.end() && live->second.level == 0) {
        versions_->AttachL0BloomIfMissing(
            file_number, edit.new_files_.front().second.bloom_for_L0);
      }
    }
    if (already_installed) {
      host_db_->RetireMemReplicaForSlot(
          slot_, request.from_which_node(), request.from_which_mem(),
          request.config_epoch(), request.source_boot_inc());
      return;
    }
    s = CopyFile(&edit.new_files_[0].second, source, 1, generation, nullptr,
                 nullptr, 0, &sources);
    if (s.ok()) file_size = edit.new_files_[0].second.file_size;
  }
  if (!s.ok() || file_size == 0) {
    reply->set_owner_epoch(0);
    return;
  }
  edit.new_files_[0].second.file_size = file_size;

  mutex_.Lock();
  versions_->StampL0File(&edit.new_files_.front().second);
  versions_->MarkFileNumberUsed(file_number);
  s = versions_->LogAndApply(&edit, &mutex_);
  if (s.ok()) {
    TrackInstalledEdit(edit);
    pending_flushes_.erase(file_number);
  }
  mutex_.Unlock();
  if (!s.ok()) {
    reply->set_owner_epoch(0);
    return;
  }

  host_db_->RetireMemReplicaForSlot(
      slot_, request.from_which_node(), request.from_which_mem(),
      request.config_epoch(), request.source_boot_inc());
  reply->set_owner_epoch(owner_epoch());
}

void ReplicaSlotOwner::HandleSyncVersion(const SyncVersionArg& request,
                                         SyncVersionReply* reply) {
  std::lock_guard<std::mutex> handler(sync_handler_mu_);
  if (request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch()) || !opened_ ||
      frozen_.load(std::memory_order_acquire) ||
      publish_paused_.load(std::memory_order_acquire) ||
      !request.has_ordered_edit() ||
      (request.adopt_watermark() > 0 && request.ordered_edit().epoch() == 0)) {
    return;
  }

  const uint64_t current_epoch = ordered_stream_->Epoch();
  if (request.ordered_edit().epoch() < current_epoch) return;
  reply->set_owner_epoch(owner_epoch());
  // Publication IDs are local to the copy epoch. A surviving owner can
  // receive the new epoch via either AddReplica or the first ordinary edit.
  const bool new_epoch = request.ordered_edit().epoch() > current_epoch;
  if (new_epoch && !request.replica_snapshot()) {
    std::lock_guard lock(worker_mu_);
    if (!pending_sync_.empty() || applying_sync_ != nullptr) return;
    publish_sm_ = {};
  }
  if (request.adopt_watermark() > 0) {
    const Status s = AdoptWatermark(request.ordered_edit().epoch(),
                                    request.adopt_watermark());
    if (s.ok()) {
      reply->set_applied_watermark(request.adopt_watermark());
      reply->set_accepted_edit_id(request.adopt_watermark());
    }
    return;
  }

  SyncTask task;
  task.copy_sync = RpcObjectHandleFromPb(request.copy_sync());
  task.source_slot = request.source_copy();
  task.snapshot = request.replica_snapshot();
  OrderedVersionEditFromPb(request.ordered_edit(), &task.edit,
                           internal_comparator_.user_comparator(),
                           task.snapshot ? L0BloomHolder::SourceBloomResolver{}
                                         : versions_->L0BloomResolver());
  if (task.snapshot) {
    task.attempt_id = 1;
    {
      std::lock_guard<std::mutex> lock(worker_mu_);
      pending_snapshots_.push_back(std::move(task));
    }
    worker_cv_.notify_all();
    reply->set_accepted_edit_id(request.ordered_edit().edit_id());
    reply->set_applied_watermark(ordered_stream_->AppliedWatermark());
    return;
  }
  if (task.edit.edit_id == 0) return;

  auto receipt = ordered_stream_->OnReceive(task.edit, true);
  reply->set_applied_watermark(receipt.watermark);
  reply->set_accepted_edit_id(receipt.accepted_id);
  switch (receipt.action) {
    case VersionEditStream::Action::kEnqueue:
    case VersionEditStream::Action::kDeferOwned: {
      std::set<uint64_t> copy_file_numbers;
      std::set<uint64_t> inflight_files;
      {
        std::lock_guard<std::mutex> lock(worker_mu_);
        for (const auto& [pending_id, pending_task] : pending_sync_) {
          if (pending_id >= task.edit.edit_id) continue;
          for (const auto& [level, file] :
               pending_task.edit.payload.new_files_) {
            inflight_files.insert(file.number);
          }
        }
      }
      {
        MutexLock lock(&mutex_);
        for (const auto& [level, file] : task.edit.payload.new_files_) {
          const bool installed = inflight_files.count(file.number) != 0 ||
                                 live_files_.contains(file.number);
          if (!installed) {
            copy_file_numbers.insert(file.number);
            task.to_copy.push_back(file);
          }
        }
      }

      {
        MutexLock lock(&mutex_);
        pending_outputs_.insert(copy_file_numbers.begin(),
                                copy_file_numbers.end());
      }
      bool begun;
      {
        std::lock_guard<std::mutex> lock(worker_mu_);
        task.attempt_id = 1;
        begun = publish_sm_.Begin(task.edit.edit_id, owner_epoch(),
                                  task.attempt_id, copy_file_numbers);
        if (begun) pending_sync_.emplace(task.edit.edit_id, task);
      }
      if (!begun) {
        ordered_stream_->OnApplyFailed(task.edit.edit_id);
        ReportCopySyncComplete(task.copy_sync, true);
        reply->set_accepted_edit_id(0);
        return;
      }
      worker_cv_.notify_all();
      DispatchUnreadySstFiles(task.edit.edit_id, task.attempt_id, false);
      return;
    }
    case VersionEditStream::Action::kDuplicate: {
      if (task.copy_sync.empty()) return;
      if (receipt.accepted_id != 0) {
        std::lock_guard lock(worker_mu_);
        const auto it = pending_sync_.find(task.edit.edit_id);
        auto* pending =
            it == pending_sync_.end() ? applying_sync_ : &it->second;
        if (pending && pending->edit.edit_id == task.edit.edit_id &&
            pending->edit.epoch == task.edit.epoch) {
          if (pending->copy_sync.empty()) pending->copy_sync = task.copy_sync;
          if (pending->copy_sync == task.copy_sync) return;
        }
        reply->set_applied_watermark(ordered_stream_->AppliedWatermark());
        reply->set_accepted_edit_id(0);
      }
      ReportCopySyncComplete(task.copy_sync,
                             reply->applied_watermark() < task.edit.edit_id);
      return;
    }
    case VersionEditStream::Action::kCached:
    case VersionEditStream::Action::kCacheFull:
      return;
  }
}

void ReplicaSlotOwner::RetryFailedExecutor(uint32_t node_id) {
  std::lock_guard lock(worker_mu_);
  for (auto& [id, task] : pending_sync_) {
    for (const auto& [file, executor] : task.executor_by_file) {
      if (executor == node_id && !task.ready_files.contains(file))
        task.retry_files.insert(file);
    }
  }
  worker_cv_.notify_all();
}

bool ReplicaSlotOwner::BeginRetry(uint64_t edit_id, SyncTask& task) {
  if (!publish_sm_.RetryAttempt(edit_id, owner_epoch(), task.attempt_id + 1,
                                task.retry_files))
    return false;
  for (auto file : task.retry_files) task.executor_by_file.erase(file);
  task.retry_files.clear();
  ++task.attempt_id;
  task.dispatch_complete = false;
  return true;
}

void ReplicaSlotOwner::DispatchUnreadySstFiles(uint64_t edit_id,
                                               uint64_t attempt_id,
                                               bool force_local) {
  std::shared_ptr<const DBImpl::ExecutorPeers> executors;
  const uint32_t self =
      host_db_->self_compute_id_.load(std::memory_order_relaxed);
  uint64_t generation;
  std::map<int, PrepareReplicaSstBatchArg> batches;
  {
    std::lock_guard<std::mutex> lock(worker_mu_);
    const auto it = pending_sync_.find(edit_id);
    if (closing_ || it == pending_sync_.end() ||
        it->second.attempt_id != attempt_id)
      return;
    uint64_t config_epoch;
    executors = host_db_->SnapshotExecutorPeers(&config_epoch);
    const int n = static_cast<int>(executors->size());
    generation = storage_generation_;
    auto& task = it->second;
    for (const auto& file : task.to_copy) {
      if (task.ready_files.contains(file.number) ||
          task.executor_by_file.contains(file.number))
        continue;
      if (force_local) task.local_retries.insert(file.number);
      const int index = force_local ? -1
                                    : ReplicaPlacement::SstExecutorIndex(
                                          file.number, slot_, n);
      const uint32_t executor = index < 0 ? self : (*executors)[index].node_id;
      task.executor_by_file[file.number] = executor;
      auto& batch = batches[index];
      if (batch.files_size() == 0) {
        batch.set_target_slot(slot_);
        batch.set_storage_generation(generation);
        batch.set_owner_epoch(owner_epoch());
        batch.set_config_epoch(config_epoch);
        batch.set_edit_id(edit_id);
        batch.set_attempt_id(attempt_id);
        batch.set_owner_node_id(self);
        batch.set_primary_source_slot(task.source_slot);
        for (const auto& [source, env] : host_db_->slot_envs_) {
          if (source != slot_ && source != task.source_slot) {
            batch.add_fallback_source_slots(source);
          }
        }
      }
      auto* item = batch.add_files();
      item->set_file_number(file.number);
      item->set_file_size(file.file_size);
    }
  }

  std::vector<
      std::unique_ptr<AsyncClientCallBaseWithType<PrepareReplicaSstBatchReply>>>
      calls;
  std::vector<const PrepareReplicaSstBatchArg*> sent;
  std::set<uint64_t> rejected;
  const auto reject = [&](const PrepareReplicaSstBatchArg& batch) {
    for (const auto& file : batch.files()) rejected.insert(file.file_number());
  };
  for (auto& [index, batch] : batches) {
    if (index < 0 || (*executors)[index].node_id == self) {
      if (!host_db_->EnqueueReplicaSstBatch(batch)) reject(batch);
      continue;
    }
    sent.push_back(&batch);
    auto* client = (*executors)[index].client;
    XzGrpcAttemptOptions opts;
    opts.deadline = std::chrono::system_clock::now() + kSstEnqueueDeadline;
    calls.emplace_back(
        client
            ->CallAsync<PrepareReplicaSstBatchArg, PrepareReplicaSstBatchReply>(
                &XzxzServiceTest::Stub::PrepareAsyncPrepareReplicaSstBatch,
                batch, nullptr, nullptr, opts));
  }
  for (size_t i = 0; i < calls.size(); ++i) {
    auto& call = calls[i];
    call->Wait();
    if (call->GetStatus()->ok() && !call->GetReplyConstRef().accepted())
      reject(*sent[i]);
  }
  {
    std::lock_guard<std::mutex> lock(worker_mu_);
    const auto it = pending_sync_.find(edit_id);
    if (generation == storage_generation_ && it != pending_sync_.end() &&
        it->second.attempt_id == attempt_id) {
      it->second.dispatch_complete = true;
      it->second.local_retry |= !rejected.empty();
      it->second.retry_files.merge(rejected);
    }
  }
  worker_cv_.notify_all();
}

void ReplicaSlotOwner::HandleReportReplicaFilesReady(
    const ReportReplicaFilesReadyArg& request,
    ReportReplicaFilesReadyReply* reply) {
  const bool deferred = slot_env_->SupportsDeferredBlobPublish();
  const auto discard_deferred_request = [&] {
    if (!deferred) return;
    for (const auto& file : request.results()) {
      reply->add_discard_temp_file_numbers(file.file_number());
    }
  };
  if (request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch())) {
    reply->set_error("replica file readiness epoch or slot mismatch");
    discard_deferred_request();
    return;
  }
  struct FileWorkItem {
    uint64_t file_number = 0;
    uint64_t file_size = 0;
    bool ok = false;
    std::string error;
    std::string final_name;
    Status publish_status;
    bool reused = false;
    spdk_env::BlobfsDistributedFileMeta meta;
  };
  std::vector<FileWorkItem> work_items;
  {
    std::lock_guard<std::mutex> lock(worker_mu_);
    if (frozen_.load(std::memory_order_acquire) ||
        publish_paused_.load(std::memory_order_acquire) ||
        request.storage_generation() != storage_generation_) {
      reply->set_error("replica file readiness storage generation changed");
      discard_deferred_request();
      return;
    }
    const auto it = pending_sync_.find(request.edit_id());
    if (closing_ || it == pending_sync_.end()) {
      reply->set_error("stale replica file readiness report");
      discard_deferred_request();
      return;
    }
    {
      auto& task = it->second;
      for (const auto& file : request.results()) {
        const auto executor = task.executor_by_file.find(file.file_number());
        if (!publish_sm_.MatchesAttempt(request.edit_id(), request.attempt_id(),
                                        file.file_number()) ||
            executor == task.executor_by_file.end() ||
            executor->second != request.executor_node_id() ||
            task.publishing_files.contains(file.file_number())) {
          reply->set_error("unexpected replica file result");
          discard_deferred_request();
          return;
        }
      }
      work_items.reserve(static_cast<size_t>(request.results_size()));
      for (const auto& file : request.results()) {
        if (task.ready_files.contains(file.file_number())) continue;
        if (!task.publishing_files.insert(file.file_number()).second) continue;
        FileWorkItem item;
        item.file_number = file.file_number();
        item.file_size = file.file_size();
        item.ok = file.ok();
        item.error = file.error();
        item.final_name = TableFileNameEasy(dbname_, file.file_number());
        if (deferred && item.ok && !file.encoded_meta().empty()) {
          const auto& data = file.encoded_meta();
          item.ok = item.meta.DecodeFrom(data.data(), data.size()) &&
                    item.meta.GetCurrentUsedSize() == item.file_size &&
                    item.file_size > 0 && file.pool_ready_version() >= 0;
          if (!item.ok) item.error = "invalid deferred replica metadata";
          item.meta.SetFileName(item.final_name);
          item.meta.SetWhichCopy(slot_);
          item.meta.SetPoolReadyVersion(file.pool_ready_version());
#ifdef ELSMTREE_BLOB_META
          item.meta.SetCreateRpcNs(file.create_rpc_ns());
#endif
        }
        work_items.push_back(std::move(item));
      }
      ++in_flight_report_publishes_;
    }
  }
  auto finish = gsl::finally([&] {
    std::lock_guard lock(worker_mu_);
    const auto it = pending_sync_.find(request.edit_id());
    if (it != pending_sync_.end()) {
      for (const auto& item : work_items) {
        it->second.publishing_files.erase(item.file_number);
      }
    }
    --in_flight_report_publishes_;
    worker_cv_.notify_all();
  });
  std::vector<spdk_env::BlobfsDistributedFileMeta*> publish;
  for (auto& item : work_items) {
    if (!item.ok) {
      item.publish_status = Status::IOError(item.error);
      continue;
    }
    if (deferred) {
      if (item.meta.HasCompleteBlobfsMeta()) {
        publish.push_back(&item.meta);
      } else if (!VerifyCompleteReplicaSst(slot_env_.get(), item.final_name,
                                           item.file_size)) {
        item.publish_status =
            Status::Corruption("missing prepared replica SST");
      }
      continue;
    }
    if (!item.file_size)
      item.publish_status = Status::Corruption("invalid replica SST size");
  }

  while (!publish.empty()) {
    const auto status = slot_env_->PublishFileMetasBatch(publish);
    if (status.ok()) break;
    const bool conflict =
        spdk_env::FileRpcStatusIsNodeExists(status.ToString());
    std::vector<spdk_env::BlobfsDistributedFileMeta*> missing;
    size_t index = 0;
    for (auto& item : work_items) {
      if (index == publish.size()) break;
      if (&item.meta != publish[index]) continue;
      ++index;
      if (conflict) {
        item.publish_status =
            ReadCompleteReplicaSst(slot_env_.get(), item.final_name,
                                   &item.file_size, &item.meta, &item.reused);
        if (item.publish_status.IsNotFound()) {
          missing.push_back(&item.meta);
        }
      } else {
        item.publish_status = status;
        if (!status.IsIOError())
          reply->add_discard_temp_file_numbers(item.file_number);
      }
    }
    if (missing.size() == publish.size()) break;
    for (auto& item : work_items) {
      if (item.publish_status.IsNotFound()) item.publish_status = Status::OK();
    }
    publish.swap(missing);
  }

  bool stale_after_io = false;
  {
    std::lock_guard<std::mutex> lock(worker_mu_);
    const auto it = pending_sync_.find(request.edit_id());
    if (closing_ || it == pending_sync_.end() ||
        request.storage_generation() != storage_generation_) {
      stale_after_io = true;
    } else {
      auto& task = it->second;
      for (const auto& item : work_items) {
        if (item.reused) {
          reply->add_discard_temp_file_numbers(item.file_number);
        }
        if (task.ready_files.contains(item.file_number)) continue;
        if (!item.publish_status.ok()) {
          task.retry_files.insert(item.file_number);
          task.local_retry = true;
          continue;
        }
        if (publish_sm_.ReportFile(request.edit_id(), owner_epoch(),
                                   request.attempt_id(), item.file_number,
                                   true) ==
            ReplicaPublishStateMachine::Report::kAccepted) {
          task.retry_files.erase(item.file_number);
          task.file_sizes[item.file_number] = item.file_size;
          task.ready_files.insert(item.file_number);
        }
      }
      reply->set_accepted(std::all_of(
          work_items.begin(), work_items.end(),
          [](const auto& item) { return item.publish_status.ok(); }));
      worker_cv_.notify_all();
    }
  }
  if (stale_after_io) {
    reply->set_error("stale replica file readiness report");
    if (deferred) {
      for (const auto& item : work_items) {
        if (item.reused) reply->add_discard_temp_file_numbers(item.file_number);
      }
    }
  }
}

void ReplicaSlotOwner::HandleGet(const GetArg& request, GetReply* reply) {
  if (request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch())) {
    SetWriteRpcDbStatus(reply,
                        Status::UnavailableView("replica slot unavailable"));
    return;
  }
  if (request.return_internal_record()) {
    SetWriteRpcDbStatus(
        reply, Status::NotSupported("internal record read unsupported"));
    return;
  }
  ReadOptions options;
  options.snapshot_sequence_number = request.snapshot_sequence_number();
  options.mem_only = request.mem_only();
  std::string value;
  Status s = Get(options, request.key(), &value);
  reply->set_value(std::move(value));
  SetWriteRpcDbStatus(reply, s);
}

Status ReplicaSlotOwner::Get(const ReadOptions& options, const Slice& key,
                             std::string* value) {
  Version* version = nullptr;
  SequenceNumber sequence = 0;
  {
    MutexLock lock(&mutex_);
    if (!opened_) return Status::IOError("replica slot unavailable");
    ++in_flight_reads_;
    version = versions_->current();
    version->Ref();
    sequence = options.snapshot_sequence_number == UINT64_MAX
                   ? versions_->LastSequence()
                   : options.snapshot_sequence_number;
  }
  ReadOptions read_options = options;
  read_options.snapshot_sequence_number = sequence;
  LookupKey lookup_key(key, sequence);
  Status s;
  {
    const FlushNvmfIoGuard foreground_io;
    s = version->Get(read_options, lookup_key, value);
  }
  {
    MutexLock lock(&mutex_);
    version->Unref();
    if (--in_flight_reads_ == 0 && draining_reads_) reads_drained_.Signal();
  }
  return s;
}

Status ReplicaSlotOwner::ScanLiveEntries(
    std::string_view start_key, bool include_start, uint32_t limit,
    std::vector<std::pair<std::string, std::string>>* entries, bool* has_more,
    std::string* next_key) {
  if (!limit || !entries || !has_more || !next_key) {
    return Status::InvalidArgument("invalid replica scan arguments");
  }
  Version* version;
  {
    MutexLock lock(&mutex_);
    if (!opened_ || frozen_) return Status::IOError("replica slot unavailable");
    ++in_flight_reads_;
    version = versions_->current();
    version->Ref();
  }
  auto release = gsl::finally([&] {
    MutexLock lock(&mutex_);
    version->Unref();
    if (--in_flight_reads_ == 0 && draining_reads_) reads_drained_.Signal();
  });

  const FlushNvmfIoGuard foreground_io;
  const auto* cmp =
      dynamic_cast<const InternalKeyComparator*>(slot_options_.comparator);
  if (!cmp) cmp = &internal_comparator_;
  std::vector<Iterator*> children;
  version->AddIterators(ReadOptions{.fill_cache = false}, &children, cmp);
  std::unique_ptr<Iterator> iter(
      NewDBIterator(cmp->user_comparator(),
                    NewMergingIterator(cmp, children.data(), children.size()),
                    kMaxSequenceNumber));
  const Slice start(start_key.data(), start_key.size());
  iter->Seek(start);
  if (!include_start && iter->Valid() &&
      cmp->user_comparator()->Compare(iter->key(), start) == 0) {
    iter->Next();
  }
  entries->clear();
  next_key->clear();
  *has_more = false;
  while (iter->Valid() && entries->size() < limit) {
    entries->emplace_back(iter->key().ToString(), iter->value().ToString());
    iter->Next();
  }
  const Status status = iter->status();
  if (!status.ok()) {
    entries->clear();
    return status;
  }
  *has_more = iter->Valid();
  if (*has_more) *next_key = entries->back().first;
  return Status::OK();
}

void ReplicaSlotOwner::HandleRecoverVersion(const RecoverVersionArg& request,
                                            RecoverVersionReply* reply) {
  if (request.has_replica_mem_snapshot()) {
    host_db_->ReadReplicaMemRecoveryPage(request, reply);
    return;
  }
  reply->set_owner_epoch(owner_epoch());
  if (request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch())) {
    return;
  }

  static std::atomic<uint64_t> next_pin_seq{ProcessBootInc()};
  for (int attempt = 0; attempt < 2; ++attempt) {
    std::lock_guard<std::mutex> gate(install_gate_);
    if (!opened_) return;
    const bool protect_pin = slot_env_->GetZookeeperClient() != nullptr;
    const uint64_t pool = slot_env_->GetPoolIncarnation(slot_);
    const auto gc_slot =
        protect_pin ? host_db_->GetOrCreateGcSlot(pool, slot_) : nullptr;
    if (protect_pin && gc_slot == nullptr) {
      reply->set_replica_mem_error("replica GC slot unavailable");
      return;
    }
    FileSetAndMeta files;
    Version* version;
    {
      MutexLock lock(&mutex_);
      version = versions_->current();
      if (protect_pin && (version->GcMeta().pool_incarnation != pool ||
                          version->GcMeta().slot_id != slot_)) {
        reply->set_replica_mem_error("replica version GC pool mismatch");
        return;
      }
      files = versions_->GetAllFilesMeta();
      version->Ref();
      files.copy_latest_edit_id = versions_->ReplicaWatermark();
    }
    std::unique_ptr<VersionPin> pin(
        new VersionPin{shared_from_this(), version, nullptr, {}});
    if (gc_slot != nullptr) {
      const auto name = VersionBlockGcSlot::PinHoldName(
          slot_, owner_epoch_,
          next_pin_seq.fetch_add(1, std::memory_order_relaxed));
      const auto status =
          gc_slot->AcquireOpHold(name, version->GcVtSeq(), true);
      if (!status.ok()) {
        if (status.IsAborted() && attempt == 0) continue;
        reply->set_replica_mem_error(status.ToString());
        return;
      }
      pin->gc_slot = gc_slot;
      pin->op_hold_name = name;
    }
    files.remote_version = host_db_->rpc_objects_.Register(
        pin.get(), RpcObjectKind::kReplicaVersion);
    pin.release();
    FileSetAndMeta2RecoverVersionReply(files, reply);
    reply->set_owner_epoch(owner_epoch());
    if (request.harvest_replica_mem()) {
      MutexLock lock(&host_db_->mutex_);
      host_db_->CaptureReplicaMemForRecovery(files.remote_version, reply);
    }
    return;
  }
}

bool ReplicaSlotOwner::HandleAddReplica(const AddReplicaArg& request) {
  if (request.target_slot() != slot_ ||
      !CheckOwnerEpoch(request.owner_epoch()) || !opened_) {
    return false;
  }
  if (request.stage() == kAddReplicaQuiesceStage) {
    if (request.slot() == slot_) PausePublish(true);
    return true;
  }
  return true;
}

void ReplicaSlotOwner::RegisterPendingOutput(uint64_t file_number,
                                             ProcessIdentity writer) {
  MutexLock lock(&mutex_);
  pending_flushes_[file_number] = writer;
}

void ReplicaSlotOwner::UnregisterPendingOutput(uint64_t file_number) {
  MutexLock lock(&mutex_);
  pending_flushes_.erase(file_number);
}

void ReplicaSlotOwner::SetFrozen(bool frozen, uint64_t epoch,
                                 int fail_io_slot) {
  if (!CheckOwnerEpoch(epoch)) return;
  auto& state = host_db_->slot_copy_state_.at(slot_);
  std::vector<uint64_t> abandoned_outputs;
  {
    std::lock_guard copy_lock(state.copy_mu);
    std::lock_guard lock(worker_mu_);
    frozen_.store(frozen, std::memory_order_release);
    publish_paused_.store(frozen || state.paused, std::memory_order_release);
    if (frozen && fail_io_slot >= 0) {
      for (auto it = pending_sync_.begin(); it != pending_sync_.end();) {
        if (it->second.source_slot == fail_io_slot) {
          const uint64_t edit_id = it->first;
          publish_sm_.Abandon(edit_id, owner_epoch());
          ordered_stream_->OnApplyFailed(edit_id);
          for (const auto& [level, file] : it->second.edit.payload.new_files_) {
            abandoned_outputs.push_back(file.number);
          }
          it = pending_sync_.erase(it);
        } else {
          ++it;
        }
      }
    }
    if (!frozen) cleanup_requested_ = true;
  }
  if (!abandoned_outputs.empty()) {
    MutexLock mlock(&mutex_);
    for (uint64_t file_number : abandoned_outputs) {
      pending_outputs_.erase(file_number);
    }
  }
  worker_cv_.notify_all();
}

void ReplicaSlotOwner::PausePublish(bool paused) {
  std::unique_lock lock(worker_mu_);
  publish_paused_.store(paused, std::memory_order_release);
  worker_cv_.notify_all();
  if (paused)
    worker_cv_.wait(lock, [&] {
      return in_flight_report_publishes_ == 0 &&
             in_flight_snapshot_publishes_ == 0;
    });
}

std::vector<uint64_t> ObsoleteDeletedFilesForBlockRetirement(
    const VersionEdit& edit) {
  std::set<uint64_t> new_file_numbers;
  for (const auto& [level, file] : edit.new_files_) {
    new_file_numbers.insert(file.number);
  }
  std::vector<uint64_t> obsolete;
  for (const auto& [level, file_number] : edit.deleted_files_) {
    if (new_file_numbers.count(file_number) == 0) {
      obsolete.push_back(file_number);
    }
  }
  return obsolete;
}

bool VerifyCompleteReplicaSst(Env* env, const std::string& name,
                              uint64_t expected_size) {
  uint64_t size;
  return expected_size >= Footer::kEncodedLength &&
         ReadCompleteReplicaSst(env, name, &size).ok() && size == expected_size;
}

static Status PrepareReplicaSstFileFromSlot(
    Env* source_env, Env* dest_slot_env, const Options& options,
    const std::string& dbname, FileMetaData& file, int target_slot,
    int source_slot,
    std::map<BatchCopyGroupKey, std::vector<std::pair<uint64_t, uint64_t>>>*
        grouped_blocks,
    PreparedReplicaSst* prepared,
    std::vector<spdk_env::BlockReturnExtent>* extents, bool deferred) {
  const std::string table_name = TableFileNameEasy(dbname, file.number);
  RandomAccessFile* source_file_raw = nullptr;
  Status s = source_env->NewRandomAccessFile(table_name, &source_file_raw,
                                             source_slot);
  if (!s.ok() || source_file_raw == nullptr) {
    delete source_file_raw;
    return s.ok() ? Status::IOError(table_name, "null source file") : s;
  }
  std::unique_ptr<RandomAccessFile> source_file(source_file_raw);
  Table* source_table_raw = nullptr;
  s = Table::Open(options, source_file.get(), source_file->GetSize(),
                  &source_table_raw);
  if (!s.ok() || source_table_raw == nullptr) {
    delete source_table_raw;
    return s.ok() ? Status::Corruption(table_name, "null source table") : s;
  }
  std::unique_ptr<Table> source_table(source_table_raw);
  std::unique_ptr<Iterator> index(source_table->NewIteratorOfIndexBlock());

  WritableFile* destination_raw = nullptr;
  s = dest_slot_env->NewWritableFileWithEasyFileName(table_name,
                                                     &destination_raw, 0, true);
  if (!s.ok() || destination_raw == nullptr) {
    delete destination_raw;
    if (s.IsIOError() || spdk_env::FileRpcStatusIsNodeExists(s.ToString())) {
      auto existing =
          ReadCompleteReplicaSst(dest_slot_env, table_name, &file.file_size);
      if (!existing.IsNotFound()) return existing;
    }
    return s.ok() ? Status::IOError(table_name, "null destination file") : s;
  }
  std::unique_ptr<WritableFile> destination(destination_raw);
  destination->SetDeferPublishToBatch(deferred);
  auto builder = std::make_unique<TableBuilderAsyncWithDataBlockPool>(
      options, destination.get());
  builder->env = dest_slot_env;

  const auto& storage_ip_map = my_config::g_xz_config.GetStorageNodeIpMap();
  std::vector<std::string*> from_storage_node_ptrs;
  std::vector<uint64_t> from_lbas;
  std::vector<std::string*> to_storage_node_ptrs;
  std::vector<uint64_t> to_lbas;
  std::vector<uint64_t> local_allocated;
  uint64_t block_alloc_gen = 0;
  index->SeekToFirst();
  while (index->Valid()) {
    const Slice max_key = index->key();
    Slice data = index->value();
    uint32_t block_count = 0;
    if (!GetVarint32(&data, &block_count)) {
      s = Status::Corruption("malformed data block index", table_name);
      break;
    }
    std::vector<uint64_t> destination_offsets;
    std::vector<uint64_t> sizes;
    destination_offsets.reserve(block_count);
    sizes.reserve(block_count);
    for (uint32_t i = 0; i < block_count; ++i) {
      uint64_t source_offset = 0;
      uint32_t size = 0;
      if (!GetVarint64(&data, &source_offset) || !GetVarint32(&data, &size)) {
        s = Status::Corruption("malformed data block handle", table_name);
        break;
      }
      uint64_t destination_offset = 0;
      dest_slot_env->AllocateButNotDoCopyBetweenDataBlock(
          source_offset, source_slot, target_slot, &destination_offset,
          from_storage_node_ptrs, from_lbas, to_storage_node_ptrs, to_lbas,
          &block_alloc_gen);
      destination_offsets.push_back(destination_offset);
      sizes.push_back(size);
      local_allocated.push_back(destination_offset);
    }
    if (!s.ok()) break;
    Slice min_key;
    if (!GetLengthPrefixedSlice(&data, &min_key)) {
      s = Status::Corruption("malformed data block key bounds", table_name);
      break;
    }
    builder->AddDataBlock(destination_offsets, sizes, min_key.ToString(),
                          max_key.ToString());
    index->Next();
  }
  if (s.ok()) s = index->status();

  const uint64_t data_block_count = from_lbas.size();
  if (s.ok() && (to_lbas.size() != data_block_count ||
                 from_storage_node_ptrs.size() != data_block_count ||
                 to_storage_node_ptrs.size() != data_block_count)) {
    s = Status::Corruption("replica block metadata count mismatch", table_name);
  }
  if (s.ok()) {
    for (size_t i = 0; i < data_block_count; ++i) {
      if (from_storage_node_ptrs[i] == nullptr ||
          to_storage_node_ptrs[i] == nullptr) {
        s = Status::Corruption("null storage node in block metadata",
                               table_name);
        break;
      }
      const std::string& from_node = *from_storage_node_ptrs[i];
      const std::string& to_node = *to_storage_node_ptrs[i];
      if (storage_ip_map.count(from_node) == 0 ||
          storage_ip_map.count(to_node) == 0) {
        s = Status::Corruption("unknown storage node in block metadata",
                               table_name);
        break;
      }
    }
  }
  const bool expects_extents = !local_allocated.empty();
  auto local_extents = dest_slot_env->GetBlockReturnExtents(
      std::move(local_allocated), target_slot, block_alloc_gen);
  if (s.ok() && expects_extents && local_extents.empty()) {
    s = Status::Aborted("missing replica output block grant", table_name);
  }
  if (!s.ok()) {
    builder->WaitFinish();
    builder.reset();
    destination->Close();
    if (deferred) {
      if (dest_slot_env->RemoveDeferredBlob(*destination->GetBlobMeta()).ok()) {
        dest_slot_env->ReturnDataBlockExtents(std::move(local_extents),
                                              target_slot);
      }
    } else {
      dest_slot_env->RemoveFile(table_name);
      dest_slot_env->ReturnDataBlockExtents(std::move(local_extents),
                                            target_slot);
    }
    return s;
  }

  for (size_t i = 0; i < data_block_count; ++i) {
    (*grouped_blocks)[{source_slot, *from_storage_node_ptrs[i],
                       *to_storage_node_ptrs[i]}]
        .emplace_back(from_lbas[i], to_lbas[i]);
  }
  *extents = std::move(local_extents);
  prepared->table_name = table_name;
  prepared->finish_status = builder->Finish(false);
  prepared->destination = std::move(destination);
  prepared->builder = std::move(builder);
  return Status::OK();
}

Status WaitForReplicaBlockCopies(my_signal::MySignal& copied) {
  copied.Wait();
  if (copied.Failed()) {
    return Status::IOError("SPDK replica block copy failed");
  }
  for (const auto& child : *copied.GetSubSignalList()) {
    if (child->Failed()) {
      return Status::IOError("SPDK replica block copy failed");
    }
  }
  return Status::OK();
}

static Status ExecuteBatchedReplicaBlockCopies(
    Env* dest_slot_env,
    const std::map<BatchCopyGroupKey,
                   std::vector<std::pair<uint64_t, uint64_t>>>& grouped_blocks,
    [[maybe_unused]] uint64_t* copied_block_count = nullptr,
    [[maybe_unused]] bool* emitted_copy_blocks_start = nullptr,
    [[maybe_unused]] int snapshot_source_slot = -1,
    [[maybe_unused]] uint64_t snapshot_total_files = 0) {
  std::vector<CopyCommand> commands;
  const uint32_t lbas_per_block = static_cast<uint32_t>(
      spdk_env::kBytesPreDataBlock / spdk_env::kBytesPreLogicBlock);
  for (const auto& [key, block_ranges] : grouped_blocks) {
#ifdef ELSMTREE_HA_FA_TS
    if (copied_block_count != nullptr) {
      *copied_block_count += block_ranges.size();
    }
#endif
    uint32_t source_node_id = 0;
    if (!ParseStorageNodeId(key.from_storage, &source_node_id)) {
      return Status::Corruption("invalid source storage node",
                                key.from_storage);
    }
    std::vector<elsmtree_copy_range> ranges;
    ranges.reserve(block_ranges.size());
    for (const auto& [source_lba, destination_lba] : block_ranges) {
      if (!ranges.empty()) {
        auto& last = ranges.back();
        if (last.source_lba + last.block_count == source_lba &&
            last.destination_lba + last.block_count == destination_lba &&
            last.block_count <=
                ELSMTREE_COPY_MAX_BLOCKS_PER_RANGE - lbas_per_block) {
          last.block_count += lbas_per_block;
          continue;
        }
      }
      ranges.push_back({.source_lba = source_lba,
                        .destination_lba = destination_lba,
                        .block_count = lbas_per_block,
                        .reserved = 0});
    }
    for (size_t start = 0; start < ranges.size();
         start += ELSMTREE_COPY_MAX_RANGES) {
      const size_t count =
          std::min<size_t>(ELSMTREE_COPY_MAX_RANGES, ranges.size() - start);
      CopyCommand command;
      command.source_slot = key.source_slot;
      command.source_storage_node_id = source_node_id;
      command.destination_storage_node = key.to_storage;
      command.ranges.assign(ranges.begin() + start,
                            ranges.begin() + start + count);
      commands.push_back(std::move(command));
    }
  }

  const size_t max_inflight = static_cast<size_t>(
      std::max(1, my_config::g_xz_config.GetReplicaCopyMaxInflight()));
  const size_t batch_limit =
      std::min<size_t>(max_inflight, spdk_env::kMaxDoorbellBatchSize);
#ifdef ELSMTREE_HA_FA_TS
  if (!commands.empty() && emitted_copy_blocks_start != nullptr &&
      !*emitted_copy_blocks_start) {
    *emitted_copy_blocks_start = true;
    const auto& destination = commands.front().destination_storage_node;
    const auto& storage_ip_map = my_config::g_xz_config.GetStorageNodeIpMap();
    const auto it = storage_ip_map.find(destination);
    const auto& dest_ip = it == storage_ip_map.end() ? destination : it->second;
    thread_safe_print::FaTs("copy_blocks_start", " dest=", dest_ip,
                            " source_copy=", snapshot_source_slot,
                            " files=", snapshot_total_files, " snapshot=1");
  }
#endif
  for (size_t start = 0; start < commands.size(); start += batch_limit) {
    const size_t end = std::min(commands.size(), start + batch_limit);
    my_signal::MySignal copied;
    copied.Notify();
    for (size_t i = start; i < end; ++i) {
      auto* child = copied.RegisterSubSignal();
      dest_slot_env->CopyDataBlocksAsync(
          commands[i].source_slot, commands[i].source_storage_node_id,
          commands[i].destination_storage_node, commands[i].ranges, child);
    }
    const auto status = WaitForReplicaBlockCopies(copied);
    if (!status.ok()) return status;
  }
  return Status::OK();
}

Status CopyReplicaSstBatch(
    Env* source_env, Env* dest_slot_env, const Options& options,
    const std::string& dbname, int target_slot, uint64_t attempt_id,
    const std::vector<int>& source_slots, std::vector<FileMetaData>* files,
    std::vector<std::vector<spdk_env::BlockReturnExtent>>* per_file_extents,
    uint64_t* failed_file_number,
    std::vector<spdk_env::BlobfsDistributedFileMeta>* metas,
    uint64_t* copied_block_count, bool* emitted_copy_blocks_start,
    int snapshot_source_slot, uint64_t snapshot_total_files) {
  if (failed_file_number != nullptr) *failed_file_number = 0;
  if (source_env == nullptr || dest_slot_env == nullptr || files == nullptr ||
      per_file_extents == nullptr || files->empty() || source_slots.empty()) {
    return Status::InvalidArgument("invalid replica SST batch arguments");
  }
  per_file_extents->assign(files->size(), {});
  const bool deferred = dest_slot_env->SupportsDeferredBlobPublish();
  if (deferred && metas == nullptr) {
    return Status::InvalidArgument("missing replica SST metadata outputs");
  }
  if (metas != nullptr) metas->resize(files->size());
  std::map<BatchCopyGroupKey, std::vector<std::pair<uint64_t, uint64_t>>>
      grouped_blocks;
  std::vector<PreparedReplicaSst> prepared(files->size());

  Status s;
  for (size_t i = 0; i < files->size(); ++i) {
    auto& file = (*files)[i];
    if (attempt_id > 1) {
      auto existing = ReadCompleteReplicaSst(
          dest_slot_env, TableFileNameEasy(dbname, file.number),
          &file.file_size);
      if (existing.ok()) continue;
      if (!existing.IsNotFound()) {
        s = existing;
        if (failed_file_number) *failed_file_number = file.number;
        break;
      }
    }
    Status last = Status::IOError("no replica SST source slot available");
    for (int source_slot : source_slots) {
      if (source_slot == target_slot) continue;
      last = PrepareReplicaSstFileFromSlot(
          source_env, dest_slot_env, options, dbname, file, target_slot,
          source_slot, &grouped_blocks, &prepared[i], &(*per_file_extents)[i],
          deferred);
      if (last.ok()) break;
    }
    if (!last.ok()) {
      s = last;
      if (failed_file_number != nullptr)
        *failed_file_number = (*files)[i].number;
      break;
    }
  }

  if (s.ok()) {
    s = ExecuteBatchedReplicaBlockCopies(
        dest_slot_env, grouped_blocks, copied_block_count,
        emitted_copy_blocks_start, snapshot_source_slot, snapshot_total_files);
  }

  for (size_t i = 0; i < prepared.size(); ++i) {
    if (prepared[i].builder == nullptr) continue;
    prepared[i].builder->WaitFinish();
    if (!s.ok()) continue;
    Status fs = prepared[i].finish_status;
    if (fs.ok()) fs = prepared[i].builder->status();
    if (fs.ok()) fs = prepared[i].destination->Flush();
    if (fs.ok()) fs = prepared[i].destination->Sync();
    const uint64_t written_size =
        fs.ok() ? prepared[i].destination->GetSize() : 0;
    const Status closed = prepared[i].destination->Close();
    if (fs.ok()) fs = closed;
    if (fs.ok() && written_size == 0) {
      fs = Status::IOError("copied SST has zero size", prepared[i].table_name);
    }
    if (!fs.ok()) {
      s = fs;
      if (failed_file_number != nullptr && *failed_file_number == 0) {
        *failed_file_number = (*files)[i].number;
      }
    } else {
      (*files)[i].file_size = written_size;
      if (deferred) (*metas)[i] = *prepared[i].destination->GetBlobMeta();
    }
  }

  if (!s.ok() && deferred) {
    for (size_t i = 0; i < prepared.size(); ++i) {
      auto& dest = prepared[i].destination;
      if (dest == nullptr) continue;
      dest->Close();
      if (dest_slot_env->RemoveDeferredBlob(*dest->GetBlobMeta()).ok() &&
          !(*per_file_extents)[i].empty()) {
        dest_slot_env->ReturnDataBlockExtents(std::move((*per_file_extents)[i]),
                                              target_slot);
      }
    }
    per_file_extents->assign(files->size(), {});
  } else if (!s.ok()) {
    std::vector<std::string> created_names;
    for (auto& item : prepared) {
      if (item.destination) created_names.push_back(std::move(item.table_name));
    }
    prepared.clear();
    std::vector<spdk_env::BlockReturnExtent> all_blocks;
    for (const auto& blocks : *per_file_extents) {
      all_blocks.insert(all_blocks.end(), blocks.begin(), blocks.end());
    }
    dest_slot_env->ReturnDataBlockExtents(std::move(all_blocks), target_slot);
    if (!created_names.empty()) dest_slot_env->RemoveFiles(created_names);
    per_file_extents->assign(files->size(), {});
  }
  return s;
}

Status ReplicaSlotOwner::CopyFile(FileMetaData* file, int source_slot,
                                  uint64_t attempt_id, uint64_t generation,
                                  uint64_t* copied_block_count,
                                  bool* emitted_copy_blocks_start,
                                  uint64_t snapshot_total_files,
                                  const std::vector<int>* guarded_sources,
                                  bool takeover) {
  {
    std::lock_guard lock(worker_mu_);
    if (closing_ || (!takeover && (frozen_ || publish_paused_)) ||
        generation != storage_generation_) {
      return Status::Aborted("replica snapshot storage unavailable or changed");
    }
  }
  auto sources = takeover ? std::vector<int>{source_slot}
                 : guarded_sources
                     ? *guarded_sources
                     : host_db_->ReplicaCopySourceSlots(slot_, source_slot);
  std::vector<FileMetaData> files{*file};
  std::vector<std::vector<spdk_env::BlockReturnExtent>> extents;
  std::vector<spdk_env::BlobfsDistributedFileMeta> metas;
  Status s;
  {
    DBImpl::SlotActiveCopyGuard guard(host_db_->slot_copy_state_.at(slot_));
    if (!guard.acquired() ||
        host_db_->SlotRebindGeneration(slot_) != generation) {
      return Status::Aborted("replica snapshot storage changed");
    }
    auto source_guards =
        guarded_sources == nullptr
            ? host_db_->AcquireReplicaCopySources(slot_, &sources)
            : std::vector<DBImpl::SlotActiveCopyGuard>{};
    s = CopyReplicaSstBatch(host_db_->spdk_env_, slot_env_.get(), slot_options_,
                            dbname_, slot_, attempt_id, sources, &files,
                            &extents, nullptr, &metas, copied_block_count,
                            emitted_copy_blocks_start, source_slot,
                            snapshot_total_files);
  }
  if (!s.ok()) return s;
  if (slot_env_->SupportsDeferredBlobPublish()) {
    auto& meta = metas.front();
    bool admitted = false;
    {
      std::lock_guard lock(worker_mu_);
      admitted = !closing_ && (takeover || !publish_paused_) &&
                 generation == storage_generation_;
      if (admitted) ++in_flight_snapshot_publishes_;
    }
    if (!admitted) {
      if (meta.HasCompleteBlobfsMeta())
        host_db_->ReclaimReplicaSst(slot_, generation, meta, extents.front(),
                                    slot_env_.get());
      return Status::Aborted("replica snapshot storage changed");
    }
    auto finish = gsl::finally([&] {
      std::lock_guard lock(worker_mu_);
      --in_flight_snapshot_publishes_;
      worker_cv_.notify_all();
    });
    if (meta.HasCompleteBlobfsMeta()) {
      s = slot_env_->PublishFileMetasBatch({&meta});
      if (!s.ok() && spdk_env::FileRpcStatusIsNodeExists(s.ToString())) {
        bool reused = false;
        s = ReadCompleteReplicaSst(slot_env_.get(), meta.GetFileName(),
                                   &files[0].file_size, &meta, &reused);
        if (reused) {
          host_db_->ReclaimReplicaSst(slot_, generation, meta, extents.front(),
                                      slot_env_.get());
        }
      } else if (!s.ok() && !s.IsIOError()) {
        host_db_->ReclaimReplicaSst(slot_, generation, meta, extents.front(),
                                    slot_env_.get());
      }
    }
  }
  if (s.ok()) file->file_size = files[0].file_size;
  return s;
}

Status ReplicaSlotOwner::ReadFileDataBlockOffsets(
    uint64_t file_number, uint64_t file_size, std::vector<uint64_t>* offsets) {
  return CollectFileDataBlockOffsets(table_cache_.get(), file_number, file_size,
                                     slot_, slot_env_->GetDataBlockCount(slot_),
                                     offsets);
}

void ReplicaSlotOwner::TrackInstalledEdit(const VersionEdit& edit) {
  mutex_.AssertHeld();
  for (const auto& [level, number] : edit.deleted_files_) {
    const auto live = live_files_.find(number);
    if (live != live_files_.end() && live->second.level == level) {
      live_files_.erase(live);
    }
  }
  for (const auto& [level, file] : edit.new_files_) {
    live_files_.insert_or_assign(file.number, LiveFile{level, file.file_size});
  }
}

Status ReplicaSlotOwner::CopyAndApply(const SyncTask& task, bool takeover) {
  if (!opened_ || (!takeover && (frozen_ || publish_paused_))) {
    return Status::IOError("replica slot publishing is paused");
  }
  VersionEdit edit;
  edit.new_files_ = task.edit.payload.new_files_;
  edit.deleted_files_ = task.edit.payload.deleted_files_;
  if (takeover || !task.snapshot)
    edit.SetReplicaWatermark(task.edit.epoch, task.edit.edit_id);
  std::vector<FileMetaData*> missing_files;
  std::vector<std::pair<uint64_t, uint64_t>> retired_files;
  std::vector<uint64_t> retired_blocks;
  Version* read_base = nullptr;
  {
    MutexLock lock(&mutex_);
    read_base = versions_->current();
    read_base->Ref();
    for (auto& [level, file] : edit.new_files_) {
      const auto live = live_files_.find(file.number);
      if (live == live_files_.end()) {
        missing_files.push_back(&file);
      } else {
        file.file_size = live->second.size;
      }
    }
    for (uint64_t number : ObsoleteDeletedFilesForBlockRetirement(edit)) {
      const auto live = live_files_.find(number);
      if (live != live_files_.end() &&
          edit.deleted_files_.contains({live->second.level, number})) {
        retired_files.emplace_back(number, live->second.size);
      }
    }
  }

  Status s;
#ifdef ELSMTREE_HA_FA_TS
  const uint64_t snapshot_nfiles = edit.new_files_.size();
  uint64_t snapshot_copied_blocks = 0;
  bool emitted_copy_blocks_start = false;
  if (task.snapshot) {
    thread_safe_print::FaTs("copy_files_enter", " files=", snapshot_nfiles,
                            " dest_copy=", slot_,
                            " source_copy=", task.source_slot, " snapshot=1");
  }
#endif
  for (auto* missing : missing_files) {
    auto& file = *missing;
    if (!task.snapshot) {
      const auto ready = task.file_sizes.find(file.number);
      if (task.ready_files.count(file.number) == 0 ||
          ready == task.file_sizes.end() || ready->second == 0) {
        s = Status::IOError("replica SST was not prepared",
                            std::to_string(file.number));
        break;
      }
      file.file_size = ready->second;
      continue;
    }

#ifdef ELSMTREE_HA_FA_TS
    s = CopyFile(&file, task.source_slot, task.attempt_id,
                 host_db_->SlotRebindGeneration(slot_), &snapshot_copied_blocks,
                 &emitted_copy_blocks_start, snapshot_nfiles, nullptr,
                 takeover);
#else
    s = CopyFile(&file, task.source_slot, task.attempt_id,
                 host_db_->SlotRebindGeneration(slot_), nullptr, nullptr, 0,
                 nullptr, takeover);
#endif
    if (!s.ok()) break;
  }
#ifdef ELSMTREE_HA_FA_TS
  if (task.snapshot) {
    if (emitted_copy_blocks_start) {
      thread_safe_print::FaTs(
          "copy_blocks_done", " block_cnt=", snapshot_copied_blocks,
          " files=", snapshot_nfiles, " ok=", s.ok() ? 1 : 0, " snapshot=1");
    }
    thread_safe_print::FaTs("copy_files_done", " files=", snapshot_nfiles,
                            " blocks=", snapshot_copied_blocks,
                            " ok=", s.ok() ? 1 : 0, " snapshot=1");
  }
#endif

  if (s.ok()) {
    for (const auto& [number, size] : retired_files) {
      s = ReadFileDataBlockOffsets(number, size, &retired_blocks);
      if (!s.ok()) break;
    }
  }

  if (s.ok() && takeover && !retired_blocks.empty()) {
    std::set<uint64_t> retained;
    for (const auto& [level, file] : edit.new_files_) {
      std::vector<uint64_t> offsets;
      s = ReadFileDataBlockOffsets(file.number, file.file_size, &offsets);
      if (!s.ok()) break;
      retained.insert(offsets.begin(), offsets.end());
    }
    std::erase_if(retired_blocks,
                  [&](uint64_t block) { return retained.contains(block); });
  }

  {
    MutexLock lock(&mutex_);
    read_base->Unref();
  }

  if (!s.ok()) {
    return s;
  }

  StagingHandle staging;
  std::shared_ptr<VersionBlockGcSlot> gc_slot;
  if (!retired_blocks.empty()) {
    std::sort(retired_blocks.begin(), retired_blocks.end());
    retired_blocks.erase(
        std::unique(retired_blocks.begin(), retired_blocks.end()),
        retired_blocks.end());
    gc_slot = host_db_->GetOrCreateGcSlot(slot_env_->GetPoolIncarnation(slot_),
                                          slot_);
    if (gc_slot == nullptr)
      return Status::IOError("replica GC slot unavailable");
    if (owner_epoch_ >= (uint64_t{1} << 31) ||
        gc_attempt_sequence_ == UINT32_MAX) {
      return Status::Aborted("replica GC attempt sequence exhausted");
    }
    const uint64_t attempt_id =
        (uint64_t{1} << 63) | (owner_epoch_ << 32) | ++gc_attempt_sequence_;
    s = gc_slot->StageRetiredBlocks(
        attempt_id, VersionBlockGcSlot::StagingName(attempt_id, 0),
        retired_blocks, slot_env_->GetDataBlockCount(slot_), &staging);
    if (!s.ok()) return s;
  }

  uint64_t sealed_vt_seq = 0;
  auto abandon_gc = gsl::finally([&] {
    if (s.ok() || gc_slot == nullptr) return;
    const Status cleanup =
        sealed_vt_seq == 0
            ? gc_slot->CleanupUnsealedStaging(staging.staging_name)
            : gc_slot->AbortPending(sealed_vt_seq, staging.staging_name);
    if (!cleanup.ok()) {
      MutexLock lock(&host_db_->mutex_);
      host_db_->RecordBackgroundError(cleanup);
    }
  });
  {
    std::lock_guard<std::mutex> gate(install_gate_);
    if (!opened_ || (!takeover && (frozen_ || publish_paused_))) {
      s = Status::IOError("replica slot publishing is paused");
      return s;
    }
    if (gc_slot != nullptr) {
      s = gc_slot->SealPending(staging, &sealed_vt_seq);
      if (!s.ok()) return s;
    }
    MutexLock lock(&mutex_);
    if (sealed_vt_seq != 0) {
      const auto previous = versions_->LastInstalledGcMeta();
      const uint64_t previous_vt =
          previous.pool_incarnation == staging.pool_incarnation &&
                  previous.slot_id == staging.slot_id
              ? previous.vt_seq
              : 0;
      edit.SetGcVersionBoundary(
          {sealed_vt_seq, previous_vt, staging.attempt_id});
    }
    std::erase_if(edit.new_files_,
                  [&](const auto& added) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
                    const auto& [level, file] = added;
                    const auto live = live_files_.find(file.number);
                    if (live == live_files_.end()) return false;
                    if (live->second.level == level) {
                      if (level == 0) {
                        versions_->AttachL0BloomIfMissing(file.number,
                                                          file.bloom_for_L0);
                      }
                      edit.deleted_files_.erase({level, file.number});
                      return true;
                    }
                    edit.RemoveFile(live->second.level, file.number);
                    return false;
                  });
    for (const auto& [level, file] : edit.new_files_) {
      versions_->MarkFileNumberUsed(file.number);
    }
    s = versions_->LogAndApply(&edit, &mutex_);
    if (s.ok()) {
      TrackInstalledEdit(edit);
      for (const auto& deleted : edit.deleted_files_) {
        pending_obsolete_files_.insert(
            TableFileNameEasy(dbname_, deleted.second));
      }
    }
  }
  if (s.ok() && sealed_vt_seq != 0) {
    auto committed = gc_slot->CommitPendingBatch({sealed_vt_seq});
    if (!committed.ok()) {
      MutexLock lock(&host_db_->mutex_);
      host_db_->RecordBackgroundError(committed);
      return committed;
    }
  }

  if (s.ok()) {
    std::lock_guard<std::mutex> lock(worker_mu_);
    cleanup_requested_ = true;
    worker_cv_.notify_all();
  }
  return s;
}

void ReplicaSlotOwner::ApplyLoop() {
  for (;;) {
    SyncTask task;
    bool has_task = false;
    uint64_t edit_id = 0;
    uint64_t retry_attempt = 0;
    bool retry_locally = false;
    {
      std::unique_lock<std::mutex> lock(worker_mu_);
      const auto ready = [this] {
        if (closing_) return true;
        if (publish_paused_.load(std::memory_order_acquire)) return false;
        const uint64_t next = ordered_stream_->AppliedWatermark() + 1;
        const auto pending = pending_sync_.find(next);
        return !pending_snapshots_.empty() ||
               (pending != pending_sync_.end() &&
                pending->second.dispatch_complete &&
                pending->second.publishing_files.empty() &&
                (!pending->second.retry_files.empty() ||
                 publish_sm_.CanInstall(next)));
      };
      worker_cv_.wait(lock, ready);
      if (closing_) {
        auto snapshots = std::move(pending_snapshots_);
        for (const auto& [id, queued] : pending_sync_) {
          publish_sm_.Abandon(id, owner_epoch());
          ordered_stream_->OnApplyFailed(id);
        }
        pending_sync_.clear();
        lock.unlock();
        for (const auto& snapshot : snapshots) {
          ReportCopySyncComplete(snapshot.copy_sync, true);
        }
        return;
      }
      if (publish_paused_.load(std::memory_order_acquire)) continue;
      if (!pending_snapshots_.empty()) {
        task = std::move(pending_snapshots_.front());
        pending_snapshots_.pop_front();
        has_task = true;
      } else {
        const uint64_t next = ordered_stream_->AppliedWatermark() + 1;
        auto it = pending_sync_.find(next);
        if (it == pending_sync_.end() || !it->second.dispatch_complete)
          continue;
        auto& pending = it->second;
        if (!pending.publishing_files.empty()) continue;
        if (publish_sm_.CanInstall(next)) {
          task = std::move(pending);
          pending_sync_.erase(it);
          applying_sync_ = &task;
          edit_id = next;
          has_task = true;
        } else {
          if (std::any_of(pending.retry_files.begin(),
                          pending.retry_files.end(), [&](auto file) {
                            return pending.local_retries.contains(file);
                          })) {
            std::fprintf(stderr,
                         "elsm_replica_owner_error slot=%d edit=%llu local SST "
                         "copy failed\n",
                         slot_, static_cast<unsigned long long>(next));
            SyncTask failed_task = std::move(pending);
            pending_sync_.erase(it);
            publish_sm_.Abandon(next, owner_epoch());
            lock.unlock();
            {
              MutexLock mlock(&mutex_);
              for (const auto& [level, file] :
                   failed_task.edit.payload.new_files_) {
                pending_outputs_.erase(file.number);
              }
            }
            ordered_stream_->OnApplyFailed(next);
            ReportCopySyncComplete(failed_task.copy_sync, true);
            worker_cv_.notify_all();
            continue;
          }
          if (!BeginRetry(next, pending)) continue;
          retry_locally = std::exchange(pending.local_retry, false);
          edit_id = next;
          retry_attempt = pending.attempt_id;
        }
      }
      if (has_task) ++in_flight_snapshot_publishes_;
    }
    if (retry_attempt != 0) {
      DispatchUnreadySstFiles(edit_id, retry_attempt, retry_locally);
      continue;
    }
    if (!has_task) continue;
    Status s;
    {
      auto finish = gsl::finally([&] {
        std::lock_guard lock(worker_mu_);
        applying_sync_ = nullptr;
        --in_flight_snapshot_publishes_;
        worker_cv_.notify_all();
      });
      s = CopyAndApply(task);
      if (!s.ok() && opened_ &&
          publish_paused_.load(std::memory_order_acquire)) {
        std::lock_guard<std::mutex> lock(worker_mu_);
        if (task.snapshot) {
          pending_snapshots_.push_front(std::move(task));
        } else {
          pending_sync_.emplace(edit_id, std::move(task));
        }
        continue;
      }
      if (edit_id != 0) {
        if (s.ok()) {
          {
            std::lock_guard<std::mutex> lock(worker_mu_);
            publish_sm_.MarkInstalled(edit_id);
          }
          {
            MutexLock lock(&mutex_);
            for (const auto& [level, file] : task.edit.payload.new_files_) {
              pending_outputs_.erase(file.number);
            }
          }
          s = ordered_stream_->AfterApplied(edit_id, nullptr);
        } else {
          std::fprintf(stderr,
                       "elsm_replica_owner_error slot=%d stage=apply "
                       "edit_id=%llu err=%s\n",
                       slot_, static_cast<unsigned long long>(edit_id),
                       s.ToString().c_str());
          {
            MutexLock lock(&mutex_);
            for (const auto& [level, file] : task.edit.payload.new_files_) {
              pending_outputs_.erase(file.number);
            }
          }
          ordered_stream_->OnApplyFailed(edit_id);
        }
      }
      if (!s.ok()) {
        std::lock_guard<std::mutex> lock(worker_mu_);
        closing_ = true;
        worker_cv_.notify_all();
      }
    }
    ReportCopySyncComplete(task.copy_sync, !s.ok());
  }
}

void ReplicaSlotOwner::CleanupLoop() {
  bool retry = false;
  for (;;) {
    std::unique_lock<std::mutex> lock(worker_mu_);
    const auto requested = [this] { return closing_ || cleanup_requested_; };
    if (retry) {
      worker_cv_.wait_for(lock, std::chrono::milliseconds(200), requested);
    } else {
      worker_cv_.wait(lock, requested);
    }
    if (closing_) return;
    cleanup_requested_ = false;
    lock.unlock();
    retry = RemoveObsoleteFiles();
  }
}

void ReplicaSlotOwner::ReportCopySyncComplete(const RpcObjectHandle& copy_sync,
                                              bool failed) {
  if (copy_sync.empty()) return;
  UnrefDataForCopyArg arg;
  RpcObjectHandleToPb(copy_sync, arg.mutable_copy_sync());
  arg.set_failed(failed);
  arg.set_storage_slot(slot_);
  arg.set_owner_epoch(owner_epoch());
  if (host_db_->type == kMain) {
    host_db_->DoUnrefDataForCopy(arg);
  } else if (host_db_->grpc_to_db_manager_node != nullptr) {
    const auto call = XZ_GRPC_SYNC_CALL(host_db_->grpc_to_db_manager_node,
                                        UnrefDataForCopy, arg);
    if (!call->GetStatus()->ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "UnrefDataForCopy RPC failed:", call->GetStatus()->error_message());
    }
  }
}

Status ReplicaSlotOwner::CollectProtectedBlocks(std::set<uint64_t>* blocks,
                                                ProcessIdentity dead,
                                                std::set<uint64_t>* retained) {
  std::vector<Version*> pinned;
  std::set<uint64_t> pending;
  {
    std::lock_guard gate(install_gate_);
    MutexLock lock(&mutex_);
    if (!versions_) return Status::OK();
    versions_->SnapshotVersionsLocked(&pinned);
    if (opened_) {
      pending = pending_outputs_;
      if (dead.boot_inc) {
        std::erase_if(pending_flushes_,
                      [&](const auto& entry) { return entry.second == dead; });
      }
      for (const auto& [number, writer] : pending_flushes_)
        pending.insert(number);
    }
  }
  auto release = gsl::finally([&] {
    MutexLock lock(&mutex_);
    for (auto* version : pinned) version->Unref();
  });
  std::set<uint64_t> live;
  for (const auto* version : pinned) {
    if (version->GcMeta().pool_incarnation != 0 &&
        version->GcMeta().pool_incarnation !=
            slot_env_->GetPoolIncarnation(slot_))
      continue;
    VersionSet::AddLiveFilesFromVersion(version, &live);
  }
  if (retained) {
    retained->insert(live.begin(), live.end());
    retained->insert(pending.begin(), pending.end());
  }
  for (uint64_t file : live) {
    std::vector<uint64_t> offsets;
    const auto status = ReadFileDataBlockOffsets(file, 0, &offsets);
    if (!status.ok()) return status;
    blocks->insert(offsets.begin(), offsets.end());
  }
  for (uint64_t file : pending) {
    if (live.contains(file)) continue;
    uint64_t size = 0;
    const auto fname = TableFileNameEasy(dbname_, file);
    const auto lookup = slot_env_->GetFileSize(fname, &size);
    if (lookup.IsNotFound()) continue;
    if (!lookup.ok()) return lookup;
    if (size < Footer::kEncodedLength) continue;
    std::vector<uint64_t> offsets;
    const auto status = ReadFileDataBlockOffsets(file, size, &offsets);
    if (status.ok()) {
      blocks->insert(offsets.begin(), offsets.end());
      continue;
    }
    if (status.IsNotFound() || status.IsCorruption()) continue;
    return status;
  }
  return Status::OK();
}

bool ReplicaSlotOwner::RemoveObsoleteFiles() {
  if (!opened_ || frozen_) return false;
  std::vector<std::string> remove;
  bool retry = false;
  {
    MutexLock lock(&mutex_);
    const uint64_t manifest = versions_->ManifestFileNumber();
    if (manifest != last_swept_manifest_number_) {
      std::vector<std::string> filenames;
      if (slot_env_->GetChildren(dbname_, &filenames).ok()) {
        for (auto& filename : filenames) {
          uint64_t number;
          FileType type;
          if (ParseFileName(filename, &number, &type) &&
              type == kDescriptorFile && number < manifest) {
            pending_obsolete_files_.insert(std::move(filename));
          }
        }
        last_swept_manifest_number_ = manifest;
      } else {
        retry = true;
      }
    }
    std::set<uint64_t> live;
    versions_->AddLiveFiles(&live);
    for (const auto& filename : pending_obsolete_files_) {
      uint64_t number;
      FileType type;
      if (!ParseFileName(filename, &number, &type)) continue;
      if (type == kTableFile) {
        if (live.contains(number) || pending_outputs_.contains(number) ||
            pending_flushes_.contains(number))
          continue;
        table_cache_->Evict(number);
      } else if (type != kDescriptorFile || number >= manifest) {
        continue;
      }
      remove.push_back(filename);
    }
  }
  if (remove.empty()) return retry;
  std::vector<std::string> removed;
  DBImpl::DeleteObsoleteBatch(slot_env_.get(), dbname_, remove, removed);
  MutexLock lock(&mutex_);
  for (const auto& filename : removed) pending_obsolete_files_.erase(filename);
  return retry || removed.size() != remove.size();
}

}  // namespace leveldb
