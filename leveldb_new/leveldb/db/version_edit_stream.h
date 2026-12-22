// P1-04 follower side ordered apply stream: strict order, dedup, gap cache,
// in-memory watermark. The RPC handler only classifies incoming edits and
// replies immediately (baseline latency); a single background consumer gates
// application through this stream and advances the watermark only after the
// edit is applied.
#ifndef STORAGE_LEVELDB_DB_VERSION_EDIT_STREAM_H_
#define STORAGE_LEVELDB_DB_VERSION_EDIT_STREAM_H_

#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <vector>

#include "db/version_edit.h"
#include "leveldb/status.h"

namespace leveldb {

struct FileSetAndMeta;
class VersionSet;

class VersionEditStream {
 public:
  enum class Action {
    kDuplicate,   // id <= watermark, stale retry or old epoch: drop
    kEnqueue,     // id == watermark + 1: caller MUST schedule bg apply,
                  // pending_ now owns the id (dedups retries)
    kCached,      // future id: cached until the gap is filled
    kDeferOwned,  // future id owned WITHOUT caching (defer-only mode): the
                  // caller queues it and the bg gate defers until in order
    kCacheFull,   // future id dropped: bounded cache overflow (backpressure
                  // signal to the sender, never silent unbounded growth)
  };
  struct Receipt {
    Action action;
    uint64_t watermark = 0;    // durable watermark at decision time
    uint64_t accepted_id = 0;  // != 0 when this exact id is owned (enqueued)
                               // or already covered; sender skips repair
    // Cache entries discarded because the sender adopted a newer epoch.
    // Caller must ReleaseRemoteVersion any pins they carried; pending_
    // in-flight edits are left alone.
    std::vector<OrderedVersionEdit> dropped_cache;
  };

  // Called on the RPC handler thread. Never applies anything and never
  // blocks on background work.
  // defer_only=true: future ids take ownership (pending_) without being
  // cached — used when payloads must stay with their own delivery context.
  Receipt OnReceive(const OrderedVersionEdit& e, bool defer_only = false);

  // Background-side gate before applying a queued edit.
  enum class Gate { kApply, kStale, kDefer };
  Gate BeforeApply(uint64_t edit_id);

  // Background-side: edit_id was applied successfully. Advances the watermark
  // and returns now-contiguous cached edits (removed from cache, marked
  // pending; caller must apply them in order via BeforeApply-free direct
  // application followed by AfterApplied for each).
  Status AfterApplied(uint64_t edit_id,
                      std::vector<OrderedVersionEdit>* drained);

  // Background-side: applying edit_id failed. Releases ownership so a later
  // resend can retry; the watermark stays put.
  void OnApplyFailed(uint64_t edit_id);

  uint64_t AppliedWatermark() const;
  uint64_t Epoch() const {
    std::lock_guard lock(mu_);
    return epoch_;
  }
  size_t CachedCount() const;

  // If dropped != nullptr, previously cached (not yet applied) edits are
  // moved there so the caller can release any remote_version pins.
  void SetEpochAndWatermark(uint64_t epoch, uint64_t wm,
                            std::vector<OrderedVersionEdit>* dropped = nullptr);

  // Storage promotion replaces the file set within the same compute epoch.
  void InstallStorageSnapshot(VersionSet& versions,
                              const FileSetAndMeta& snapshot);

  Status InstallComputeSnapshot(VersionSet& versions, FileSetAndMeta& snapshot);

  static constexpr size_t kMaxCache = 10000;

  // kDuplicate for watermark+1 means pending_ still owns the predecessor
  // but the apply arg may have been dropped. The RPC handler must re-enqueue
  // that payload; otherwise RepairFollower resends are no-ops and the
  // stream is HOL-blocked forever.
  static bool ShouldReenqueueOwnedPredecessor(uint64_t edit_id,
                                              uint64_t applied_watermark) {
    return edit_id > 0 && edit_id == applied_watermark + 1;
  }

 private:
  mutable std::mutex mu_;
  uint64_t epoch_ = 1;
  uint64_t applied_watermark_ = 0;
  std::map<uint64_t, OrderedVersionEdit> cache_;  // future edits (gap)
  std::set<uint64_t> pending_;  // ids owned by queued/in-flight bg applies
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_VERSION_EDIT_STREAM_H_
