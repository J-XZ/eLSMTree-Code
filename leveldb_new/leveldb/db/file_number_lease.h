// P1-01 module 6: file-number range lease primitives.
//
// The issuer is a pure in-memory high-water allocator; persistence belongs to
// the job ledger (type=5 lease records, type=6 watermark record). A lease
// must be appended and synced to the ledger BEFORE the range becomes visible
// to the caller -- handing out numbers first is exactly the known EEXIST
// failure mode.
#ifndef STORAGE_LEVELDB_DB_FILE_NUMBER_LEASE_H_
#define STORAGE_LEVELDB_DB_FILE_NUMBER_LEASE_H_

#include <atomic>
#include <cstdint>
#include <set>

namespace leveldb {

inline constexpr uint32_t kFileNumberLeaseCount = 4096;

struct FileNumberRange {
  uint64_t start = 0;  // inclusive
  uint64_t limit = 0;  // exclusive

  bool valid() const { return limit > start; }
};

class FileNumberIssuer {
 public:
  explicit FileNumberIssuer(uint64_t recovered_next) : next_(recovered_next) {}

  // Peek only computes; persistence is the caller's job. The caller appends
  // the returned range to the ledger and Syncs before CommitTake. count must
  // be kFileNumberLeaseCount.
  FileNumberRange Peek(uint32_t count) const;
  void CommitTake(const FileNumberRange& range);  // next_ = range.limit

  uint64_t next() const { return next_.load(std::memory_order_acquire); }
  // Recovery / MarkFileNumberUsed: never lowers the watermark.
  void RaiseToAtLeast(uint64_t next);

 private:
  std::atomic<uint64_t> next_{2};
};

// Locally cached lease held by every DBImpl (main caches its own issuance,
// followers cache RPC grants). Not thread-safe: callers hold DBImpl::mutex_.
class FileNumberLeaseCache {
 public:
  bool Empty() const { return !(limit_ > next_); }
  // Empty() must be false when calling this (caller refills first).
  uint64_t TakeOne();
  void Install(FileNumberRange range) {
    next_ = range.start;
    limit_ = range.limit;
  }

 private:
  uint64_t next_ = 0;
  uint64_t limit_ = 0;
};

// Insert every n in [range.start, range.limit) into *pending.
// pending must be non-null. Empty/invalid range is a no-op.
//
// M6FIX: the GC that scans the shared blobFS tree runs only on kMain (and
// ReplicaSlotOwner), so protecting in-flight SSTs requires the numbers to sit
// in MAIN's pending_outputs_. Registering a whole granted range at issuance
// restores the baseline invariant ("every SST number is known to main before
// its file exists") without per-file RPCs: entries are retired by the
// existing erase-on-install paths; WAL-only numbers merely linger, which is
// acceptable for the process lifetime.
void InsertFileNumbersIntoPending(std::set<uint64_t>* pending,
                                  FileNumberRange range);

// Installed files may already be absent. Leave adjacent leases intact.
inline void EraseFileNumbersFromPending(std::set<uint64_t>* pending,
                                        FileNumberRange range) {
  if (range.valid()) {
    pending->erase(pending->lower_bound(range.start),
                   pending->lower_bound(range.limit));
  }
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_FILE_NUMBER_LEASE_H_
