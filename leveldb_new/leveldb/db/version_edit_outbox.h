#ifndef STORAGE_LEVELDB_DB_VERSION_EDIT_OUTBOX_H_
#define STORAGE_LEVELDB_DB_VERSION_EDIT_OUTBOX_H_

#include <cstdint>
#include <map>
#include <mutex>
#include <vector>

#include "db/version_edit.h"
#include "leveldb/status.h"

namespace leveldb {

class VersionEditOutbox {
 public:
  // Append payload as ordered edit, assign epoch/edit_id/prev_edit_id,
  // and return the assigned edit. Thread-safe.
  Status Append(const VersionEditLight& payload, OrderedVersionEdit* out);

  // Get edits in [from_edit_id, to_edit_id] inclusive. If to==0 means up to
  // latest. Returns empty vector if range unavailable (already truncated).
  Status GetEdits(uint64_t from_edit_id, uint64_t to_edit_id,
                  std::vector<OrderedVersionEdit>* out) const;

  void TruncateUpTo(uint64_t watermark);

  void RollbackAfter(uint64_t watermark);

  void StartNewEpoch(uint64_t new_epoch, uint64_t durable_watermark);

  uint64_t NextEditId() const;
  uint64_t Epoch() const { return epoch_; }
  size_t PendingCount() const;

  static constexpr size_t kMaxPending = 4096;

 private:
  mutable std::mutex mu_;
  uint64_t epoch_ = 1;
  uint64_t next_edit_id_ = 1;
  uint64_t truncated_watermark_ = 0;              // edits <= this are truncated
  std::map<uint64_t, OrderedVersionEdit> edits_;  // edit_id -> edit
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_VERSION_EDIT_OUTBOX_H_
