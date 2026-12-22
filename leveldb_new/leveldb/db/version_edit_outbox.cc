#include "db/version_edit_outbox.h"

namespace leveldb {

void VersionEditOutbox::StartNewEpoch(uint64_t new_epoch,
                                      uint64_t durable_watermark) {
  std::lock_guard<std::mutex> l(mu_);
  epoch_ = new_epoch;
  next_edit_id_ = durable_watermark + 1;
  truncated_watermark_ = durable_watermark;
  edits_.clear();
}

uint64_t VersionEditOutbox::NextEditId() const {
  std::lock_guard<std::mutex> l(mu_);
  return next_edit_id_;
}

size_t VersionEditOutbox::PendingCount() const {
  std::lock_guard<std::mutex> l(mu_);
  return edits_.size();
}

Status VersionEditOutbox::Append(const VersionEditLight& payload,
                                 OrderedVersionEdit* out) {
  std::lock_guard<std::mutex> l(mu_);
  if (!next_edit_id_ || next_edit_id_ == UINT64_MAX)
    return Status::IOError("edit ID exhausted");
  if (edits_.size() >= kMaxPending) {
    return Status::IOError("outbox pending queue full, backpressure");
  }
  OrderedVersionEdit e;
  e.epoch = epoch_;
  e.edit_id = next_edit_id_;
  e.prev_edit_id = e.edit_id - 1;
  e.payload = payload;
  if (out) *out = e;
  edits_.emplace(next_edit_id_++, std::move(e));
  return Status::OK();
}

Status VersionEditOutbox::GetEdits(uint64_t from_edit_id, uint64_t to_edit_id,
                                   std::vector<OrderedVersionEdit>* out) const {
  std::lock_guard<std::mutex> l(mu_);
  out->clear();
  if (from_edit_id == 0) from_edit_id = 1;
  if (from_edit_id <= truncated_watermark_) {
    return Status::NotFound("edits already truncated");
  }
  uint64_t upper = to_edit_id;
  if (upper == 0 || upper >= next_edit_id_) upper = next_edit_id_ - 1;
  for (uint64_t id = from_edit_id; id <= upper; ++id) {
    auto it = edits_.find(id);
    if (it == edits_.end()) {
      return Status::NotFound("missing edit in range");
    }
    out->push_back(it->second);
  }
  return Status::OK();
}

void VersionEditOutbox::TruncateUpTo(uint64_t watermark) {
  std::lock_guard<std::mutex> l(mu_);
  if (watermark <= truncated_watermark_) return;
  auto it = edits_.begin();
  while (it != edits_.end() && it->first <= watermark) {
    it = edits_.erase(it);
  }
  truncated_watermark_ = watermark;
}

void VersionEditOutbox::RollbackAfter(uint64_t watermark) {
  std::lock_guard<std::mutex> l(mu_);
  if (watermark < truncated_watermark_) return;
  edits_.erase(edits_.upper_bound(watermark), edits_.end());
  if (next_edit_id_ > watermark + 1) {
    next_edit_id_ = watermark + 1;
  }
}

}  // namespace leveldb
