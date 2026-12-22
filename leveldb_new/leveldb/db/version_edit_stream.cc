#include "db/version_edit_stream.h"
#include "db/version_set.h"

namespace leveldb {

void VersionEditStream::SetEpochAndWatermark(
    uint64_t epoch, uint64_t wm, std::vector<OrderedVersionEdit>* dropped) {
  std::lock_guard<std::mutex> l(mu_);
  epoch_ = epoch;
  applied_watermark_ = wm;
  if (dropped != nullptr) {
    dropped->clear();
    dropped->reserve(cache_.size());
    for (auto& kv : cache_) {
      dropped->push_back(std::move(kv.second));
    }
  }
  cache_.clear();
  pending_.clear();
}

void VersionEditStream::InstallStorageSnapshot(VersionSet& versions,
                                               const FileSetAndMeta& snapshot) {
  versions.InstallFailoverFileset(snapshot);
  // Main retires skipped pins using the pre-install watermark in the reply.
  SetEpochAndWatermark(snapshot.authority_epoch, snapshot.latest_edit_id);
}

Status VersionEditStream::InstallComputeSnapshot(VersionSet& versions,
                                                 FileSetAndMeta& snapshot) {
  if (snapshot.authority_epoch <= Epoch() || !snapshot.latest_edit_id ||
      snapshot.fileset.size() != config::kNumLevels)
    return Status::InvalidArgument("invalid compute takeover snapshot");
  std::vector<Version*> old;
  versions.SnapshotVersionsLocked(&old);
  for (auto* version : old) {
    version->remote_version = {};
    version->Unref();
  }
  snapshot.last_sequence =
      std::max(snapshot.last_sequence, versions.LastSequence());
  versions.InstallFailoverFileset(snapshot);
  versions.current()->remote_version = snapshot.remote_version;
  SetEpochAndWatermark(snapshot.authority_epoch, snapshot.latest_edit_id);
  return Status::OK();
}

uint64_t VersionEditStream::AppliedWatermark() const {
  std::lock_guard<std::mutex> l(mu_);
  return applied_watermark_;
}

size_t VersionEditStream::CachedCount() const {
  std::lock_guard<std::mutex> l(mu_);
  return cache_.size();
}

VersionEditStream::Receipt VersionEditStream::OnReceive(
    const OrderedVersionEdit& e, bool defer_only) {
  std::lock_guard<std::mutex> l(mu_);
  Receipt r;
  r.watermark = applied_watermark_;

  // Epoch discipline: the main bumps its epoch on every restart; followers
  // adopt any strictly newer epoch and restart from edit_id 1 (their file
  // state stays valid; only the delta bookkeeping resets). Old epochs are
  // stale noise.
  if (e.epoch < epoch_) {
    r.action = Action::kDuplicate;
    return r;
  }
  if (e.epoch > epoch_) {
    r.dropped_cache.reserve(cache_.size());
    for (auto& kv : cache_) {
      r.dropped_cache.push_back(std::move(kv.second));
    }
    epoch_ = e.epoch;
    applied_watermark_ = 0;
    cache_.clear();
    pending_.clear();
    r.watermark = 0;
  }

  if (e.edit_id <= applied_watermark_) {
    r.action = Action::kDuplicate;
    return r;
  }
  if (pending_.count(e.edit_id) != 0) {
    // A background apply for this id is queued or in flight; retries must
    // not create a second copy.
    r.action = Action::kDuplicate;
    r.accepted_id = e.edit_id;
    return r;
  }
  if (e.edit_id == applied_watermark_ + 1) {
    pending_.insert(e.edit_id);
    r.action = Action::kEnqueue;
    r.accepted_id = e.edit_id;
    return r;
  }
  // Future edit: bounded cache. Overflow is backpressure (reported to the
  // sender via a lagging watermark), never silent unbounded growth.
  if (cache_.size() >= kMaxCache) {
    r.action = Action::kCacheFull;
    return r;
  }
  if (defer_only) {
    pending_.insert(e.edit_id);
    r.action = Action::kDeferOwned;
    r.accepted_id = e.edit_id;
    return r;
  }
  cache_[e.edit_id] = e;
  r.action = Action::kCached;
  // Cached counts as owned: the id will drain in order once its
  // predecessors arrive, and the sender guarantees delivery of every id,
  // so reporting ownership avoids pointless repair passes when messages
  // from concurrent broadcasts arrive reordered.
  r.accepted_id = e.edit_id;
  return r;
}

VersionEditStream::Gate VersionEditStream::BeforeApply(uint64_t edit_id) {
  std::lock_guard<std::mutex> l(mu_);
  if (edit_id <= applied_watermark_) {
    pending_.erase(edit_id);
    return Gate::kStale;
  }
  if (edit_id == applied_watermark_ + 1) {
    return Gate::kApply;
  }
  // Another background worker owns an earlier id; retry later.
  return Gate::kDefer;
}

Status VersionEditStream::AfterApplied(
    uint64_t edit_id, std::vector<OrderedVersionEdit>* drained) {
  std::vector<OrderedVersionEdit> out;
  {
    std::lock_guard<std::mutex> l(mu_);
    if (edit_id != applied_watermark_ + 1 || pending_.count(edit_id) == 0) {
      return Status::Corruption("watermark advance out of order");
    }
    applied_watermark_ = edit_id;
    pending_.erase(edit_id);
    if (!cache_.empty() && cache_.begin()->first == applied_watermark_ + 1) {
      auto it = cache_.begin();
      OrderedVersionEdit ce = std::move(it->second);
      cache_.erase(it);
      pending_.insert(ce.edit_id);
      out.push_back(std::move(ce));
    }
  }
  if (drained != nullptr) *drained = std::move(out);
  return Status::OK();
}

void VersionEditStream::OnApplyFailed(uint64_t edit_id) {
  std::lock_guard<std::mutex> l(mu_);
  pending_.erase(edit_id);
}

}  // namespace leveldb
