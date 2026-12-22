#ifndef STORAGE_LEVELDB_DB_REPLICA_MEM_RECOVERY_H_
#define STORAGE_LEVELDB_DB_REPLICA_MEM_RECOVERY_H_

#include <algorithm>
#include <cstdint>
#include <memory>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include "db/memtable.h"
#include "db/version_edit.h"
#include "db/write_batch_internal.h"
#include "util/coding.h"

namespace leveldb {

class ReplicaMemHarvestMerger {
 public:
  using GroupKey = std::tuple<uint32_t, uint64_t, uint64_t, uint64_t>;
  struct Binding {
    uint64_t writer_generation = 0;
    uint64_t wal_file_number = 0;
    bool operator==(const Binding&) const = default;
  };
  struct Batch {
    std::string payload;
    std::set<std::pair<uint32_t, int>> locations;
  };
  using Batches = std::map<uint64_t, Batch>;

  Status Ingest(const GroupKey& key, uint32_t holder, int slot, Slice frames,
                uint32_t expected_frames, Binding binding) {
    auto [meta, inserted] = bindings_.try_emplace(key, binding);
    if (!inserted && meta->second != binding) {
      return Status::Corruption("conflicting replica table bindings");
    }
    uint32_t count = 0;
    while (!frames.empty()) {
      if (frames.size() < 12)
        return Status::Corruption("replica flight header");
      const uint64_t id = DecodeFixed64(frames.data());
      const uint32_t len = DecodeFixed32(frames.data() + 8);
      frames.remove_prefix(12);
      if (id == 0 || len > frames.size()) {
        return Status::Corruption("replica flight length or batch id");
      }
      const Slice payload(frames.data(), len);
      auto& batches = groups_[key];
      auto it = batches.find(id);
      if (it == batches.end()) {
        const Status s = WriteBatchInternal::ValidateConcatenated(payload);
        if (!s.ok()) return s;
        it = batches.emplace(id, Batch{payload.ToString(), {}}).first;
      } else if (Slice(it->second.payload) != payload) {
        return Status::Corruption("conflicting copies of replica flight");
      }
      if (!it->second.locations.emplace(holder, slot).second) {
        return Status::Corruption("duplicate replica flight at holder");
      }
      frames.remove_prefix(len);
      ++count;
    }
    if (count == 0 || count != expected_frames) {
      return Status::Corruption("replica flight count mismatch");
    }
    return Status::OK();
  }

  uint64_t ContiguousPrefixEnd(const GroupKey& key) const {
    const auto group = groups_.find(key);
    if (group == groups_.end()) return 0;
    uint64_t last = 0;
    for (const auto& [id, batch] : group->second) {
      if (id != last + 1) break;
      last = id;
    }
    return last;
  }

  static bool IsCompleted(
      const GroupKey& key,
      const std::map<SourceTableKey, SourceTableCompletion>& completed) {
    const auto [source, epoch, mem_seq, boot] = key;
    return completed.contains({source, boot, mem_seq});
  }

  Status ReplayPrefix(const GroupKey& key, MemTable* mem,
                      uint64_t* max_sequence) const {
    const uint64_t last = ContiguousPrefixEnd(key);
    if (last == 0) return Status::OK();
    for (const auto& [id, batch] : groups_.at(key)) {
      if (id > last) break;
      const Status status =
          WriteBatchInternal::InsertConcatenated(batch.payload, mem);
      if (!status.ok()) return status;
    }
    std::unique_ptr<Iterator> iter(mem->NewIterator());
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      ParsedInternalKey entry;
      if (!ParseInternalKey(iter->key(), &entry)) {
        return Status::Corruption("invalid recovered internal key");
      }
      *max_sequence = std::max(*max_sequence, entry.sequence);
    }
    return iter->status();
  }

  std::vector<GroupKey> RecoveryOrder() const {
    std::vector<GroupKey> order;
    order.reserve(groups_.size());
    for (const auto& [key, batches] : groups_) order.push_back(key);
    const auto rank = [&](const GroupKey& key) {
      const auto& [source, epoch, seq, boot] = key;
      return std::tuple{TableBinding(key).writer_generation, source, boot, seq,
                        epoch};
    };
    std::sort(order.begin(), order.end(),
              [&](const auto& a, const auto& b) { return rank(a) < rank(b); });
    return order;
  }

  const Binding& TableBinding(const GroupKey& key) const {
    return bindings_.at(key);
  }

  void RecordMissingHolder(const GroupKey& key, uint32_t holder, int slot) {
    missing_[key].emplace(holder, slot);
  }

  void RecordRestoredHolder(const GroupKey& key, uint32_t missing_holder,
                            int slot, uint32_t holder) {
    auto it = groups_.find(key);
    if (it == groups_.end()) return;
    for (auto& [id, batch] : it->second) batch.locations.emplace(holder, slot);
    missing_[key].erase({missing_holder, slot});
  }

  bool HasBatchGap(const GroupKey& key, uint64_t first, uint64_t last) const {
    auto group = groups_.find(key);
    if (first == 0 || last < first || group == groups_.end()) return true;
    auto it = group->second.lower_bound(first);
    for (uint64_t id = first;; ++id, ++it) {
      if (it == group->second.end() || it->first != id) return true;
      if (id == last) return false;
    }
  }

  bool CanAdvanceWatermark(const GroupKey& key, uint64_t first,
                           uint64_t last) const {
    auto missing = missing_.find(key);
    return (missing == missing_.end() || missing->second.empty()) &&
           !HasBatchGap(key, first, last);
  }

  size_t DistinctHolders(const GroupKey& key) const {
    const auto group = groups_.find(key);
    if (group == groups_.end()) return 0;
    std::map<uint32_t, size_t> covered;
    for (const auto& [id, batch] : group->second) {
      std::set<uint32_t> holders;
      for (const auto& [holder, slot] : batch.locations) holders.insert(holder);
      for (uint32_t holder : holders) ++covered[holder];
    }
    size_t complete = 0;
    for (const auto& [holder, count] : covered) {
      if (count == group->second.size()) ++complete;
    }
    return complete;
  }

  bool IsRedundancyRestored(const GroupKey& key, size_t target_copies) const {
    const auto missing = missing_.find(key);
    return (missing == missing_.end() || missing->second.empty()) &&
           DistinctHolders(key) >= target_copies;
  }

  const std::map<GroupKey, Batches>& groups() const { return groups_; }

 private:
  std::map<GroupKey, Batches> groups_;
  std::map<GroupKey, Binding> bindings_;
  std::map<GroupKey, std::set<std::pair<uint32_t, int>>> missing_;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_REPLICA_MEM_RECOVERY_H_
