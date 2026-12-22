#ifndef STORAGE_LEVELDB_DB_MEM_REPLICA_GC_H_
#define STORAGE_LEVELDB_DB_MEM_REPLICA_GC_H_

#include <cstddef>
#include <cstdint>
#include <map>
#include <unordered_set>
#include <utility>

namespace leveldb {

// Each source and slot has its own buffer. A durable AddL0 retires the exact
// MemTable generation, including flights that arrive after retirement.
template <typename Payload>
class ReplicatedMemGroups {
 public:
  Payload* GroupForAppend(uint64_t config_epoch, uint64_t mem_seq,
                          uint64_t batch_id, bool* duplicate = nullptr) {
    if (duplicate != nullptr) *duplicate = false;
    if (config_epoch == 0 || mem_seq == 0 || batch_id == 0) return nullptr;
    const auto retired = retired_by_epoch_.find(config_epoch);
    if (retired != retired_by_epoch_.end() && retired->second.count(mem_seq)) {
      return nullptr;
    }
    auto& group = pending_[{config_epoch, mem_seq}];
    if (!group.batch_ids.insert(batch_id).second) {
      if (duplicate != nullptr) *duplicate = true;
      return nullptr;
    }
    return &group.payload;
  }

  void Retire(uint64_t config_epoch, uint64_t mem_seq) {
    if (config_epoch == 0 || mem_seq == 0) return;
    retired_by_epoch_[config_epoch].insert(mem_seq);
    pending_.erase({config_epoch, mem_seq});
  }

  size_t size() const { return pending_.size(); }

  template <typename Fn>
  void ForEachPending(Fn&& fn) const {
    for (const auto& [key, group] : pending_) {
      fn(key.first, key.second, group.payload);
    }
  }

 private:
  struct Group {
    Payload payload;
    std::unordered_set<uint64_t> batch_ids;
  };
  std::map<std::pair<uint64_t, uint64_t>, Group> pending_;
  std::map<uint64_t, std::unordered_set<uint64_t>> retired_by_epoch_;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_MEM_REPLICA_GC_H_
