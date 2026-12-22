#ifndef STORAGE_LEVELDB_DB_CLUSTER_JOIN_H_
#define STORAGE_LEVELDB_DB_CLUSTER_JOIN_H_

#include <cstdint>
#include <map>
#include <mutex>
#include <random>

#include "leveldb/status.h"

namespace leveldb {

inline constexpr int kJoinRecovered = 1;
inline constexpr int kJoinPeersBound = 2;

struct JoinId {
  int role = 0;
  int node_id = 0;
  uint64_t boot_epoch = 0;
  int phase = 0;
};

struct ProcessIdentity {
  uint32_t physical_node_id = 0;
  uint64_t boot_inc = 0;

  bool operator==(const ProcessIdentity& other) const {
    return physical_node_id == other.physical_node_id &&
           boot_inc == other.boot_inc;
  }
};

inline uint64_t ProcessBootInc() {
  static const uint64_t epoch = [] {
    std::random_device random;
    uint64_t inc;
    do {
      inc = (static_cast<uint64_t>(random()) << 32) | random();
    } while (inc == 0);
    return inc;
  }();
  return epoch;
}

class JoinRoster {
 public:
  void Register(const JoinId& id) {
    std::lock_guard<std::mutex> g(mu_);
    Key key{id.role, id.node_id, id.phase};
    members_[key] = id.boot_epoch;
  }

  size_t Count(int role, int phase) const {
    std::lock_guard<std::mutex> g(mu_);
    size_t n = 0;
    for (const auto& item : members_) {
      if (item.first.role == role && item.first.phase == phase) {
        ++n;
      }
    }
    return n;
  }

  bool HasAll(int role, int phase, size_t expected) const {
    return Count(role, phase) >= expected;
  }

  bool Contains(int role, int node_id, int phase) const {
    std::lock_guard<std::mutex> g(mu_);
    return members_.find(Key{role, node_id, phase}) != members_.end();
  }

 private:
  struct Key {
    int role;
    int node_id;
    int phase;
    bool operator<(const Key& o) const {
      if (role != o.role) {
        return role < o.role;
      }
      if (node_id != o.node_id) {
        return node_id < o.node_id;
      }
      return phase < o.phase;
    }
  };

  mutable std::mutex mu_;
  std::map<Key, uint64_t> members_;
};

template <typename T>
T* ReleaseOpenObjectIfError(const Status& s, T* obj) {
  if (!s.ok()) {
    delete obj;
    return nullptr;
  }
  return obj;
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_CLUSTER_JOIN_H_
