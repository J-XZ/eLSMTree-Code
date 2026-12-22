#ifndef STORAGE_LEVELDB_DB_RPC_OBJECT_REGISTRY_H_
#define STORAGE_LEVELDB_DB_RPC_OBJECT_REGISTRY_H_

#include <chrono>
#include <deque>
#include <map>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>
#include <vector>

namespace leveldb {

enum class RpcObjectKind : uint8_t {
  kVersion = 1,
  kIterator = 2,
  kCopySync = 3,
  kSnapshot = 4,
  kReplicaVersion = 5,
};

struct RpcObjectHandle {
  uint64_t epoch = 0;
  uint64_t id = 0;
  uint64_t generation = 0;

  bool empty() const { return id == 0; }

  bool operator==(const RpcObjectHandle& o) const {
    return epoch == o.epoch && id == o.id && generation == o.generation;
  }
};

struct RpcObjectHandleHash {
  size_t operator()(const RpcObjectHandle& h) const noexcept {
    uint64_t x = h.epoch;
    x ^= h.id + 0x9e3779b97f4a7c15ULL + (x << 6) + (x >> 2);
    x ^= h.generation + 0x9e3779b97f4a7c15ULL + (x << 6) + (x >> 2);
    return static_cast<size_t>(x);
  }
};

class SessionLeases {
 public:
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;

  bool Open(uint64_t id, uint64_t ms, Time now) {
    if (!id || !ms || ms > 3600000 ||
        std::find(revoked_.begin(), revoked_.end(), id) != revoked_.end())
      return false;
    const auto ttl = std::chrono::milliseconds(ms);
    return live_.emplace(id, Lease{ttl, now + ttl}).second;
  }

  bool Active(uint64_t id, Time now) const {
    auto it = live_.find(id);
    return it != live_.end() && it->second.until > now;
  }

  bool Renew(uint64_t id, Time now) {
    if (!Active(id, now)) return false;
    auto& lease = live_.at(id);
    lease.until = now + lease.ttl;
    return true;
  }

  bool Close(uint64_t id) {
    if (!live_.erase(id)) return false;
    revoked_.push_back(id);
    if (revoked_.size() > 4096) revoked_.pop_front();
    return true;
  }

  Time Sweep(Time now, std::vector<uint64_t>* expired) {
    auto next = Time::max();
    for (const auto& [id, lease] : live_) {
      if (lease.until <= now)
        expired->push_back(id);
      else
        next = std::min(next, lease.until);
    }
    for (auto id : *expired) Close(id);
    return next;
  }

 private:
  struct Lease {
    std::chrono::milliseconds ttl;
    Time until;
  };
  std::map<uint64_t, Lease> live_;
  std::deque<uint64_t> revoked_;
};

class RpcObjectRegistry {
 public:
  explicit RpcObjectRegistry(uint64_t epoch) : epoch_(epoch) {
    slots_.emplace_back();
  }

  uint64_t epoch() const { return epoch_; }

  RpcObjectHandle Register(void* ptr, RpcObjectKind kind,
                           uint64_t session = 0) {
    std::lock_guard<std::mutex> g(mu_);
    uint64_t id;
    uint64_t generation;
    if (!free_.empty()) {
      id = free_.back();
      free_.pop_back();
      Slot& slot = slots_[id];
      generation = slot.generation;
      slot.ptr = ptr;
      slot.kind = kind;
      slot.session = session;
    } else {
      id = slots_.size();
      generation = 1;
      slots_.push_back(Slot{ptr, generation, kind, session});
    }
    return RpcObjectHandle{epoch_, id, generation};
  }

  void* Lookup(const RpcObjectHandle& handle, RpcObjectKind kind) const {
    std::lock_guard<std::mutex> g(mu_);
    return LivePtr(handle, kind);
  }

  void* Take(const RpcObjectHandle& handle, RpcObjectKind kind) {
    std::lock_guard<std::mutex> g(mu_);
    return TakeLocked(handle, kind);
  }

  template <typename Predicate>
  void* TakeIf(const RpcObjectHandle& handle, RpcObjectKind kind,
               Predicate&& predicate) {
    std::lock_guard<std::mutex> g(mu_);
    void* ptr = LivePtr(handle, kind);
    if (!ptr || !predicate(ptr)) return nullptr;
    return TakeLocked(handle, kind);
  }

  std::vector<void*> TakeAll(RpcObjectKind kind) { return Drain(kind, 0); }

  std::vector<void*> TakeBySession(uint64_t session, RpcObjectKind kind) {
    if (!session) return {};
    return Drain(kind, session);
  }

 private:
  std::vector<void*> Drain(RpcObjectKind kind, uint64_t session) {
    std::lock_guard<std::mutex> g(mu_);
    std::vector<void*> out;
    for (uint64_t id = 1; id < slots_.size(); ++id) {
      Slot& slot = slots_[id];
      if (slot.ptr == nullptr || slot.kind != kind ||
          (session && session != slot.session)) {
        continue;
      }
      out.push_back(slot.ptr);
      slot.ptr = nullptr;
      slot.generation++;
      free_.push_back(id);
    }
    return out;
  }

 public:
  // Calls fn(ptr) while the registry lock is held. fn must not re-enter
  // this registry. Shared objects such as copy-sync waits must mutate
  // through this path so a concurrent Take cannot free the object mid-use.
  template <typename Fn>
  bool WithLive(const RpcObjectHandle& handle, RpcObjectKind kind, Fn&& fn) {
    std::lock_guard<std::mutex> g(mu_);
    void* ptr = LivePtr(handle, kind);
    if (ptr == nullptr) {
      return false;
    }
    std::forward<Fn>(fn)(ptr);
    return true;
  }

 private:
  struct Slot {
    void* ptr = nullptr;
    uint64_t generation = 0;
    RpcObjectKind kind = RpcObjectKind::kVersion;
    uint64_t session = 0;
  };

  void* LivePtr(const RpcObjectHandle& handle, RpcObjectKind kind) const {
    if (handle.epoch != epoch_ || handle.id == 0 ||
        handle.id >= slots_.size()) {
      return nullptr;
    }
    const Slot& slot = slots_[handle.id];
    if (slot.ptr == nullptr || slot.generation != handle.generation ||
        slot.kind != kind) {
      return nullptr;
    }
    return slot.ptr;
  }

  void* TakeLocked(const RpcObjectHandle& handle, RpcObjectKind kind) {
    void* ptr = LivePtr(handle, kind);
    if (ptr == nullptr) {
      return nullptr;
    }
    Slot& slot = slots_[handle.id];
    slot.ptr = nullptr;
    slot.generation++;
    free_.push_back(handle.id);
    return ptr;
  }

  const uint64_t epoch_;
  mutable std::mutex mu_;
  std::vector<Slot> slots_;
  std::vector<uint64_t> free_;
};

}  // namespace leveldb

#endif
