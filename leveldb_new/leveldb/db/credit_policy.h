#ifndef STORAGE_LEVELDB_DB_CREDIT_POLICY_H_
#define STORAGE_LEVELDB_DB_CREDIT_POLICY_H_

#include <cstdint>
#include <unordered_map>
#include <vector>

namespace leveldb {

struct CreditSnapshot {
  uint32_t node_id = 0;
  uint32_t inflight_jobs = 0;
  uint32_t queued_subtasks = 0;
  uint64_t recv_at_ms = 0;
};

inline bool CreditFresh(const CreditSnapshot& snap, uint64_t now_ms,
                        uint64_t heartbeat_ms, uint64_t max_periods) {
  if (now_ms < snap.recv_at_ms) {
    return false;
  }
  return (now_ms - snap.recv_at_ms) <= max_periods * heartbeat_ms;
}

inline uint32_t DecideYield(
    uint32_t requester_inflight, const std::vector<uint32_t>& participating,
    const std::unordered_map<uint32_t, CreditSnapshot>& snaps,
    uint32_t requester_id, uint64_t now_ms, uint64_t heartbeat_ms,
    uint32_t max_inflight) {
  if (requester_inflight < max_inflight) {
    return 0;
  }
  uint32_t chosen = 0;
  bool have = false;
  for (uint32_t nid : participating) {
    if (nid == requester_id) {
      continue;
    }
    auto it = snaps.find(nid);
    if (it == snaps.end() || it->second.inflight_jobs != 0) {
      continue;
    }
    if (!CreditFresh(it->second, now_ms, heartbeat_ms, 2)) {
      continue;
    }
    if (!have || nid < chosen) {
      chosen = nid;
      have = true;
    }
  }
  return have ? chosen : 0;
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_CREDIT_POLICY_H_
