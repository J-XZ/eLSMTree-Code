// P1-01 module 8 (S1): cluster membership view shared by every manager.
//
// Pure functions + a small value type. No DBImpl / VersionSet / network.
#ifndef STORAGE_LEVELDB_DB_MEMBERSHIP_H_
#define STORAGE_LEVELDB_DB_MEMBERSHIP_H_

#include <cstdint>
#include <string>
#include <vector>

#include "leveldb/status.h"

namespace leveldb {

struct ClusterMembership {
  uint64_t membership_epoch = 0;
  uint32_t main_node_id = 0;
  std::vector<uint32_t> ordered_compute_node_ids;
  std::string capability_digest;

  bool operator==(const ClusterMembership& o) const;
  bool operator!=(const ClusterMembership& o) const { return !(*this == o); }
};

std::string ComputeCapabilityDigest(
    const std::vector<uint32_t>& ordered_compute_node_ids,
    uint32_t main_node_id, uint32_t shard_count, uint32_t owner_count);

// Sort ids, reject empty / duplicates / missing main, fill *out and
// recompute digest so it is self-consistent.
Status BuildMembership(std::vector<uint32_t> compute_node_ids,
                       uint32_t main_node_id, uint32_t owner_count,
                       uint64_t membership_epoch, ClusterMembership* out);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_MEMBERSHIP_H_
