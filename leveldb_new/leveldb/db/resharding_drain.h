#ifndef STORAGE_LEVELDB_DB_RESHARDING_DRAIN_H_
#define STORAGE_LEVELDB_DB_RESHARDING_DRAIN_H_

#include <cstdint>

namespace leveldb {

// Does not wait on ordered_edit_inflight_: that counts Apply ACK only.
// Iterator pins (scheme A remote_version) can outlive ACK for a long Scan;
// rearrange must not block on them.
inline bool ReshardingWatermarkCaughtUp(uint64_t min_acked,
                                        uint64_t target_edit_id,
                                        int follower_count, bool bg_ok,
                                        bool shutting_down) {
  if (!bg_ok || shutting_down || follower_count <= 0) {
    return true;
  }
  return min_acked >= target_edit_id;
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_RESHARDING_DRAIN_H_
