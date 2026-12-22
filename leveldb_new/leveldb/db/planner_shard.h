// P1-01 module 5: planner shard helpers.
//
// Pure functions for planner-shard scheduling: seed enumeration, shard
// mapping, rendezvous owner computation, and cursor rotation. No I/O, no
// VersionSet/DBImpl/ledger interaction. Production ownership is
// OwnsShardRendezvous over ParticipatingOwners.
#ifndef STORAGE_LEVELDB_DB_PLANNER_SHARD_H_
#define STORAGE_LEVELDB_DB_PLANNER_SHARD_H_

#include <cstdint>
#include <string>
#include <vector>

#include "leveldb/slice.h"

namespace leveldb {

class Comparator;
struct FileMetaData;

// Fixed virtual shard count: scheduling metadata only, never changes SST
// layout or subcompaction boundaries.
inline constexpr uint32_t kPlannerShardCount = 64;
// Sentinel meaning "no shard": CompactRange-built Compactions keep this value
// so SetupOtherInputs never advances a shard cursor for them.
inline constexpr uint32_t kInvalidPlannerShard = 64;  // == kPlannerShardCount

struct CompactionSeed {
  int level = 0;
  uint32_t shard_id = 0;
  std::string min_user_key;     // shard mapping input
  std::string largest_encoded;  // InternalKey::Encode(), cursor comparison
  std::vector<FileMetaData*> files;
  bool is_l0_intra = false;
  uint32_t output_l0_tier = 0;
  uint64_t l0_order_min = 0;
  uint64_t l0_order_max = 0;
};

uint32_t ShardId(int level, const Slice& min_user_key);
uint32_t L0IntraShardId(uint64_t anchor_run_id);

// Scans node_ids in caller-provided order, but the hash consumes only
// (shard_id, nid, epoch) -- never the index. Same set in any order yields the
// same owner. Ties take the smaller nid.
uint32_t RendezvousOwner(uint32_t shard_id,
                         const std::vector<uint32_t>& node_ids, uint64_t epoch);

std::vector<uint32_t> ParticipatingOwners(
    const std::vector<uint32_t>& ordered_compute_node_ids,
    uint32_t main_node_id, uint32_t owner_count);

bool OwnsShardRendezvous(uint32_t shard_id, uint32_t self_node_id,
                         const std::vector<uint32_t>& participating,
                         uint64_t membership_epoch);

// files is the level's Version::files_[level] (L1+ sorted by smallest; L0 may
// overlap). Appends one seed per L1+ file. Each L0 overlap component yields
// a normal L0 -> L1 seed or a set of disjoint batches for intra-L0 compaction.
void EnumerateSeeds(int level, const std::vector<FileMetaData*>& files,
                    const Comparator* user_cmp,
                    std::vector<CompactionSeed>* out);

// shard_seeds must already be ordered by largest_encoded byte order (the
// caller sorts after grouping). Finds the smallest i with
// shard_seeds[i].largest_encoded > cursor_encoded (same std::string dictionary
// comparison the compact_pointer_ path used). Wraps to index 0 when none
// matches. Empty input returns -1.
int PickSeedIndexAfterCursor(const std::vector<CompactionSeed>& shard_seeds,
                             const std::string& cursor_encoded);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_PLANNER_SHARD_H_
