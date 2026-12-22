#include "db/planner_shard.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <tuple>
#include <unordered_map>

#include "db/dbformat.h"
#include "db/version_edit.h"
#include "distributed_env_util/const_value.h"
#include "util/coding.h"
#include "util/hash.h"

namespace leveldb {
namespace {

// Compares two internal keys encoded with InternalKey::Encode() by byte order.
// This mirrors how the compact_pointer_ path compared
// icmp_.Compare(f->largest.Encode(), compact_pointer_[level]).
int CompareEncoded(const std::string& a, const std::string& b) {
  return a.compare(b);
}

}  // namespace

uint32_t ShardId(int level, const Slice& min_user_key) {
  uint32_t h = Hash(min_user_key.data(), min_user_key.size(),
                    static_cast<uint32_t>(level) + 1u);
  return h % kPlannerShardCount;
}

uint32_t L0IntraShardId(uint64_t anchor_run_id) {
  char encoded[8];
  EncodeFixed64(encoded, anchor_run_id);
  return Hash(encoded, sizeof(encoded), 0x9e3779b9u) % kPlannerShardCount;
}

uint32_t RendezvousOwner(uint32_t shard_id,
                         const std::vector<uint32_t>& node_ids,
                         uint64_t epoch) {
  assert(!node_ids.empty());
  uint32_t best_score = 0;
  uint32_t best_nid = 0;
  bool first = true;
  for (uint32_t nid : node_ids) {
    // pack(shard_id:u32 | nid:u32 | epoch:u64), little endian, 16 bytes.
    char buf[16];
    std::memcpy(buf, &shard_id, sizeof(shard_id));
    std::memcpy(buf + 4, &nid, sizeof(nid));
    std::memcpy(buf + 8, &epoch, sizeof(epoch));
    const uint32_t score = Hash(buf, sizeof(buf), 0x9e3779b9u);
    if (first || score > best_score ||
        (score == best_score && nid < best_nid)) {
      first = false;
      best_score = score;
      best_nid = nid;
    }
  }
  return best_nid;
}

std::vector<uint32_t> ParticipatingOwners(
    const std::vector<uint32_t>& ordered_compute_node_ids,
    uint32_t main_node_id, uint32_t owner_count) {
  std::vector<uint32_t> out;
  if (owner_count <= 1) {
    out.push_back(main_node_id);
    return out;
  }
  const uint32_t take = std::min<uint32_t>(
      owner_count, static_cast<uint32_t>(ordered_compute_node_ids.size()));
  out.assign(ordered_compute_node_ids.begin(),
             ordered_compute_node_ids.begin() + take);
  bool has_main = false;
  for (uint32_t nid : out) {
    if (nid == main_node_id) {
      has_main = true;
      break;
    }
  }
  if (!has_main && !out.empty()) {
    out.back() = main_node_id;
  } else if (!has_main) {
    out.push_back(main_node_id);
  }
  std::sort(out.begin(), out.end());
  out.erase(std::unique(out.begin(), out.end()), out.end());
  return out;
}

bool OwnsShardRendezvous(uint32_t shard_id, uint32_t self_node_id,
                         const std::vector<uint32_t>& participating,
                         uint64_t membership_epoch) {
  if (shard_id >= kPlannerShardCount || participating.empty()) {
    return false;
  }
  return RendezvousOwner(shard_id, participating, membership_epoch) ==
         self_node_id;
}

void EnumerateSeeds(int level, const std::vector<FileMetaData*>& files,
                    const Comparator* user_cmp,
                    std::vector<CompactionSeed>* out) {
  out->clear();
  if (level >= 1) {
    out->reserve(files.size());
    for (FileMetaData* f : files) {
      if (!FileMetaDataKeysValid(f)) {
        continue;
      }
      const Slice uk = f->smallest.user_key();
      const Slice enc = f->largest.Encode();
      CompactionSeed seed;
      seed.level = level;
      seed.shard_id = ShardId(level, uk);
      seed.min_user_key.assign(uk.data(), uk.size());
      seed.largest_encoded.assign(enc.data(), enc.size());
      seed.files = {f};
      out->push_back(std::move(seed));
    }
    return;
  }

  // Sweep the closed user-key spans of whole runs. A run only belongs to
  // one component, even if its individual files leave gaps in the span.
  struct Run {
    uint64_t id;
    uint32_t tier;
    uint64_t order_min;
    uint64_t order_max;
    Slice lo;
    Slice hi;
    std::vector<size_t> indices;
  };
  std::vector<Run> runs;
  std::unordered_map<uint64_t, size_t> by_id;
  for (size_t i = 0; i < files.size(); ++i) {
    const FileMetaData* f = files[i];
    if (!FileMetaDataKeysValid(f)) continue;

    const uint64_t id = f->EffectiveL0RunId();
    const auto [it, inserted] = by_id.emplace(id, runs.size());
    const Slice lo = f->smallest.user_key();
    const Slice hi = f->largest.user_key();
    if (inserted) {
      runs.push_back({id,
                      f->l0_tier,
                      f->EffectiveL0OrderMin(),
                      f->EffectiveL0OrderMax(),
                      lo,
                      hi,
                      {i}});
    } else {
      Run& run = runs[it->second];
      run.tier = std::max(run.tier, f->l0_tier);
      run.order_min = std::min(run.order_min, f->EffectiveL0OrderMin());
      run.order_max = std::max(run.order_max, f->EffectiveL0OrderMax());
      if (user_cmp->Compare(lo, run.lo) < 0) run.lo = lo;
      if (user_cmp->Compare(hi, run.hi) > 0) run.hi = hi;
      run.indices.push_back(i);
    }
  }
  if (runs.empty()) return;

  std::sort(runs.begin(), runs.end(), [&](const Run& a, const Run& b) {
    const int cmp = user_cmp->Compare(a.lo, b.lo);
    return cmp != 0 ? cmp < 0 : a.indices.front() < b.indices.front();
  });

  const bool use_l0_intra = config::L0IntraCompactionEnabled();
  const size_t trigger = config::L0IntraCompactionTrigger();
  const size_t fanin = config::L0IntraCompactionFanin();
  const size_t max_files = config::L0IntraMaxInputFiles();
  auto emit = [&](size_t begin, size_t end, bool intra) {
    CompactionSeed seed;
    seed.is_l0_intra = intra;
    std::vector<size_t> indices;
    for (size_t i = begin; i < end; ++i) {
      const Run& run = runs[i];
      indices.insert(indices.end(), run.indices.begin(), run.indices.end());
      if (intra) {
        seed.output_l0_tier = std::max(seed.output_l0_tier, run.tier + 1);
      }
    }
    std::sort(indices.begin(), indices.end());
    seed.files.reserve(indices.size());
    Slice lo = files[indices.front()]->smallest.user_key();
    Slice largest = files[indices.front()]->largest.Encode();
    for (size_t index : indices) {
      FileMetaData* file = files[index];
      if (user_cmp->Compare(file->smallest.user_key(), lo) < 0) {
        lo = file->smallest.user_key();
      }
      if (file->largest.Encode().compare(largest) > 0) {
        largest = file->largest.Encode();
      }
      seed.files.push_back(file);
    }
    seed.min_user_key = lo.ToString();
    seed.largest_encoded = largest.ToString();
    if (intra) {
      seed.shard_id = L0IntraShardId(runs[begin].id);
      seed.l0_order_min = runs[begin].order_min;
      seed.l0_order_max = runs[end - 1].order_max;
    } else {
      seed.shard_id = ShardId(0, lo);
    }
    out->push_back(std::move(seed));
  };

  auto emit_component = [&](size_t begin, size_t end) {
    if (!use_l0_intra || end - begin < trigger) {
      emit(begin, end, false);
      return;
    }
    std::sort(runs.begin() + begin, runs.begin() + end,
              [](const Run& a, const Run& b) {
                return std::tie(a.order_min, a.id) <
                       std::tie(b.order_min, b.id);
              });
    const size_t half_files = std::max<size_t>(1, max_files / 2);
    const size_t before = out->size();
    for (int pass = 1; pass <= 3 && out->size() == before; ++pass) {
      for (size_t first = begin; first < end;) {
        size_t limit = end;
        if (pass != 3) {
          limit = first + 1;
          while (limit < end && runs[limit].tier == runs[first].tier) ++limit;
        }
        while (limit - first >= 2) {
          size_t count =
              runs[first].indices.size() + runs[first + 1].indices.size();
          if (count > max_files) {
            ++first;
            continue;
          }
          size_t last = first + 2;
          while (last < limit && last - first < fanin &&
                 count + runs[last].indices.size() <= max_files) {
            count += runs[last++].indices.size();
          }
          const bool hit_file_cap =
              count >= max_files ||
              (last < limit && count + runs[last].indices.size() > max_files);
          if (pass != 1 || last - first >= fanin / 2 || count >= half_files ||
              hit_file_cap) {
            emit(first, last, true);
          }
          first = last;
        }
        first = limit;
      }
    }
    if (out->size() == before) {
      emit(begin, end, false);
    }
  };

  size_t begin = 0;
  Slice hi = runs[0].hi;
  for (size_t i = 1; i < runs.size(); ++i) {
    if (user_cmp->Compare(runs[i].lo, hi) > 0) {
      emit_component(begin, i);
      begin = i;
      hi = runs[i].hi;
    } else if (user_cmp->Compare(runs[i].hi, hi) > 0) {
      hi = runs[i].hi;
    }
  }
  emit_component(begin, runs.size());
}

int PickSeedIndexAfterCursor(const std::vector<CompactionSeed>& shard_seeds,
                             const std::string& cursor_encoded) {
  if (shard_seeds.empty()) {
    return -1;
  }
  if (cursor_encoded.empty()) {
    return 0;
  }
  for (size_t i = 0; i < shard_seeds.size(); ++i) {
    if (CompareEncoded(shard_seeds[i].largest_encoded, cursor_encoded) > 0) {
      return static_cast<int>(i);
    }
  }
  // Wrap around to the beginning of the key space.
  return 0;
}

}  // namespace leveldb
