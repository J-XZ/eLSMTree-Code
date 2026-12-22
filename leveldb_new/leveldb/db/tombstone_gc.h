// Conservative bottom-level tombstone GC for subcompaction workers.
// Boundary user-key groups and reusable data blocks may keep extra versions.

#ifndef STORAGE_LEVELDB_DB_TOMBSTONE_GC_H_
#define STORAGE_LEVELDB_DB_TOMBSTONE_GC_H_

#include "db/dbformat.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "util/coding.h"

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace leveldb {

class DataBlockMeta;

struct CompactionBlockBoundary {
  DataBlockMeta* block;
  Slice key;
  size_t round;
  bool starts_block;
};

struct CompactionBlockSelection {
  std::vector<DataBlockMeta*> reused;
  std::vector<size_t> reuse_positions;
  std::vector<std::vector<DataBlockMeta*>> non_reused;
  std::vector<uint64_t> retired_offsets;
};

CompactionBlockSelection ClassifyCompactionBlocks(
    const std::vector<CompactionBlockBoundary>& boundaries, size_t round_count,
    const Comparator* user_cmp, bool reuse);

struct SubcompactionRange {
  Slice lower;
  Slice upper;
  std::vector<std::string> reuse_gap_starts;
};

Status PlanSubcompactionRanges(
    const std::vector<CompactionBlockBoundary>& boundaries,
    const std::vector<size_t>& reuse_positions, size_t round_count,
    size_t expected_count, size_t wire_limit, const InternalKeyComparator& icmp,
    std::vector<SubcompactionRange>* ranges);

inline bool ValidateReuseGapStarts(const std::vector<std::string>& gaps,
                                   const InternalKeyComparator& icmp) {
  for (size_t i = 0; i < gaps.size(); ++i) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(gaps[i], &parsed) ||
        (i > 0 && icmp.Compare(gaps[i - 1], gaps[i]) >= 0)) {
      return false;
    }
  }
  return true;
}

// Output level is kNumLevels-1; input_level for that compaction is
// kNumLevels-2.
inline constexpr int kBottomOutputInputLevel = config::kNumLevels - 2;

inline __attribute__((always_inline)) bool IsBottomOutputInputLevel(
    int input_level) {
  return input_level == kBottomOutputInputLevel;
}

inline bool UserComparatorIsBytewise(const Comparator* user_cmp) {
  return user_cmp == BytewiseComparator();
}

inline __attribute__((always_inline)) bool UserKeysEqualFast(
    const Comparator* user_cmp, bool bytewise, const Slice& a, const Slice& b) {
  if (bytewise) {
    return a == b;
  }
  return user_cmp->Compare(a, b) == 0;
}

inline __attribute__((always_inline)) int CompareUserKeysFast(
    const Comparator* user_cmp, bool bytewise, const Slice& a, const Slice& b) {
  if (bytewise) {
    return a.compare(b);
  }
  return user_cmp->Compare(a, b);
}

// Bytewise internal-key order without a virtual user-comparator call.
inline __attribute__((always_inline)) int CompareInternalKeyFast(
    const Slice& a, const Slice& b, bool bytewise,
    const InternalKeyComparator& icmp) {
  if (bytewise) {
    const Slice ua(a.data(), a.size() - 8);
    const Slice ub(b.data(), b.size() - 8);
    const int r = ua.compare(ub);
    if (r != 0) {
      return r;
    }
    const uint64_t anum = DecodeFixed64(a.data() + a.size() - 8);
    const uint64_t bnum = DecodeFixed64(b.data() + b.size() - 8);
    if (anum > bnum) {
      return -1;
    }
    if (anum < bnum) {
      return 1;
    }
    return 0;
  }
  return icmp.Compare(a, b);
}

inline bool ShouldFlushAcrossReuseGap(const Slice& key,
                                      const std::vector<std::string>& gaps,
                                      bool bytewise,
                                      const InternalKeyComparator& icmp,
                                      bool block_empty, size_t* gap_idx) {
  const size_t before = *gap_idx;
  while (*gap_idx < gaps.size() &&
         CompareInternalKeyFast(key, gaps[*gap_idx], bytewise, icmp) >= 0) {
    ++*gap_idx;
  }
  return *gap_idx != before && !block_empty;
}

struct SubcompactionBoundState {
  std::string raw_lower_bound;
  std::string raw_upper_bound;
  std::string lower_user_key;
  std::string upper_user_key;
  bool has_lower = false;
  bool has_upper = false;
};

inline Status InitSubcompactionBounds(
    const std::string& min_internal_key_include,
    const std::string& max_internal_key_not_include,
    SubcompactionBoundState* bounds) {
  bounds->raw_lower_bound = min_internal_key_include;
  bounds->raw_upper_bound = max_internal_key_not_include;
  bounds->has_lower = !bounds->raw_lower_bound.empty();
  bounds->has_upper = !bounds->raw_upper_bound.empty();
  bounds->lower_user_key.clear();
  bounds->upper_user_key.clear();
  if (bounds->has_lower) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(bounds->raw_lower_bound, &parsed)) {
      return Status::Corruption("malformed subcompaction lower bound");
    }
    bounds->lower_user_key.assign(parsed.user_key.data(),
                                  parsed.user_key.size());
  }
  if (bounds->has_upper) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(bounds->raw_upper_bound, &parsed)) {
      return Status::Corruption("malformed subcompaction upper bound");
    }
    bounds->upper_user_key.assign(parsed.user_key.data(),
                                  parsed.user_key.size());
  }
  return Status::OK();
}

enum class KeyDecision : uint8_t {
  kKeep = 0,
  kDrop = 1,
  kSkipBelowLower = 2,
  kStopUpper = 3,
};

struct TombstoneGcState {
  bool has_last_user_key = false;
  std::string last_user_key;
  uint64_t last_sequence = UINT64_MAX;
  ValueType last_type = kTypeValue;
  bool last_in_range = false;
  bool current_group_is_lower_boundary = false;
  bool current_group_is_upper_boundary = false;
  bool current_group_is_boundary = false;
  bool current_group_is_below_lower = false;
  bool current_group_is_interior = false;
  bool lower_reached = false;
};

// parsed must come from a successful ParseInternalKey(ikey).
// Does not allocate on the same-user-key fast path.
inline __attribute__((always_inline)) KeyDecision
DecideTombstoneGc(TombstoneGcState* st, const SubcompactionBoundState& bounds,
                  const Slice& ikey, const ParsedInternalKey& parsed,
                  const Comparator* user_cmp, bool bytewise,
                  const InternalKeyComparator& icmp,
                  bool allow_bottom_tombstone_elision, uint64_t min_seq) {
  const bool same_user =
      st->has_last_user_key &&
      UserKeysEqualFast(user_cmp, bytewise, parsed.user_key, st->last_user_key);

  if (!same_user) {
    // Compare bounds once per user-key group.  Only the group containing an
    // internal-key boundary needs a per-version internal-key comparison.
    int upper_user_order = -1;
    if (bounds.has_upper) {
      upper_user_order = CompareUserKeysFast(
          user_cmp, bytewise, parsed.user_key, bounds.upper_user_key);
      if (upper_user_order > 0) {
        return KeyDecision::kStopUpper;
      }
    }
    st->current_group_is_upper_boundary =
        bounds.has_upper && upper_user_order == 0;
    if (st->current_group_is_upper_boundary &&
        CompareInternalKeyFast(ikey, bounds.raw_upper_bound, bytewise, icmp) >=
            0) {
      return KeyDecision::kStopUpper;
    }

    // Once lower is reached, almost every new group is an ordinary interior
    // group.  Return directly so the single-version/YCSB path does not pay for
    // lower-bound state updates or the general boundary state machine.
    if (st->lower_reached && !st->current_group_is_upper_boundary) {
      st->current_group_is_interior = true;
      st->last_user_key.assign(parsed.user_key.data(), parsed.user_key.size());
      st->has_last_user_key = true;
      bool keep = true;
      if (parsed.type == kTypeDeletion && allow_bottom_tombstone_elision &&
          parsed.sequence <= min_seq) {
        keep = false;
      }
      st->last_sequence = parsed.sequence;
      st->last_type = parsed.type;
      st->last_in_range = true;
      return keep ? KeyDecision::kKeep : KeyDecision::kDrop;
    }

    int lower_user_order = 1;
    if (!st->lower_reached && bounds.has_lower) {
      lower_user_order = CompareUserKeysFast(
          user_cmp, bytewise, parsed.user_key, bounds.lower_user_key);
    }
    st->current_group_is_lower_boundary =
        bounds.has_lower && lower_user_order == 0;
    st->current_group_is_below_lower =
        !st->lower_reached && bounds.has_lower && lower_user_order < 0;
    if (!st->lower_reached && lower_user_order > 0) {
      st->lower_reached = true;
    }
    st->current_group_is_boundary = st->current_group_is_lower_boundary ||
                                    st->current_group_is_upper_boundary;
    st->current_group_is_interior =
        !st->current_group_is_boundary && !st->current_group_is_below_lower;
    st->last_user_key.assign(parsed.user_key.data(), parsed.user_key.size());
    st->has_last_user_key = true;
    st->last_in_range = false;
  } else if (st->current_group_is_upper_boundary &&
             CompareInternalKeyFast(ikey, bounds.raw_upper_bound, bytewise,
                                    icmp) >= 0) {
    return KeyDecision::kStopUpper;
  }

  if (st->current_group_is_interior) {
    if (same_user && st->last_in_range &&
        parsed.sequence == st->last_sequence && parsed.type == st->last_type) {
      return KeyDecision::kDrop;
    }
    bool keep = !same_user || st->last_sequence > min_seq;
    if (keep && parsed.type == kTypeDeletion &&
        allow_bottom_tombstone_elision && parsed.sequence <= min_seq) {
      keep = false;
    }
    st->last_sequence = parsed.sequence;
    st->last_type = parsed.type;
    st->last_in_range = true;
    return keep ? KeyDecision::kKeep : KeyDecision::kDrop;
  }

  if (st->current_group_is_below_lower) {
    st->last_sequence = parsed.sequence;
    st->last_type = parsed.type;
    return KeyDecision::kSkipBelowLower;
  }

  bool below_lower = false;
  if (!st->lower_reached && bounds.has_lower) {
    if (st->current_group_is_lower_boundary) {
      below_lower = CompareInternalKeyFast(ikey, bounds.raw_lower_bound,
                                           bytewise, icmp) < 0;
      if (!below_lower) {
        st->lower_reached = true;
      }
    } else {
      below_lower = true;
    }
  }
  if (below_lower) {
    st->last_sequence = parsed.sequence;
    st->last_type = parsed.type;
    return KeyDecision::kSkipBelowLower;
  }

  if (same_user && st->last_in_range && parsed.sequence == st->last_sequence &&
      parsed.type == st->last_type) {
    return KeyDecision::kDrop;
  }

  bool keep = false;
  if (st->current_group_is_boundary) {
    keep = true;
  } else {
    keep = !same_user || st->last_sequence > min_seq;
    if (keep && parsed.type == kTypeDeletion &&
        allow_bottom_tombstone_elision && parsed.sequence <= min_seq) {
      keep = false;
    }
  }

  st->last_sequence = parsed.sequence;
  st->last_type = parsed.type;
  st->last_in_range = true;
  return keep ? KeyDecision::kKeep : KeyDecision::kDrop;
}

struct CompactStats {
  uint64_t keys_seen = 0;
  uint64_t keys_kept = 0;
  uint64_t keys_dropped = 0;
  uint64_t skipped_below_lower = 0;
  bool stopped_at_upper = false;
};

// Compact an already-sorted internal-key stream. Stops without reading keys
// at or past the exclusive upper bound. Does not mutate the bound strings
// passed through InitSubcompactionBounds.
inline Status CompactSortedInternalKeys(
    const std::vector<std::pair<Slice, Slice>>& in_order_kv,
    const SubcompactionBoundState& bounds, int input_level, uint64_t min_seq,
    const InternalKeyComparator& icmp,
    std::vector<std::pair<Slice, Slice>>* out, CompactStats* stats,
    bool allow_tombstone_elision = true) {
  out->clear();
  if (stats != nullptr) {
    *stats = CompactStats{};
  }
  const Comparator* user_cmp = icmp.user_comparator();
  const bool bytewise = UserComparatorIsBytewise(user_cmp);
  const bool allow_bottom_tombstone_elision =
      allow_tombstone_elision && IsBottomOutputInputLevel(input_level);
  TombstoneGcState st;
  st.lower_reached = !bounds.has_lower;

  for (size_t i = 0; i < in_order_kv.size(); ++i) {
    const Slice ikey = in_order_kv[i].first;
    ParsedInternalKey parsed;
    if (!ParseInternalKey(ikey, &parsed)) {
      // This helper models task-level atomicity: a malformed record invalidates
      // the whole candidate output, not just the suffix after the bad key.
      out->clear();
      return Status::Corruption("malformed current internal key");
    }
    if (stats != nullptr) {
      stats->keys_seen++;
    }
    const KeyDecision d =
        DecideTombstoneGc(&st, bounds, ikey, parsed, user_cmp, bytewise, icmp,
                          allow_bottom_tombstone_elision, min_seq);
    if (d == KeyDecision::kStopUpper) {
      if (stats != nullptr) {
        stats->stopped_at_upper = true;
        stats->keys_seen--;
      }
      break;
    }
    if (d == KeyDecision::kKeep) {
      out->push_back(in_order_kv[i]);
      if (stats != nullptr) {
        stats->keys_kept++;
      }
    } else if (d == KeyDecision::kSkipBelowLower) {
      if (stats != nullptr) {
        stats->skipped_below_lower++;
      }
    } else if (stats != nullptr) {
      stats->keys_dropped++;
    }
  }
  return Status::OK();
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_TOMBSTONE_GC_H_
