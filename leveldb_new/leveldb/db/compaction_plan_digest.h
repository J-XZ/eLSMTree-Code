// P1-01 module 7 (S5): compaction plan digest for shadow-planner
// equivalence checking. Job-level metadata only: input files, subcompaction
// boundaries in split order, reusable block ids, and the subtask count.
// Deliberately excludes output file numbers and VersionEdit hashes -- the
// shadow never writes tables, so those would differ by construction.
//
// All helpers are inline; no .cc is needed (stability comes from fixed field
// order and hex encoding, not from a hash).
#ifndef STORAGE_LEVELDB_DB_COMPACTION_PLAN_DIGEST_H_
#define STORAGE_LEVELDB_DB_COMPACTION_PLAN_DIGEST_H_

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

namespace leveldb {

struct CompactionPlanDigest {
  std::vector<uint64_t> input_files;            // sorted, deduped
  std::vector<std::string> ordered_boundaries;  // subcompaction
                                                // max_internal_key_not_include,
                                                // in split order
  std::vector<uint64_t> reuse_block_ids;        // sorted block ids
  uint32_t subtask_count = 0;
};

inline void SortDedup(std::vector<uint64_t>* v) {
  std::sort(v->begin(), v->end());
  v->erase(std::unique(v->begin(), v->end()), v->end());
}

// Stable textual encoding: fixed field order, hex-encoded boundaries
// (internal keys contain arbitrary bytes -- raw emission would corrupt
// line-based logs), hex ids.
inline void AppendHexByte(std::string* out, uint8_t byte) {
  static const char* kHex = "0123456789abcdef";
  out->push_back(kHex[byte >> 4]);
  out->push_back(kHex[byte & 0x0f]);
}

inline std::string EncodePlanDigest(const CompactionPlanDigest& d) {
  std::string out;
  out.reserve(32 + 16 * (d.input_files.size() + d.reuse_block_ids.size()) +
              2 * 32 * d.ordered_boundaries.size());
  out += "v1 files=";
  for (uint64_t f : d.input_files) {
    out += std::to_string(f);
    out.push_back(',');
  }
  out += " bounds=";
  for (const std::string& b : d.ordered_boundaries) {
    for (char byte : b) {
      AppendHexByte(&out, static_cast<uint8_t>(byte));
    }
    out.push_back(',');
  }
  out += " reuse=";
  for (uint64_t r : d.reuse_block_ids) {
    out += std::to_string(r);
    out.push_back(',');
  }
  out += " subtasks=";
  out += std::to_string(d.subtask_count);
  return out;
}

inline bool PlanDigestEqual(const CompactionPlanDigest& a,
                            const CompactionPlanDigest& b) {
  return a.input_files == b.input_files &&
         a.ordered_boundaries == b.ordered_boundaries &&
         a.reuse_block_ids == b.reuse_block_ids &&
         a.subtask_count == b.subtask_count;
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_COMPACTION_PLAN_DIGEST_H_
