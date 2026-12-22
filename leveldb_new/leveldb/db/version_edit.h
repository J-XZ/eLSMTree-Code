// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_DB_VERSION_EDIT_H_
#define STORAGE_LEVELDB_DB_VERSION_EDIT_H_

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

#include "db/cluster_join.h"
#include "db/dbformat.h"
#include "db/l0_bloom.h"
#include "db/rpc_object_registry.h"
#include "leveldb/status.h"
#include "xzxz.pb.h"

namespace leveldb {

class VersionSet;

struct VersionGcMeta {
  uint64_t pool_incarnation = 0;
  int32_t slot_id = 0;
  uint64_t vt_seq = 0;
  bool operator==(const VersionGcMeta&) const = default;
};

inline void VersionGcMetaToPb(const VersionGcMeta& src, VersionGcMetaPb* dst) {
  dst->set_pool_incarnation(src.pool_incarnation);
  dst->set_slot_id(src.slot_id);
  dst->set_vt_seq(src.vt_seq);
}

inline VersionGcMeta VersionGcMetaFromPb(const VersionGcMetaPb& src) {
  return {src.pool_incarnation(), src.slot_id(), src.vt_seq()};
}

struct GcVersionBoundary {
  uint64_t gc_vt_seq;
  uint64_t gc_prev_vt_seq;
  uint64_t gc_attempt_id;
};

struct SourceTableKey {
  uint32_t source_node_id = 0;
  uint64_t source_boot_inc = 0;
  uint64_t mem_seq = 0;

  bool operator<(const SourceTableKey& other) const {
    return std::tie(source_node_id, source_boot_inc, mem_seq) <
           std::tie(other.source_node_id, other.source_boot_inc, other.mem_seq);
  }
  bool operator==(const SourceTableKey& other) const {
    return std::tie(source_node_id, source_boot_inc, mem_seq) ==
           std::tie(other.source_node_id, other.source_boot_inc, other.mem_seq);
  }
};

inline bool operator<(const ProcessIdentity& a, const ProcessIdentity& b) {
  return std::tie(a.physical_node_id, a.boot_inc) <
         std::tie(b.physical_node_id, b.boot_inc);
}

enum class SlotAddL0ObligationState : uint8_t {
  kPending = 0,
  kDurable = 1,
  kSuperseded = 2
};

struct SourceTableCompletion {
  SourceTableKey key;
  uint64_t output_file_number = 0;
  uint64_t replica_config_epoch = 0;
  std::map<uint32_t, SlotAddL0ObligationState> slot_obligations;
  bool source_acked = false;
  std::set<ProcessIdentity> required_holders;
  std::set<ProcessIdentity> retired_holders;
};

struct FileMetaData {
  FileMetaData() : allowed_seeks(1 << 30) {}

  int refs{};
  int allowed_seeks;  // Seeks allowed until compaction
  uint64_t number{};
  uint64_t file_size{};  // File size in bytes
  InternalKey smallest;  // Smallest internal key served by table
  InternalKey largest;   // Largest internal key served by table

  uint64_t l0_run_id = 0;
  uint32_t l0_tier = 0;
  uint64_t l0_order_min = 0;
  uint64_t l0_order_max = 0;

  uint64_t EffectiveL0RunId() const {
    return l0_run_id != 0 ? l0_run_id : number;
  }
  uint64_t EffectiveL0OrderMin() const {
    return l0_order_min != 0 ? l0_order_min : number;
  }
  uint64_t EffectiveL0OrderMax() const {
    return l0_order_max != 0 ? l0_order_max : EffectiveL0OrderMin();
  }
  bool HasL0RunMeta() const {
    return (l0_run_id != 0 && l0_run_id != number) || l0_tier != 0 ||
           l0_order_min != 0 || l0_order_max != 0;
  }

  std::shared_ptr<const L0BloomHolder> bloom_for_L0;
};

inline bool FileMetaDataKeysValid(const FileMetaData* f) {
  return f != nullptr && f->smallest.Usable() && f->largest.Usable();
}

inline void RpcObjectHandleToPb(const RpcObjectHandle& src,
                                RpcObjectHandlePb* dst) {
  dst->set_epoch(src.epoch);
  dst->set_id(src.id);
  dst->set_generation(src.generation);
}

inline RpcObjectHandle RpcObjectHandleFromPb(const RpcObjectHandlePb& src) {
  RpcObjectHandle dst;
  dst.epoch = src.epoch();
  dst.id = src.id();
  dst.generation = src.generation();
  return dst;
}

void FileMetaDataToPb(const FileMetaData& src, FileMetaDataPb* dst,
                      bool include_l0_bloom = false,
                      size_t* bloom_wire_budget = nullptr);

void FileMetaDataFromPb(
    const FileMetaDataPb& src, FileMetaData* dst,
    const Comparator* user_cmp = BytewiseComparator(),
    const L0BloomHolder::SourceBloomResolver& resolver = nullptr);

class VersionEdit {
 public:
  VersionEdit(VersionEdit&&) = default;
  VersionEdit() { Clear(); }
  ~VersionEdit() = default;

  void Clear();

  void SetComparatorName(const Slice& name) {
    has_comparator_ = true;
    comparator_ = name.ToString();
  }
  void SetLogNumber(uint64_t num) {
    has_log_number_ = true;
    log_number_ = num;
  }
  void SetClientLogNumber(uint64_t client, uint64_t number) {
    client_log_numbers_[client] = number;
  }
  void SetNextFile(uint64_t num) {
    has_next_file_number_ = true;
    next_file_number_ = num;
  }
  void SetLastSequence(SequenceNumber seq) {
    has_last_sequence_ = true;
    last_sequence_ = seq;
  }

  void SetReplicaWatermark(uint64_t epoch, uint64_t edit_id) {
    replica_epoch_ = epoch;
    replica_watermark_ = edit_id;
  }

  void SetGcVersionBoundary(GcVersionBoundary boundary) {
    gc_boundary_ = boundary;
  }
  const std::optional<GcVersionBoundary>& GetGcVersionBoundary() const {
    return gc_boundary_;
  }

  void SetSourceTableCompletion(SourceTableCompletion completion) {
    const auto key = completion.key;
    source_table_completions_.insert_or_assign(key, std::move(completion));
  }
  void PruneSourceTableCompletion(const SourceTableKey& key) {
    pruned_source_table_completions_.insert(key);
  }
  const std::map<SourceTableKey, SourceTableCompletion>&
  SourceTableCompletions() const {
    return source_table_completions_;
  }
  const std::set<SourceTableKey>& PrunedSourceTableCompletions() const {
    return pruned_source_table_completions_;
  }

  // Add the specified file at the specified number.
  // REQUIRES: This version has not been saved (see VersionSet::SaveTo)
  // REQUIRES: "smallest" and "largest" are smallest and largest keys in file
  void AddFile(int level, uint64_t file, uint64_t file_size,
               const InternalKey& smallest, const InternalKey& largest) {
    FileMetaData f;
    f.number = file;
    f.file_size = file_size;
    f.smallest = smallest;
    f.largest = largest;
    new_files_.push_back(std::make_pair(level, f));
  }

  void AddFile(int level, const FileMetaData& meta) {
    new_files_.emplace_back(level, meta);
  }

  // Delete the specified "file" from the specified "level".
  void RemoveFile(int level, uint64_t file) {
    deleted_files_.insert(std::make_pair(level, file));
  }

  void EncodeTo(std::string* dst) const;
  Status DecodeFrom(const Slice& src);

  std::string DebugString() const;

 private:
  friend class VersionSet;

  using DeletedFileSet = std::set<std::pair<int, uint64_t>>;

  std::string comparator_{};
  uint64_t log_number_{};
  std::map<uint64_t, uint64_t> client_log_numbers_;
  uint64_t next_file_number_{};
  SequenceNumber last_sequence_{};
  bool has_comparator_{};
  bool has_log_number_{};
  bool has_next_file_number_{};
  bool has_last_sequence_{};
  uint64_t replica_epoch_ = 0;
  uint64_t replica_watermark_ = 0;
  std::optional<GcVersionBoundary> gc_boundary_;
  std::map<SourceTableKey, SourceTableCompletion> source_table_completions_;
  std::set<SourceTableKey> pruned_source_table_completions_;

 public:
  using Attempt = std::pair<uint64_t, uint64_t>;
  uint64_t manifest_edit_id_ = 0;
  uint64_t next_l0_order_ = 0;
  std::map<uint32_t, uint64_t> owner_max_installed_sequences_;
  std::set<Attempt> installed_compaction_attempts_;
  std::set<Attempt> pruned_compaction_attempts_;
  DeletedFileSet deleted_files_{};
  std::vector<std::pair<int, FileMetaData>> new_files_{};
  RpcObjectHandle remote_version{};
  VersionGcMeta gc_meta{};
  bool empty = false;
};

struct VersionEditLight {
  std::set<std::pair<int, uint64_t>> deleted_files_;
  std::vector<std::pair<int, FileMetaData>> new_files_;
  RpcObjectHandle remote_version{};
  VersionGcMeta gc_meta{};
};

void VersionEditLightToPb(const VersionEditLight& src, VersionEditLightPb* dst,
                          bool include_l0_bloom = false,
                          size_t* bloom_wire_budget = nullptr);

void VersionEditLightFromPb(
    const VersionEditLightPb& src, VersionEditLight* dst,
    const Comparator* user_cmp = BytewiseComparator(),
    const L0BloomHolder::SourceBloomResolver& resolver = nullptr);

// P1-04 ordered version edit: {epoch, edit_id, prev_edit_id, payload}
struct OrderedVersionEdit {
  uint64_t epoch = 0;
  uint64_t edit_id = 0;
  uint64_t prev_edit_id = 0;
  VersionEditLight payload{};
};

inline void OrderedVersionEditToPb(const OrderedVersionEdit& src,
                                   OrderedVersionEditPb* dst,
                                   bool include_l0_bloom = false) {
  dst->set_epoch(src.epoch);
  dst->set_edit_id(src.edit_id);
  dst->set_prev_edit_id(src.prev_edit_id);
  VersionEditLightToPb(src.payload, dst->mutable_payload(), include_l0_bloom);
}

inline void OrderedVersionEditFromPb(
    const OrderedVersionEditPb& src, OrderedVersionEdit* dst,
    const Comparator* user_cmp = BytewiseComparator(),
    const L0BloomHolder::SourceBloomResolver& resolver = nullptr) {
  dst->epoch = src.epoch();
  dst->edit_id = src.edit_id();
  dst->prev_edit_id = src.prev_edit_id();
  VersionEditLightFromPb(src.payload(), &dst->payload, user_cmp, resolver);
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_VERSION_EDIT_H_
