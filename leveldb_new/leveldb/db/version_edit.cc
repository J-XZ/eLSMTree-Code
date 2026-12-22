// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_edit.h"

#include <algorithm>
#include <atomic>

#include "distributed_env_util/const_value.h"
#include "util/coding.h"

namespace leveldb {

void FileMetaDataToPb(const FileMetaData& src, FileMetaDataPb* dst,
                      bool include_l0_bloom, size_t* bloom_wire_budget) {
  dst->set_number(src.number);
  dst->set_file_size(src.file_size);
  dst->set_smallest(src.smallest.Encode().ToString());
  dst->set_largest(src.largest.Encode().ToString());
  dst->set_l0_run_id(src.l0_run_id);
  dst->set_l0_tier(src.l0_tier);
  dst->set_l0_order_min(src.l0_order_min);
  dst->set_l0_order_max(src.l0_order_max);
  dst->clear_l0_bloom();

  if (!include_l0_bloom) return;
  auto holder =
      std::atomic_load_explicit(&src.bloom_for_L0, std::memory_order_acquire);
  constexpr size_t kBloomFramingBytes = 16;
  const size_t available =
      bloom_wire_budget ? *bloom_wire_budget : kMaxWireL0BloomBytesPerEdit;
  if (!holder || available <= kBloomFramingBytes) return;
  size_t remaining = available - kBloomFramingBytes;
  if (!holder->ToPb(dst->mutable_l0_bloom(), &remaining)) {
    dst->clear_l0_bloom();
    return;
  }
  if (bloom_wire_budget) *bloom_wire_budget = remaining;
}

void FileMetaDataFromPb(const FileMetaDataPb& src, FileMetaData* dst,
                        const Comparator* user_cmp,
                        const L0BloomHolder::SourceBloomResolver& resolver) {
  dst->number = src.number();
  dst->file_size = src.file_size();
  dst->smallest.DecodeFrom(src.smallest());
  dst->largest.DecodeFrom(src.largest());
  dst->l0_run_id = src.l0_run_id();
  dst->l0_tier = src.l0_tier();
  dst->l0_order_min = src.l0_order_min();
  dst->l0_order_max = src.l0_order_max();
  dst->bloom_for_L0 =
      src.has_l0_bloom()
          ? L0BloomHolder::FromPb(src.l0_bloom(), user_cmp, resolver)
          : nullptr;
}

void VersionEditLightToPb(const VersionEditLight& src, VersionEditLightPb* dst,
                          bool include_l0_bloom, size_t* bloom_wire_budget) {
  dst->Clear();
  if (src.gc_meta != VersionGcMeta{}) {
    VersionGcMetaToPb(src.gc_meta, dst->mutable_gc_meta());
  }
  size_t budget = bloom_wire_budget ? std::min(*bloom_wire_budget,
                                               kMaxWireL0BloomBytesPerEdit)
                                    : kMaxWireL0BloomBytesPerEdit;
  const size_t initial_budget = budget;
  for (const auto& [level, number] : src.deleted_files_) {
    auto* entry = dst->add_deleted_files();
    entry->set_e1(level);
    entry->set_e2(number);
  }
  for (const auto& [level, file] : src.new_files_) {
    auto* entry = dst->add_new_files();
    entry->set_e1(level);
    FileMetaDataToPb(file, entry->mutable_e2(), include_l0_bloom && level == 0,
                     &budget);
  }
  if (bloom_wire_budget) *bloom_wire_budget -= initial_budget - budget;
}

void VersionEditLightFromPb(
    const VersionEditLightPb& src, VersionEditLight* dst,
    const Comparator* user_cmp,
    const L0BloomHolder::SourceBloomResolver& resolver) {
  dst->gc_meta = VersionGcMetaFromPb(src.gc_meta());
  std::vector<std::pair<int, uint64_t>> deleted_files;
  deleted_files.reserve(src.deleted_files_size());
  for (const auto& item : src.deleted_files()) {
    deleted_files.emplace_back(item.e1(), item.e2());
  }
  std::sort(deleted_files.begin(), deleted_files.end());
  dst->deleted_files_.insert(deleted_files.begin(), deleted_files.end());
  dst->new_files_.reserve(src.new_files_size());
  for (const auto& item : src.new_files()) {
    FileMetaData file;
    if (item.e1() == 0) {
      FileMetaDataFromPb(item.e2(), &file, user_cmp, resolver);
    } else {
      FileMetaDataFromPb(item.e2(), &file, user_cmp);
      file.bloom_for_L0.reset();
    }
    dst->new_files_.emplace_back(item.e1(), std::move(file));
  }
}

// Tag numbers for serialized VersionEdit.  These numbers are written to
// disk and should not be changed.
enum Tag {
  kComparator = 1,
  kLogNumber = 2,
  kNextFileNumber = 3,
  kLastSequence = 4,
  kDeletedFile = 6,
  kNewFile = 7,
  // 8 was used for large value refs
  kClientLogNumber = 10,
  kReplicaWatermark = 11,
  kNewFileWithL0Run = 12,
  kGcVersionBoundary = 13,
  kPruneSourceTableCompletion = 15,
  kSourceTableCompletion = 16,
  kManifestEditId = 17,
  kNextL0Order = 18,
  kOwnerSequence = 19,
  kInstalledAttempt = 20,
  kPrunedAttempt = 21
};

static void PutSourceTableKey(std::string* dst, const SourceTableKey& key) {
  PutVarint32(dst, key.source_node_id);
  PutVarint64(dst, key.source_boot_inc);
  PutVarint64(dst, key.mem_seq);
}

static void PutHolders(std::string* dst,
                       const std::set<ProcessIdentity>& holders) {
  PutVarint32(dst, holders.size());
  for (const auto& holder : holders) {
    PutVarint32(dst, holder.physical_node_id);
    PutVarint64(dst, holder.boot_inc);
  }
}

static bool GetManifestVarint(Slice* input, uint32_t* value) {
  const Slice encoded = *input;
  if (!GetVarint32(input, value)) return false;
  const size_t length = encoded.size() - input->size();
  return (length < 5 || static_cast<uint8_t>(encoded[4]) <= 15) &&
         length == static_cast<size_t>(VarintLength(*value));
}

static bool GetManifestVarint(Slice* input, uint64_t* value) {
  const Slice encoded = *input;
  if (!GetVarint64(input, value)) return false;
  const size_t length = encoded.size() - input->size();
  return (length < 10 || static_cast<uint8_t>(encoded[9]) <= 1) &&
         length == static_cast<size_t>(VarintLength(*value));
}

static bool GetSourceTableKey(Slice* input, SourceTableKey* key) {
  return GetManifestVarint(input, &key->source_node_id) &&
         GetManifestVarint(input, &key->source_boot_inc) &&
         key->source_boot_inc != 0 && GetManifestVarint(input, &key->mem_seq);
}

static bool GetHolders(Slice* input, std::set<ProcessIdentity>* holders) {
  uint32_t count;
  if (!GetManifestVarint(input, &count) || count > input->size() / 2) {
    return false;
  }
  for (uint32_t i = 0; i < count; ++i) {
    ProcessIdentity holder;
    if (!GetManifestVarint(input, &holder.physical_node_id) ||
        !GetManifestVarint(input, &holder.boot_inc) || holder.boot_inc == 0 ||
        !holders->insert(holder).second) {
      return false;
    }
  }
  return true;
}

static bool GetSourceTableCompletion(Slice* input,
                                     SourceTableCompletion* completion) {
  uint32_t length;
  if (!GetManifestVarint(input, &length) || length > input->size()) {
    return false;
  }
  Slice payload(input->data(), length);
  uint32_t count;
  if (!GetSourceTableKey(&payload, &completion->key) ||
      !GetManifestVarint(&payload, &completion->output_file_number) ||
      !GetManifestVarint(&payload, &completion->replica_config_epoch) ||
      !GetManifestVarint(&payload, &count) || count > payload.size() / 2) {
    return false;
  }
  for (uint32_t i = 0; i < count; ++i) {
    uint32_t slot;
    uint32_t state;
    if (!GetManifestVarint(&payload, &slot) ||
        !GetManifestVarint(&payload, &state) ||
        state > static_cast<uint32_t>(SlotAddL0ObligationState::kSuperseded) ||
        !completion->slot_obligations
             .emplace(slot, static_cast<SlotAddL0ObligationState>(state))
             .second) {
      return false;
    }
  }
  uint32_t source_acked;
  if (!GetManifestVarint(&payload, &source_acked) || source_acked > 1 ||
      !GetHolders(&payload, &completion->required_holders) ||
      !GetHolders(&payload, &completion->retired_holders) || !payload.empty()) {
    return false;
  }
  completion->source_acked = (source_acked == 1);
  input->remove_prefix(length);
  return true;
}

void VersionEdit::Clear() {
  manifest_edit_id_ = next_l0_order_ = 0;
  owner_max_installed_sequences_.clear();
  installed_compaction_attempts_.clear();
  pruned_compaction_attempts_.clear();
  empty = false;
  remote_version = {};
  comparator_.clear();
  replica_epoch_ = 0;
  replica_watermark_ = 0;
  gc_boundary_.reset();
  gc_meta = {};
  source_table_completions_.clear();
  pruned_source_table_completions_.clear();
  log_number_ = 0;
  client_log_numbers_.clear();
  last_sequence_ = 0;
  next_file_number_ = 0;
  has_comparator_ = false;
  has_log_number_ = false;
  has_next_file_number_ = false;
  has_last_sequence_ = false;
  deleted_files_.clear();
  new_files_.clear();
}

void VersionEdit::EncodeTo(std::string* dst) const {
  if (next_l0_order_ || manifest_edit_id_) {
    PutVarint32(dst, kManifestEditId);
    PutVarint64(dst, manifest_edit_id_);
  }
  if (next_l0_order_) {
    PutVarint32(dst, kNextL0Order);
    PutVarint64(dst, next_l0_order_);
  }
  for (auto [owner, seq] : owner_max_installed_sequences_) {
    PutVarint32(dst, kOwnerSequence);
    PutVarint32(dst, owner);
    PutVarint64(dst, seq);
  }
  auto put_attempts = [&](Tag tag, const auto& attempts) {
    for (auto [job, attempt] : attempts) {
      PutVarint32(dst, tag);
      PutVarint64(dst, job);
      PutVarint64(dst, attempt);
    }
  };
  put_attempts(kInstalledAttempt, installed_compaction_attempts_);
  put_attempts(kPrunedAttempt, pruned_compaction_attempts_);
  if (has_comparator_) {
    PutVarint32(dst, kComparator);
    PutLengthPrefixedSlice(dst, comparator_);
  }
  if (has_log_number_) {
    PutVarint32(dst, kLogNumber);
    PutVarint64(dst, log_number_);
  }
  for (const auto& [client, number] : client_log_numbers_) {
    PutVarint32(dst, kClientLogNumber);
    PutVarint64(dst, client);
    PutVarint64(dst, number);
  }
  if (has_next_file_number_) {
    PutVarint32(dst, kNextFileNumber);
    PutVarint64(dst, next_file_number_);
  }
  if (has_last_sequence_) {
    PutVarint32(dst, kLastSequence);
    PutVarint64(dst, last_sequence_);
  }

  if (replica_epoch_ != 0) {
    PutVarint32(dst, kReplicaWatermark);
    PutVarint64(dst, replica_epoch_);
    PutVarint64(dst, replica_watermark_);
  }

  if (gc_boundary_) {
    PutVarint32(dst, kGcVersionBoundary);
    PutVarint64(dst, gc_boundary_->gc_vt_seq);
    PutVarint64(dst, gc_boundary_->gc_prev_vt_seq);
    PutVarint64(dst, gc_boundary_->gc_attempt_id);
  }

  std::string completion_payload;
  for (const auto& entry : source_table_completions_) {
    const auto& completion = entry.second;
    completion_payload.clear();
    PutSourceTableKey(&completion_payload, completion.key);
    PutVarint64(&completion_payload, completion.output_file_number);
    PutVarint64(&completion_payload, completion.replica_config_epoch);
    PutVarint32(&completion_payload, completion.slot_obligations.size());
    for (const auto& [slot, state] : completion.slot_obligations) {
      PutVarint32(&completion_payload, slot);
      PutVarint32(&completion_payload, static_cast<uint32_t>(state));
    }
    PutVarint32(&completion_payload, completion.source_acked);
    PutHolders(&completion_payload, completion.required_holders);
    PutHolders(&completion_payload, completion.retired_holders);
    PutVarint32(dst, kSourceTableCompletion);
    PutLengthPrefixedSlice(dst, completion_payload);
  }
  for (const auto& key : pruned_source_table_completions_) {
    PutVarint32(dst, kPruneSourceTableCompletion);
    PutSourceTableKey(dst, key);
  }

  for (const auto& deleted_file_kvp : deleted_files_) {
    PutVarint32(dst, kDeletedFile);
    PutVarint32(dst, deleted_file_kvp.first);   // level
    PutVarint64(dst, deleted_file_kvp.second);  // file number
  }

  for (size_t i = 0; i < new_files_.size(); i++) {
    const FileMetaData& f = new_files_[i].second;
    const int level = new_files_[i].first;
    const bool has_run = level == 0 && f.HasL0RunMeta();
    PutVarint32(dst, has_run ? kNewFileWithL0Run : kNewFile);
    PutVarint32(dst, level);
    PutVarint64(dst, f.number);
    PutVarint64(dst, f.file_size);
    PutLengthPrefixedSlice(dst, f.smallest.Encode());
    PutLengthPrefixedSlice(dst, f.largest.Encode());
    if (has_run) {
      PutVarint64(dst, f.l0_run_id);
      PutVarint32(dst, f.l0_tier);
      PutVarint64(dst, f.l0_order_min);
      PutVarint64(dst, f.l0_order_max);
    }
  }
}

static bool GetInternalKey(Slice* input, InternalKey* dst) {
  Slice str;
  if (GetLengthPrefixedSlice(input, &str)) {
    return dst->DecodeFrom(str);
  } else {
    return false;
  }
}

static bool GetLevel(Slice* input, int* level) {
  uint32_t v;
  if (GetVarint32(input, &v) && v < config::kNumLevels) {
    *level = v;
    return true;
  } else {
    return false;
  }
}

Status VersionEdit::DecodeFrom(const Slice& src) {
  Clear();
  Slice input = src;
  const char* msg = nullptr;
  uint32_t tag;

  // Temporary storage for parsing
  int level;
  uint64_t number;
  FileMetaData f;
  Slice str;

  while (msg == nullptr && !input.empty()) {
    if (!GetManifestVarint(&input, &tag)) {
      msg = "invalid tag";
      break;
    }
    switch (tag) {
      case kManifestEditId:
        if (!GetManifestVarint(&input, &manifest_edit_id_))
          msg = "manifest edit id";
        break;
      case kNextL0Order:
        if (!GetManifestVarint(&input, &next_l0_order_) || !next_l0_order_)
          msg = "next L0 order";
        break;
      case kOwnerSequence: {
        uint32_t owner;
        if (!GetManifestVarint(&input, &owner) ||
            !GetManifestVarint(&input, &number) ||
            !owner_max_installed_sequences_.emplace(owner, number).second)
          msg = "owner sequence";
        break;
      }
      case kInstalledAttempt:
      case kPrunedAttempt: {
        uint64_t job;
        auto& attempts = tag == kInstalledAttempt
                             ? installed_compaction_attempts_
                             : pruned_compaction_attempts_;
        if (!GetManifestVarint(&input, &job) ||
            !GetManifestVarint(&input, &number) ||
            !attempts.emplace(job, number).second)
          msg = "compaction attempt";
        break;
      }
      case kComparator:
        if (GetLengthPrefixedSlice(&input, &str)) {
          comparator_ = str.ToString();
          has_comparator_ = true;
        } else {
          msg = "comparator name";
        }
        break;

      case kLogNumber:
        if (GetVarint64(&input, &log_number_)) {
          has_log_number_ = true;
        } else {
          msg = "log number";
        }
        break;

      case kClientLogNumber: {
        uint64_t client;
        if (GetVarint64(&input, &client) && GetVarint64(&input, &number)) {
          SetClientLogNumber(client, number);
        } else {
          msg = "client log number";
        }
        break;
      }

      case kNextFileNumber:
        if (GetVarint64(&input, &next_file_number_)) {
          has_next_file_number_ = true;
        } else {
          msg = "next file number";
        }
        break;

      case kLastSequence:
        if (GetVarint64(&input, &last_sequence_)) {
          has_last_sequence_ = true;
        } else {
          msg = "last sequence number";
        }
        break;

      case kReplicaWatermark:
        if (!GetVarint64(&input, &replica_epoch_) || replica_epoch_ == 0 ||
            !GetVarint64(&input, &replica_watermark_)) {
          msg = "replica watermark";
        }
        break;

      case kGcVersionBoundary: {
        GcVersionBoundary boundary;
        if (GetManifestVarint(&input, &boundary.gc_vt_seq) &&
            GetManifestVarint(&input, &boundary.gc_prev_vt_seq) &&
            GetManifestVarint(&input, &boundary.gc_attempt_id)) {
          SetGcVersionBoundary(boundary);
        } else {
          msg = "GC version boundary";
        }
        break;
      }

      case kSourceTableCompletion: {
        SourceTableCompletion completion;
        if (GetSourceTableCompletion(&input, &completion)) {
          SetSourceTableCompletion(std::move(completion));
        } else {
          msg = "source table completion";
        }
        break;
      }

      case kPruneSourceTableCompletion: {
        SourceTableKey key;
        if (GetSourceTableKey(&input, &key)) {
          PruneSourceTableCompletion(key);
        } else {
          msg = "pruned source table completion";
        }
        break;
      }

      case kDeletedFile:
        if (GetLevel(&input, &level) && GetVarint64(&input, &number)) {
          deleted_files_.insert(std::make_pair(level, number));
        } else {
          msg = "deleted file";
        }
        break;

      case kNewFile:
      case kNewFileWithL0Run:
        f = FileMetaData{};
        if (GetLevel(&input, &level) && GetVarint64(&input, &f.number) &&
            GetVarint64(&input, &f.file_size) &&
            GetInternalKey(&input, &f.smallest) &&
            GetInternalKey(&input, &f.largest) &&
            (tag == kNewFile ||
             (level == 0 && GetVarint64(&input, &f.l0_run_id) &&
              GetVarint32(&input, &f.l0_tier) &&
              GetVarint64(&input, &f.l0_order_min) &&
              GetVarint64(&input, &f.l0_order_max)))) {
          AddFile(level, f);
        } else {
          msg = "new-file entry";
        }
        break;

      default:
        msg = "unknown tag";
        break;
    }
  }

  Status result;
  if (msg != nullptr) {
    result = Status::Corruption("VersionEdit", msg);
  }
  return result;
}

std::string VersionEdit::DebugString() const {
  std::string r;
  r.append("VersionEdit {");
  r += "\n  ManifestEditId: " + std::to_string(manifest_edit_id_);
  r += "\n  NextL0Order: " + std::to_string(next_l0_order_);
  for (auto [owner, seq] : owner_max_installed_sequences_)
    r += "\n  OwnerSequence: " + std::to_string(owner) + " " +
         std::to_string(seq);
  for (auto [job, attempt] : installed_compaction_attempts_)
    r += "\n  InstalledAttempt: " + std::to_string(job) + " " +
         std::to_string(attempt);
  for (auto [job, attempt] : pruned_compaction_attempts_)
    r += "\n  PrunedAttempt: " + std::to_string(job) + " " +
         std::to_string(attempt);
  if (has_comparator_) {
    r.append("\n  Comparator: ");
    r.append(comparator_);
  }
  if (has_log_number_) {
    r.append("\n  LogNumber: ");
    AppendNumberTo(&r, log_number_);
  }
  if (has_next_file_number_) {
    r.append("\n  NextFile: ");
    AppendNumberTo(&r, next_file_number_);
  }
  if (has_last_sequence_) {
    r.append("\n  LastSeq: ");
    AppendNumberTo(&r, last_sequence_);
  }
  for (const auto& deleted_files_kvp : deleted_files_) {
    r.append("\n  RemoveFile: ");
    AppendNumberTo(&r, deleted_files_kvp.first);
    r.append(" ");
    AppendNumberTo(&r, deleted_files_kvp.second);
  }
  for (size_t i = 0; i < new_files_.size(); i++) {
    const FileMetaData& f = new_files_[i].second;
    r.append("\n  AddFile: ");
    AppendNumberTo(&r, new_files_[i].first);
    r.append(" ");
    AppendNumberTo(&r, f.number);
    r.append(" ");
    AppendNumberTo(&r, f.file_size);
    r.append(" ");
    r.append(f.smallest.DebugString());
    r.append(" .. ");
    r.append(f.largest.DebugString());
  }
  r.append("\n}\n");
  return r;
}

}  // namespace leveldb
