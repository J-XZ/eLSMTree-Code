#include "db/version_block_gc.h"

#include <algorithm>
#include <charconv>
#include <map>
#include <string_view>

#include "distributed_env_util/const_value.h"
#include "util/coding.h"

namespace leveldb {
namespace {

using spdk_env::ZkMultiOp;
using spdk_env::ZkRequestPriority;
constexpr auto kBackground = ZkRequestPriority::kBackground;
constexpr auto kCommit = ZkRequestPriority::kCommitCritical;
constexpr auto kForeground = ZkRequestPriority::kForeground;
constexpr uint32_t kChunkMagic = 0x31434756;
constexpr size_t kChunkHeaderBytes = 20;
constexpr size_t kZkCreateEnvelopeBytes = 128;
constexpr size_t kMaxNameBytes = 255;
constexpr int kCasAttempts = 64;
constexpr size_t kGcCheckpointVts = 64;
constexpr size_t kGcCleanupOps = 64;

bool ValidName(std::string_view name) {
  return !name.empty() && name.size() <= kMaxNameBytes &&
         name.find_first_not_of(
             "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_"
             "-") == std::string_view::npos;
}

bool ParseNumber(std::string_view text, uint64_t* number) {
  const auto end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, *number);
  return parsed.ec == std::errc() && parsed.ptr == end;
}

bool ParsePriorAttempt(std::string_view name, std::string_view prefix,
                       uint64_t next_job_id, uint64_t* job, uint64_t* attempt) {
  if (!name.starts_with(prefix)) return false;
  name.remove_prefix(prefix.size());
  const auto split = name.find('_');
  if (split == name.npos) return false;
  const auto id = name.substr(0, split);
  const auto number = name.substr(split + 1);
  return ParseNumber(id, job) && *job < next_job_id &&
         (id.size() == 1 || id.front() != '0') &&
         ParseNumber(number, attempt) && number.front() != '0';
}

bool FitsZkPacket(const std::string& path, size_t encoded_bytes) {
  return encoded_bytes + path.size() + spdk_env::kZkRootNode.size() +
             kZkCreateEnvelopeBytes <
         kGcMaxZkPacketBytes;
}

bool GetCanonicalVarint(Slice* input, uint64_t* value) {
  const auto before = *input;
  if (!GetVarint64(input, value)) return false;
  const size_t bytes = before.size() - input->size();
  return bytes == static_cast<size_t>(VarintLength(*value)) &&
         (bytes != 10 || static_cast<uint8_t>(before[9]) == 1);
}

std::string EncodeFloor(uint64_t floor) {
  std::string bytes;
  PutFixed64(&bytes, floor);
  return bytes;
}

bool DecodeFloor(const std::string& bytes, uint64_t* floor) {
  if (bytes.size() != 8) return false;
  *floor = DecodeFixed64(bytes.data());
  return true;
}

std::string EncodeState(const GcSlotState& state) {
  auto bytes = EncodeFloor(state.admission_ver);
  PutFixed64(&bytes, state.scan_cursor_vt_seq);
  PutFixed64(&bytes, state.admission_floor_vt_seq);
  PutFixed64(&bytes, state.applied_vt_seq);
  PutFixed64(&bytes, state.alloc_hi_seq);
  return bytes;
}

bool DecodeState(const std::string& bytes, GcSlotState* state) {
  if (bytes.size() != 40) return false;
  *state = {DecodeFixed64(bytes.data()), DecodeFixed64(bytes.data() + 8),
            DecodeFixed64(bytes.data() + 16), DecodeFixed64(bytes.data() + 24),
            DecodeFixed64(bytes.data() + 32)};
  return state->applied_vt_seq <= state->admission_floor_vt_seq &&
         state->admission_floor_vt_seq <= state->scan_cursor_vt_seq &&
         state->scan_cursor_vt_seq <= state->alloc_hi_seq;
}

std::string EncodeVt(const VtRecord& vt) {
  auto bytes = EncodeFloor(vt.vt_seq);
  PutFixed64(&bytes, vt.attempt_id);
  PutFixed32(&bytes, vt.chunk_count);
  PutFixed64(&bytes, vt.block_count);
  bytes.push_back(static_cast<char>(vt.state));
  bytes.append(vt.staging_dir);
  return bytes;
}

bool DecodeVt(const std::string& bytes, VtRecord* vt) {
  if (bytes.size() <= 29) return false;
  const auto state = static_cast<uint8_t>(bytes[28]);
  if (state > static_cast<uint8_t>(VtDecisionState::kAborted)) return false;
  *vt = {DecodeFixed64(bytes.data()),
         DecodeFixed64(bytes.data() + 8),
         bytes.substr(29),
         DecodeFixed32(bytes.data() + 16),
         DecodeFixed64(bytes.data() + 20),
         static_cast<VtDecisionState>(state)};
  return ValidName(vt->staging_dir) &&
         (vt->chunk_count == 0) == (vt->block_count == 0) &&
         vt->chunk_count <= vt->block_count;
}

bool NodeExists(const Status& status) {
  return status.IsInvalidArgument() &&
         status.ToString() == spdk_env::ZkStatusFromRc(ZNODEEXISTS).ToString();
}

Status CasExhausted() {
  return Status::Aborted("GC ZooKeeper CAS retry limit");
}

Status IgnoreMissing(Status status) {
  return status.IsNotFound() ? Status::OK() : status;
}

}  // namespace

Status ZookeeperVersionBlockGcZk::EnsureParentPaths(
    const std::vector<std::string>& paths) {
  std::vector<std::string> full_paths;
  full_paths.reserve(paths.size());
  for (const auto& path : paths) {
    full_paths.push_back(spdk_env::kZkRootNode + path);
  }
  return client_->EnsureParentPaths(full_paths);
}

Status ZookeeperVersionBlockGcZk::CreateNode(const std::string& path,
                                             const std::string& data,
                                             ZkRequestPriority priority,
                                             int32_t* out_version) {
  return client_->CreateNodeSyncWithStat(path, data, out_version, priority);
}

Status ZookeeperVersionBlockGcZk::GetNode(const std::string& path,
                                          std::string* data,
                                          int32_t* out_version) {
  return client_->GetNodeDataSyncWithStat(path, data, out_version);
}

Status ZookeeperVersionBlockGcZk::Sync(const std::string& path,
                                       ZkRequestPriority priority) {
  return client_->SyncPath(path, priority);
}

Status ZookeeperVersionBlockGcZk::SetNode(const std::string& path,
                                          const std::string& data,
                                          int32_t expected_version,
                                          ZkRequestPriority priority,
                                          int32_t* out_version) {
  return client_->SetNodeDataSyncWithVersion(path, {data.begin(), data.end()},
                                             expected_version, out_version,
                                             priority);
}

Status ZookeeperVersionBlockGcZk::DeleteNode(const std::string& path,
                                             int32_t expected_version,
                                             ZkRequestPriority priority) {
  return client_->DeleteNodeSyncWithVersion(path, expected_version, priority);
}

Status ZookeeperVersionBlockGcZk::GetChildren(
    const std::string& path, std::vector<std::string>* children,
    ZkRequestPriority priority) {
  return client_->GetChildrenOfNodeSync(path, *children, priority);
}

Status ZookeeperVersionBlockGcZk::Multi(const std::vector<ZkMultiOp>& ops,
                                        ZkRequestPriority priority,
                                        std::vector<int32_t>* out_versions) {
  return client_->MultiSync(ops, out_versions, priority);
}

Status EncodeRetiredOffsetsToChunks(const std::vector<uint64_t>& offsets,
                                    std::vector<std::string>* chunks) {
  auto sorted = offsets;
  std::sort(sorted.begin(), sorted.end());
  if (std::adjacent_find(sorted.begin(), sorted.end()) != sorted.end()) {
    return Status::InvalidArgument("duplicate retired GC block");
  }

  std::vector<std::string> encoded;
  std::string chunk(kChunkHeaderBytes, '\0');
  uint64_t chunk_blocks = 0;
  const auto flush_chunk = [&] {
    EncodeFixed32(chunk.data(), kChunkMagic);
    EncodeFixed32(chunk.data() + 4, static_cast<uint32_t>(encoded.size()));
    EncodeFixed64(chunk.data() + 12, chunk_blocks);
    encoded.push_back(std::move(chunk));
    chunk.assign(kChunkHeaderBytes, '\0');
    chunk_blocks = 0;
  };

  uint64_t previous_end = 0;
  for (size_t begin = 0; begin < sorted.size();) {
    size_t end = begin + 1;
    while (end < sorted.size() && sorted[end] - sorted[end - 1] == 1) ++end;
    const auto delta = sorted[begin] - previous_end;
    const auto length = end - begin;
    if (chunk.size() + VarintLength(delta) + VarintLength(length) >
        kGcStagingChunkMaxPayloadBytes) {
      flush_chunk();
      if (encoded.size() == UINT32_MAX) {
        return Status::InvalidArgument("too many retired GC chunks");
      }
    }
    PutVarint64(&chunk, delta);
    PutVarint64(&chunk, length);
    chunk_blocks += length;
    previous_end = sorted[end - 1];
    begin = end;
  }

  if (chunk_blocks != 0) flush_chunk();
  for (auto& bytes : encoded) {
    EncodeFixed32(bytes.data() + 8, static_cast<uint32_t>(encoded.size()));
  }
  *chunks = std::move(encoded);
  return Status::OK();
}

Status DecodeRetiredOffsetsFromChunks(const std::vector<std::string>& chunks,
                                      uint32_t expected_chunk_count,
                                      uint64_t expected_block_count,
                                      uint64_t pool_block_limit,
                                      std::vector<uint64_t>* offsets) {
  if (chunks.size() != expected_chunk_count ||
      expected_block_count > offsets->max_size() ||
      (pool_block_limit != 0 && expected_block_count > pool_block_limit)) {
    return Status::Corruption("invalid retired GC chunk or block count");
  }

  std::vector<std::pair<uint64_t, uint64_t>> runs;
  uint64_t previous_end = 0;
  uint64_t total = 0;
  for (size_t index = 0; index < chunks.size(); ++index) {
    const auto& chunk = chunks[index];
    if (chunk.size() <= kChunkHeaderBytes ||
        chunk.size() > kGcStagingChunkMaxPayloadBytes ||
        DecodeFixed32(chunk.data()) != kChunkMagic ||
        DecodeFixed32(chunk.data() + 4) != index ||
        DecodeFixed32(chunk.data() + 8) != expected_chunk_count) {
      return Status::Corruption("invalid retired GC chunk header");
    }

    const auto chunk_blocks = DecodeFixed64(chunk.data() + 12);
    if (chunk_blocks == 0 || chunk_blocks > expected_block_count - total) {
      return Status::Corruption("invalid retired GC chunk block count");
    }
    uint64_t remaining = chunk_blocks;
    Slice input(chunk.data() + kChunkHeaderBytes,
                chunk.size() - kChunkHeaderBytes);
    while (!input.empty()) {
      uint64_t delta;
      uint64_t length;
      if (!GetCanonicalVarint(&input, &delta) ||
          !GetCanonicalVarint(&input, &length) || length == 0 ||
          length > remaining || delta > UINT64_MAX - previous_end ||
          (delta == 0 && !runs.empty())) {
        return Status::Corruption("invalid retired GC run");
      }
      const uint64_t start = previous_end + delta;
      if (length - 1 > UINT64_MAX - start) {
        return Status::Corruption("retired GC run overflow");
      }
      previous_end = start + (length - 1);
      if (pool_block_limit != 0 && previous_end >= pool_block_limit) {
        return Status::Corruption("retired GC block outside pool");
      }
      runs.emplace_back(start, length);
      remaining -= length;
    }
    if (remaining != 0) return Status::Corruption("truncated retired GC chunk");
    total += chunk_blocks;
  }
  if (total != expected_block_count) {
    return Status::Corruption("retired GC block count mismatch");
  }

  std::vector<uint64_t> decoded;
  decoded.reserve(static_cast<size_t>(total));
  for (const auto& [start, length] : runs) {
    for (uint64_t i = 0; i < length; ++i) decoded.push_back(start + i);
  }
  *offsets = std::move(decoded);
  return Status::OK();
}

VersionBlockGcSlot::VersionBlockGcSlot(VersionBlockGcZk* zk,
                                       uint64_t db_incarnation,
                                       uint64_t pool_incarnation,
                                       int32_t slot_id)
    : zk_(zk),
      db_incarnation_(db_incarnation),
      pool_incarnation_(pool_incarnation),
      slot_id_(slot_id),
      root_("/elsm_version_gc/db_" + std::to_string(db_incarnation) + "/pool_" +
            std::to_string(pool_incarnation) + "/slot_" +
            std::to_string(slot_id)) {}

std::string VersionBlockGcSlot::ComputeHolderName(uint32_t node_id,
                                                  uint64_t boot_inc) {
  return "cn_" + std::to_string(node_id) + "_" + std::to_string(boot_inc);
}

std::string VersionBlockGcSlot::SlotOwnerHolderName(uint32_t node_id,
                                                    uint64_t incarnation) {
  return "slot_owner_" + std::to_string(node_id) + "_" +
         std::to_string(incarnation);
}

std::string VersionBlockGcSlot::PinHoldName(int32_t slot, uint64_t owner_epoch,
                                            uint64_t pin_seq) {
  return "pin_" + std::to_string(slot) + "_" + std::to_string(owner_epoch) +
         "_" + std::to_string(pin_seq);
}

std::string VersionBlockGcSlot::CopyHoldName(int32_t dest_slot,
                                             uint64_t stream_epoch,
                                             const std::string& kind,
                                             uint64_t edit_or_flush_id,
                                             uint64_t attempt) {
  return "copy_" + std::to_string(dest_slot) + "_" +
         std::to_string(stream_epoch) + "_" + kind + "_" +
         std::to_string(edit_or_flush_id) + "_" + std::to_string(attempt);
}

std::string VersionBlockGcSlot::SnapshotHoldName(uint64_t generation,
                                                 uint64_t attempt) {
  return "snap_" + std::to_string(generation) + "_" + std::to_string(attempt);
}

std::string VersionBlockGcSlot::SubworkHoldName(uint64_t job,
                                                uint64_t attempt) {
  return "subwork_" + std::to_string(job) + "_" + std::to_string(attempt);
}

std::string VersionBlockGcSlot::StagingName(uint64_t job, uint64_t attempt) {
  return "attempt_" + std::to_string(job) + "_" + std::to_string(attempt);
}

std::string VersionBlockGcSlot::VtName(uint64_t seq) {
  auto digits = std::to_string(seq);
  if (digits.size() < 10) digits.insert(0, 10 - digits.size(), '0');
  return "vt_" + digits;
}

Status VersionBlockGcSlot::InitializeLayout() {
  if (zk_ == nullptr || db_incarnation_ == 0 || pool_incarnation_ == 0 ||
      slot_id_ < 0) {
    return Status::InvalidArgument("invalid version GC slot");
  }
  std::lock_guard lock(state_mu_);
  cached_state_.reset();
  cached_pending_vts_.clear();
  auto status = zk_->EnsureParentPaths({root_ + "/holders", root_ + "/op_holds",
                                        root_ + "/staging", root_ + "/vts"});
  if (!status.ok()) return status;
  GcSlotState state;
  int32_t version;
  status = zk_->CreateNode(StatePath(), EncodeState(state), kCommit, &version);
  if (NodeExists(status)) return ReadStateLocked(&state, &version);
  if (status.ok()) {
    cached_state_ = state;
    cached_state_version_ = version;
  }
  return status;
}

Status VersionBlockGcSlot::ReadState(GcSlotState* state, int32_t* version) {
  std::string bytes;
  auto status = zk_->GetNode(StatePath(), &bytes, version);
  if (!status.ok()) return status;
  return DecodeState(bytes, state) ? Status::OK()
                                   : Status::Corruption("invalid GC state");
}

Status VersionBlockGcSlot::ReadStateLocked(GcSlotState* state,
                                           int32_t* version) {
  cached_state_.reset();
  auto status = ReadState(state, version);
  if (!status.ok()) return status;
  if (*version == -1) return Status::Corruption("invalid GC state version");
  cached_state_ = *state;
  cached_state_version_ = *version;
  return Status::OK();
}

void VersionBlockGcSlot::CacheStateWriteLocked(const Status& status,
                                               const GcSlotState& state,
                                               int32_t version) {
  if (!status.ok() || version < 0 || version == INT32_MAX) {
    cached_state_.reset();
    return;
  }
  cached_state_ = state;
  cached_state_version_ = version + 1;
}

Status VersionBlockGcSlot::ReadVt(uint64_t seq, VtRecord* vt,
                                  int32_t* version) {
  std::string bytes;
  auto status = zk_->GetNode(VtPath(seq), &bytes, version);
  if (!status.ok()) return status;
  if (!DecodeVt(bytes, vt) || vt->vt_seq != seq || seq == 0) {
    return Status::Corruption("invalid GC VT record");
  }
  return Status::OK();
}

Status VersionBlockGcSlot::ListVts(ZkRequestPriority priority,
                                   std::vector<uint64_t>* seqs) {
  std::vector<std::string> children;
  auto status = zk_->GetChildren(root_ + "/vts", &children, priority);
  if (!status.ok()) return status;
  seqs->clear();
  for (const auto& child : children) {
    uint64_t seq;
    if (!child.starts_with("vt_") ||
        !ParseNumber(std::string_view(child).substr(3), &seq) || seq == 0 ||
        child != VtName(seq)) {
      return Status::Corruption("invalid GC VT node name");
    }
    seqs->push_back(seq);
  }
  std::sort(seqs->begin(), seqs->end());
  return Status::OK();
}

Status VersionBlockGcSlot::StageRetiredBlocks(
    uint64_t attempt_id, const std::string& staging_name,
    const std::vector<uint64_t>& offsets, uint64_t pool_block_limit,
    StagingHandle* out) {
  if (!ValidName(staging_name)) {
    return Status::InvalidArgument("invalid GC staging name");
  }
  if (pool_block_limit != 0 && std::any_of(offsets.begin(), offsets.end(),
                                           [pool_block_limit](uint64_t block) {
                                             return block >= pool_block_limit;
                                           })) {
    return Status::InvalidArgument("retired GC block outside pool");
  }

  std::vector<std::string> chunks;
  auto status = EncodeRetiredOffsetsToChunks(offsets, &chunks);
  if (!status.ok()) return status;
  const auto dir = root_ + "/staging/" + staging_name;
  int32_t version;
  status = zk_->CreateNode(dir, {}, kBackground, &version);
  if (!status.ok()) return status;
  for (size_t i = 0; i < chunks.size(); ++i) {
    const auto path = dir + "/chunk_" + std::to_string(i);
    if (!FitsZkPacket(path, chunks[i].size())) {
      CleanupStaging(staging_name);
      return Status::InvalidArgument(
          "retired GC chunk exceeds ZooKeeper packet");
    }
    status = zk_->CreateNode(path, chunks[i], kBackground);
    if (!status.ok()) {
      CleanupStaging(staging_name);
      return status;
    }
  }

  const auto chunk_count = static_cast<uint32_t>(chunks.size());
  status = zk_->SetNode(
      dir, EncodeVt({0, attempt_id, staging_name, chunk_count, offsets.size()}),
      version, kBackground);
  if (!status.ok()) {
    CleanupUnsealedStaging(staging_name);
    return status;
  }
  *out = {db_incarnation_, pool_incarnation_, slot_id_,       staging_name,
          attempt_id,      chunk_count,       offsets.size(), version + 1};
  return Status::OK();
}

Status VersionBlockGcSlot::SealPending(const StagingHandle& staging,
                                       uint64_t* out_vt_seq) {
  if (staging.db_incarnation != db_incarnation_ ||
      staging.pool_incarnation != pool_incarnation_ ||
      staging.slot_id != slot_id_ || !ValidName(staging.staging_name)) {
    return Status::InvalidArgument("GC staging does not belong to slot");
  }
  const auto dir = root_ + "/staging/" + staging.staging_name;
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    int32_t staging_version = staging.staging_version;
    VtRecord vt;
    if (attempt == 0 && staging_version >= 0) {
      vt = {0, staging.attempt_id, staging.staging_name, staging.chunk_count,
            staging.block_count};
    } else {
      std::string bytes;
      auto status = zk_->GetNode(dir, &bytes, &staging_version);
      if (status.IsNotFound() ||
          (status.ok() && staging_version == 0 && bytes.empty())) {
        auto sync_status = zk_->Sync(dir, kCommit);
        if (!sync_status.ok()) return sync_status;
        status = zk_->GetNode(dir, &bytes, &staging_version);
      }
      if (!status.ok()) return status;
      if (!DecodeVt(bytes, &vt) || vt.state != VtDecisionState::kPending ||
          vt.attempt_id != staging.attempt_id ||
          vt.staging_dir != staging.staging_name ||
          vt.chunk_count != staging.chunk_count ||
          vt.block_count != staging.block_count) {
        return Status::Corruption("invalid GC staging handle");
      }
      if (vt.vt_seq != 0) {
        *out_vt_seq = vt.vt_seq;
        return Status::OK();
      }
    }

    GcSlotState state;
    int32_t version;
    std::lock_guard lock(state_mu_);
    if (attempt == 0 && cached_state_) {
      state = *cached_state_;
      version = cached_state_version_;
    } else {
      auto status = ReadStateLocked(&state, &version);
      if (!status.ok()) return status;
    }
    if (state.alloc_hi_seq == UINT64_MAX) {
      return Status::Aborted("GC VT sequence exhausted");
    }
    vt.vt_seq = ++state.alloc_hi_seq;
    auto record = EncodeVt(vt);
    auto status =
        zk_->Multi({{ZkMultiOp::kSet, StatePath(), version, EncodeState(state)},
                    {ZkMultiOp::kSet, dir, staging_version, record},
                    {ZkMultiOp::kCreate, VtPath(vt.vt_seq), -1, record}},
                   kCommit);
    CacheStateWriteLocked(status, state, version);
    if (status.IsAborted()) continue;
    if (status.ok()) {
      *out_vt_seq = vt.vt_seq;
      cached_pending_vts_.emplace(vt.vt_seq, std::move(vt));
    }
    return status;
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::CommitPendingBatch(
    const std::vector<uint64_t>& vt_seqs) {
  std::map<uint64_t, VtRecord> batch;
  for (uint64_t seq : vt_seqs) batch.try_emplace(seq);
  {
    std::lock_guard lock(state_mu_);
    for (auto& [seq, vt] : batch) {
      auto node = cached_pending_vts_.extract(seq);
      if (node) vt = std::move(node.mapped());
    }
  }
  std::vector<ZkMultiOp> ops;
  ops.reserve(batch.size());
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    ops.clear();
    for (auto& [seq, vt] : batch) {
      int32_t version = 0;
      if (attempt != 0 || vt.vt_seq == 0) {
        auto status = ReadVt(seq, &vt, &version);
        if (!status.ok()) return status;
        if (vt.state == VtDecisionState::kAborted) {
          return Status::Aborted("cannot commit aborted GC VT");
        }
        if (vt.state == VtDecisionState::kCommitted) continue;
      }
      vt.state = VtDecisionState::kCommitted;
      ops.push_back({ZkMultiOp::kSet, VtPath(seq), version, EncodeVt(vt)});
    }
    if (ops.empty()) return Status::OK();
    auto status = zk_->Multi(ops, kCommit);
    if (!status.IsAborted()) return status;
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::AbortPending(uint64_t vt_seq,
                                        const std::string& staging_name) {
  {
    std::lock_guard lock(state_mu_);
    cached_pending_vts_.erase(vt_seq);
  }
  if (!ValidName(staging_name)) {
    return Status::InvalidArgument("invalid GC staging name");
  }
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    VtRecord vt;
    int32_t version;
    auto status = ReadVt(vt_seq, &vt, &version);
    if (!status.ok()) return status;
    if (vt.staging_dir != staging_name) {
      return Status::InvalidArgument("GC VT staging name mismatch");
    }
    if (vt.state == VtDecisionState::kCommitted) {
      return Status::Aborted("cannot abort committed GC VT");
    }
    if (vt.state == VtDecisionState::kPending) {
      vt.state = VtDecisionState::kAborted;
      status = zk_->SetNode(VtPath(vt_seq), EncodeVt(vt), version, kCommit);
      if (status.IsAborted()) continue;
      if (!status.ok()) return status;
    }
    return CleanupStaging(staging_name);
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::CleanupUnsealedStaging(
    const std::string& staging_name) {
  if (!ValidName(staging_name)) {
    return Status::InvalidArgument("invalid GC staging name");
  }
  const auto path = root_ + "/staging/" + staging_name;
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    std::string bytes;
    int32_t version;
    auto status = zk_->GetNode(path, &bytes, &version);
    if (status.IsNotFound()) return Status::OK();
    if (!status.ok()) return status;
    VtRecord vt;
    if (!bytes.empty()) {
      if (!DecodeVt(bytes, &vt))
        return Status::Corruption("invalid GC staging");
      if (vt.vt_seq != 0) return Status::OK();
    }
    status = zk_->SetNode(path, {}, version, kBackground);
    if (status.IsAborted() || status.IsNotFound()) continue;
    if (!status.ok()) return status;
    return CleanupStaging(staging_name);
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::CleanupStaging(const std::string& staging_name) {
  if (!ValidName(staging_name)) {
    return Status::InvalidArgument("invalid GC staging name");
  }
  const auto dir = root_ + "/staging/" + staging_name;
  std::vector<std::string> children;
  auto status = zk_->GetChildren(dir, &children, kBackground);
  if (status.IsNotFound()) return Status::OK();
  if (!status.ok()) return status;
  for (const auto& child : children) {
    uint64_t index;
    if (!child.starts_with("chunk_") ||
        !ParseNumber(std::string_view(child).substr(6), &index) ||
        index >= UINT32_MAX || child != "chunk_" + std::to_string(index)) {
      return Status::Corruption("invalid GC staging child");
    }
  }
  for (const auto& child : children) {
    status = IgnoreMissing(zk_->DeleteNode(dir + "/" + child, -1, kBackground));
    if (!status.ok()) return status;
  }
  return IgnoreMissing(zk_->DeleteNode(dir, -1, kBackground));
}

Status VersionBlockGcSlot::AdmitOrRegisterHolder(const std::string& holder_name,
                                                 uint64_t floor_vt_seq) {
  return AdmitHolder(holder_name, floor_vt_seq, {});
}

Status VersionBlockGcSlot::AdmitHolder(const std::string& holder_name,
                                       uint64_t floor,
                                       const std::string& replaced_holder,
                                       bool replace_stale_slot_owners) {
  if (!ValidName(holder_name) ||
      (!replaced_holder.empty() && !ValidName(replaced_holder))) {
    return Status::InvalidArgument("invalid GC holder name");
  }
  const auto path = root_ + "/holders/" + holder_name;
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    GcSlotState state;
    int32_t state_version;
    std::lock_guard lock(state_mu_);
    auto status = ReadStateLocked(&state, &state_version);
    if (!status.ok()) return status;
    if (floor < state.admission_floor_vt_seq) {
      return Status::Aborted("version below admission_floor_vt_seq");
    }
    if (state.admission_ver == UINT64_MAX) {
      return Status::Aborted("GC admission version exhausted");
    }
    ++state.admission_ver;
    std::string bytes;
    int32_t holder_version = -1;
    status = zk_->GetNode(path, &bytes, &holder_version);
    if (!status.ok() && !status.IsNotFound()) return status;
    uint64_t previous_floor;
    if (status.ok() && !DecodeFloor(bytes, &previous_floor)) {
      return Status::Corruption("invalid GC holder floor");
    }
    std::vector<ZkMultiOp> ops{
        {ZkMultiOp::kSet, StatePath(), state_version, EncodeState(state)},
        {status.ok() ? ZkMultiOp::kSet : ZkMultiOp::kCreate, path,
         holder_version, EncodeFloor(floor)}};
    std::vector<std::string> replaced;
    if (replace_stale_slot_owners) {
      status = zk_->GetChildren(root_ + "/holders", &replaced, kForeground);
      if (!status.ok()) return status;
      std::erase_if(replaced, [](const std::string& name) {
        return !name.starts_with("slot_owner_");
      });
    } else if (!replaced_holder.empty()) {
      replaced.push_back(replaced_holder);
    }
    for (const auto& old : replaced) {
      if (old == holder_name) continue;
      const auto old_path = root_ + "/holders/" + old;
      int32_t old_version;
      status = zk_->GetNode(old_path, &bytes, &old_version);
      if (!status.ok() && !status.IsNotFound()) return status;
      if (status.ok())
        ops.push_back({ZkMultiOp::kDelete, old_path, old_version, {}});
    }
    status = zk_->Multi(ops, kForeground);
    CacheStateWriteLocked(status, state, state_version);
    if (!status.IsAborted() && !status.IsNotFound() && !NodeExists(status)) {
      return status;
    }
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::UpdateHolderFloorMonotonic(
    const std::string& holder_name, uint64_t new_floor_vt_seq) {
  if (!ValidName(holder_name))
    return Status::InvalidArgument("invalid GC holder name");
  const auto path = root_ + "/holders/" + holder_name;
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    std::string bytes;
    int32_t version;
    auto status = zk_->GetNode(path, &bytes, &version);
    if (!status.ok()) return status;
    uint64_t floor;
    if (!DecodeFloor(bytes, &floor))
      return Status::Corruption("invalid GC holder floor");
    if (new_floor_vt_seq < floor)
      return Status::Aborted("GC holder floor regressed");
    if (new_floor_vt_seq == floor) return Status::OK();
    status =
        zk_->SetNode(path, EncodeFloor(new_floor_vt_seq), version, kForeground);
    if (!status.IsAborted()) return status;
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::UnregisterHolder(const std::string& holder_name) {
  if (!ValidName(holder_name))
    return Status::InvalidArgument("invalid GC holder name");
  return IgnoreMissing(
      zk_->DeleteNode(root_ + "/holders/" + holder_name, -1, kForeground));
}

Status VersionBlockGcSlot::AcquireOpHold(const std::string& hold_name,
                                         uint64_t pinned_vt_seq,
                                         bool require_new) {
  return AcquireOpHolds({{hold_name, pinned_vt_seq}}, false, require_new);
}

Status VersionBlockGcSlot::AcquireOpHoldsBatch(
    const std::vector<std::pair<std::string, uint64_t>>& holds) {
  return AcquireOpHolds(holds, false);
}

Status VersionBlockGcSlot::AcquireOpHoldAtCurrentFloor(
    const std::string& hold_name) {
  return AcquireOpHoldsAtCurrentFloorBatch({hold_name});
}

Status VersionBlockGcSlot::AcquireOpHoldsAtCurrentFloorBatch(
    const std::vector<std::string>& hold_names) {
  std::vector<std::pair<std::string, uint64_t>> holds;
  holds.reserve(hold_names.size());
  for (const auto& name : hold_names) holds.emplace_back(name, 0);
  return AcquireOpHolds(holds, true);
}

Status VersionBlockGcSlot::AcquireOpHolds(
    const std::vector<std::pair<std::string, uint64_t>>& holds,
    bool use_current_floor, bool require_new) {
  if (holds.empty()) return Status::OK();
  std::set<std::string> names;
  for (const auto& [name, floor] : holds) {
    if (!ValidName(name) || !names.insert(name).second) {
      return Status::InvalidArgument("invalid or duplicate GC op hold name");
    }
  }
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    GcSlotState state;
    int32_t state_version;
    std::lock_guard lock(state_mu_);
    auto status = ReadStateLocked(&state, &state_version);
    if (!status.ok()) return status;
    if (state.admission_ver == UINT64_MAX) {
      return Status::Aborted("GC admission version exhausted");
    }
    ++state.admission_ver;
    std::vector<ZkMultiOp> ops{
        {ZkMultiOp::kSet, StatePath(), state_version, EncodeState(state)}};
    for (const auto& [name, pinned_vt_seq] : holds) {
      const uint64_t floor =
          use_current_floor ? state.admission_floor_vt_seq : pinned_vt_seq;
      if (floor < state.admission_floor_vt_seq) {
        return Status::Aborted("version below admission_floor_vt_seq");
      }
      const auto path = root_ + "/op_holds/" + name;
      std::string bytes;
      int32_t version;
      status = zk_->GetNode(path, &bytes, &version);
      if (status.IsNotFound()) {
        ops.push_back({ZkMultiOp::kCreate, path, -1, EncodeFloor(floor)});
      } else {
        if (!status.ok()) return status;
        if (require_new) return Status::Aborted("GC op hold already exists");
        uint64_t pinned;
        if (!DecodeFloor(bytes, &pinned))
          return Status::Corruption("invalid GC op hold");
        if (pinned != floor)
          return Status::Aborted("GC op hold already pins a different VT");
        ops.push_back({ZkMultiOp::kCheck, path, version, {}});
      }
    }
    status = zk_->Multi(ops, kForeground);
    CacheStateWriteLocked(status, state, state_version);
    if (!status.IsAborted() && !status.IsNotFound() && !NodeExists(status)) {
      return status;
    }
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::ReleaseOpHold(const std::string& hold_name) {
  return ReleaseOpHoldsBatch({hold_name});
}

Status VersionBlockGcSlot::ReleaseOpHoldsBatch(
    const std::vector<std::string>& hold_names) {
  const std::set<std::string> names(hold_names.begin(), hold_names.end());
  for (const auto& name : names) {
    if (!ValidName(name))
      return Status::InvalidArgument("invalid GC op hold name");
  }
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    std::vector<ZkMultiOp> ops;
    for (const auto& name : names) {
      const auto path = root_ + "/op_holds/" + name;
      std::string bytes;
      int32_t version;
      auto status = zk_->GetNode(path, &bytes, &version);
      if (status.IsNotFound()) continue;
      if (!status.ok()) return status;
      ops.push_back({ZkMultiOp::kDelete, path, version, {}});
    }
    if (ops.empty()) return Status::OK();
    auto status = zk_->Multi(ops, kForeground);
    if (!status.IsAborted() && !status.IsNotFound()) return status;
  }
  return CasExhausted();
}

Status VersionBlockGcSlot::ReconcilePendingVtsOnTakeover(
    const std::set<uint64_t>& authoritative_attempt_ids,
    const std::string& old_slot_owner_holder,
    const std::string& new_slot_owner_holder, uint64_t new_owner_floor_vt_seq) {
  if (!ValidName(new_slot_owner_holder) ||
      (!old_slot_owner_holder.empty() && !ValidName(old_slot_owner_holder))) {
    return Status::InvalidArgument("invalid GC slot owner holder name");
  }
  auto status = ResolvePendingVts(authoritative_attempt_ids);
  if (!status.ok()) return status;
  return AdmitHolder(new_slot_owner_holder, new_owner_floor_vt_seq,
                     old_slot_owner_holder, old_slot_owner_holder.empty());
}

Status VersionBlockGcSlot::ResolvePendingVts(
    const std::set<uint64_t>& authoritative_attempt_ids) {
  std::vector<uint64_t> seqs;
  auto status = ListVts(kCommit, &seqs);
  if (!status.ok()) return status;
  for (uint64_t seq : seqs) {
    VtRecord vt;
    status = ReadVt(seq, &vt);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return status;
    if (vt.state == VtDecisionState::kPending) {
      status = authoritative_attempt_ids.contains(vt.attempt_id)
                   ? CommitPendingBatch({seq})
                   : AbortPending(seq, vt.staging_dir);
    } else if (vt.state == VtDecisionState::kAborted) {
      status = CleanupStaging(vt.staging_dir);
    }
    if (!status.ok()) return status;
  }
  return Status::OK();
}

Status VersionBlockGcSlot::RecoverPrimary(
    const std::set<uint64_t>& installed,
    const std::set<std::string>& expected_holders, uint64_t pool_block_limit,
    const BlockReleaseFn& release_fn) {
  auto status = ResolvePendingVts(installed);
  if (!status.ok()) return status;
  return DrainAdmittedPrefix(expected_holders, pool_block_limit, release_fn);
}

Status VersionBlockGcSlot::DrainAdmittedPrefix(
    const std::set<std::string>& expected_holders, uint64_t pool_block_limit,
    const BlockReleaseFn& release_fn) {
  // A released offset can be granted again before the GC checkpoint. Remove
  // stale staging without admitting any new VTs during dead-grant recovery.
  GcReclaimStats stats;
  auto status = ReclaimOnce(expected_holders, pool_block_limit, release_fn,
                            /*max_window=*/0, &stats);
  if (status.ok() && stats.paused_missing_holder) {
    return Status::Aborted("missing GC holder during prefix drain");
  }
  return status;
}

Status VersionBlockGcSlot::ListSubworkOpHolds(
    uint64_t next_job_id, std::set<std::pair<uint64_t, uint64_t>>* out) {
  std::vector<std::string> names;
  auto status = zk_->GetChildren(root_ + "/op_holds", &names, kForeground);
  if (!status.ok()) return status;
  for (const auto& name : names) {
    uint64_t job, attempt;
    if (ParsePriorAttempt(name, "subwork_", next_job_id, &job, &attempt))
      out->emplace(job, attempt);
  }
  return Status::OK();
}

Status VersionBlockGcSlot::ReleaseTakeoverHolds(
    uint64_t epoch, uint64_t boot, const std::set<int>& destinations,
    const std::set<std::pair<uint64_t, uint64_t>>& attempts,
    uint64_t next_job_id) {
  std::vector<std::string> names;
  auto status = zk_->GetChildren(root_ + "/staging", &names, kForeground);
  if (!status.ok()) return status;
  for (const auto& name : names) {
    uint64_t job, attempt;
    if (!ParsePriorAttempt(name, "attempt_", next_job_id, &job, &attempt))
      continue;
    status = CleanupUnsealedStaging(name);
    if (!status.ok()) return status;
  }
  names.clear();
  status = zk_->GetChildren(root_ + "/op_holds", &names, kForeground);
  if (!status.ok()) return status;
  std::set<std::string> settled;
  for (auto [job, attempt] : attempts)
    settled.insert(SubworkHoldName(job, attempt));
  const auto snapshot = "snap_" + std::to_string(boot) + "_";
  std::vector<std::string> release;
  for (const auto& name : names) {
    uint64_t job, attempt;
    bool matched =
        settled.contains(name) ||
        ParsePriorAttempt(name, "subwork_", next_job_id, &job, &attempt) ||
        (name.starts_with(snapshot) &&
         ParseNumber(std::string_view(name).substr(snapshot.size()), &attempt));
    for (const int slot : destinations) {
      const auto prefix =
          "copy_" + std::to_string(slot) + "_" + std::to_string(epoch) + "_";
      if (!name.starts_with(prefix)) continue;
      const auto suffix = std::string_view(name).substr(prefix.size());
      const auto first = suffix.find('_');
      const auto last = suffix.rfind('_');
      uint64_t id;
      if (first == last ||
          !ParseNumber(suffix.substr(first + 1, last - first - 1), &id) ||
          !ParseNumber(suffix.substr(last + 1), &attempt))
        break;
      const auto kind = suffix.substr(0, first);
      matched = kind == "sync" || kind == "addl0" ||
                (kind == "staged-addl0" && attempt == boot);
      break;
    }
    if (matched) release.push_back(name);
    if (release.size() == kGcCleanupOps) {
      status = ReleaseOpHoldsBatch(release);
      if (!status.ok()) return status;
      release.clear();
    }
  }
  return ReleaseOpHoldsBatch(release);
}

Status VersionBlockGcSlot::ReadFloors(
    const std::string& parent, const std::set<std::string>& expected_holders,
    uint64_t* min_floor, bool* missing) {
  std::vector<std::string> names;
  auto status = zk_->GetChildren(parent, &names, kForeground);
  if (!status.ok()) return status;
  auto unread = expected_holders;
  for (const auto& name : names) {
    if (!ValidName(name))
      return Status::Corruption("invalid GC floor node name");
    std::string bytes;
    status = zk_->GetNode(parent + "/" + name, &bytes);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return status;
    uint64_t floor;
    if (!DecodeFloor(bytes, &floor))
      return Status::Corruption("invalid GC floor");
    *min_floor = std::min(*min_floor, floor);
    unread.erase(name);
  }
  *missing = !unread.empty();
  return Status::OK();
}

Status VersionBlockGcSlot::ApplyVt(const VtRecord& vt,
                                   uint64_t pool_block_limit,
                                   const BlockReleaseFn& release_fn) {
  if (pool_block_limit != 0 && vt.block_count > pool_block_limit) {
    return Status::Corruption("GC VT block count exceeds pool");
  }
  const auto dir = root_ + "/staging/" + vt.staging_dir;
  std::vector<std::string> chunks;
  for (uint32_t i = 0; i < vt.chunk_count; ++i) {
    std::string bytes;
    const auto path = dir + "/chunk_" + std::to_string(i);
    auto status = zk_->GetNode(path, &bytes);
    if (status.IsNotFound()) {
      GcSlotState current;
      status = ReadState(&current, nullptr);
      if (!status.ok()) return status;
      if (current.applied_vt_seq >= vt.vt_seq) return Status::OK();
      return Status::Corruption("missing retired GC chunk");
    }
    if (!status.ok()) return status;
    if (!FitsZkPacket(path, bytes.size()) ||
        bytes.size() > kGcStagingChunkMaxPayloadBytes) {
      return Status::Corruption("retired GC chunk exceeds ZooKeeper packet");
    }
    chunks.push_back(std::move(bytes));
  }

  std::vector<uint64_t> blocks;
  auto status = DecodeRetiredOffsetsFromChunks(
      chunks, vt.chunk_count, vt.block_count, pool_block_limit, &blocks);
  if (!status.ok()) return status;
  const size_t batch_size = kGcReleaseBatchBlocks;
  if (!blocks.empty() && (blocks.size() - 1) / batch_size > UINT32_MAX) {
    return Status::Corruption("too many GC release batches");
  }

  size_t begin = 0;
  do {
    const size_t end = begin + std::min(batch_size, blocks.size() - begin);
    const auto batch_index = static_cast<uint32_t>(begin / batch_size);
    status =
        release_fn(vt.vt_seq, {blocks.begin() + begin, blocks.begin() + end},
                   batch_index, end == blocks.size());
    if (!status.ok()) return status;
    begin = end;
  } while (begin < blocks.size());

  return Status::OK();
}

Status VersionBlockGcSlot::CleanupVt(const VtRecord& vt) {
  {
    std::lock_guard lock(state_mu_);
    cached_pending_vts_.erase(vt.vt_seq);
  }
  auto status = CleanupStaging(vt.staging_dir);
  if (!status.ok()) return status;
  return IgnoreMissing(zk_->DeleteNode(VtPath(vt.vt_seq), -1, kBackground));
}

Status VersionBlockGcSlot::CleanupVtsBatch(const std::vector<VtRecord>& vts) {
  {
    std::lock_guard lock(state_mu_);
    for (const auto& vt : vts) cached_pending_vts_.erase(vt.vt_seq);
  }
  std::vector<ZkMultiOp> ops;
  ops.reserve(kGcCleanupOps);
  size_t vt_index = 0;
  uint64_t op_index = 0;
  while (vt_index < vts.size()) {
    const size_t first_vt = vt_index;
    ops.clear();
    while (vt_index < vts.size() && ops.size() < kGcCleanupOps) {
      const auto& vt = vts[vt_index];
      const auto dir = root_ + "/staging/" + vt.staging_dir;
      const uint64_t end = uint64_t{vt.chunk_count} + 2;
      for (; op_index < end && ops.size() < kGcCleanupOps; ++op_index) {
        std::string path;
        if (op_index < vt.chunk_count) {
          path = dir + "/chunk_" + std::to_string(op_index);
        } else if (op_index == vt.chunk_count) {
          path = dir;
        } else {
          path = VtPath(vt.vt_seq);
        }
        ops.push_back({ZkMultiOp::kDelete, std::move(path), -1, {}});
      }
      if (op_index == end) {
        ++vt_index;
        op_index = 0;
      }
    }

    auto status = zk_->Multi(ops, kBackground);
    if (status.IsNotFound()) {
      const size_t end_vt = vt_index + (op_index != 0);
      for (size_t i = first_vt; i < end_vt; ++i) {
        status = CleanupVt(vts[i]);
        if (!status.ok()) return status;
      }
      vt_index = end_vt;
      op_index = 0;
    } else if (!status.ok()) {
      return status;
    }
  }
  return Status::OK();
}

Status VersionBlockGcSlot::CleanScannedVts(const GcSlotState& state) {
  if (state.scan_cursor_vt_seq == 0) return Status::OK();
  std::vector<uint64_t> seqs;
  auto status = ListVts(kBackground, &seqs);
  if (!status.ok()) return status;
  for (uint64_t seq : seqs) {
    if (seq > state.scan_cursor_vt_seq) break;
    VtRecord vt;
    status = ReadVt(seq, &vt);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return status;
    if (vt.state == VtDecisionState::kAborted ||
        (vt.state == VtDecisionState::kCommitted &&
         seq <= state.applied_vt_seq)) {
      status = CleanupVt(vt);
      if (!status.ok()) return status;
    }
  }
  return Status::OK();
}

Status VersionBlockGcSlot::ReclaimOnce(
    const std::set<std::string>& expected_holders, uint64_t pool_block_limit,
    const BlockReleaseFn& release_fn, uint32_t max_window,
    GcReclaimStats* stats) {
  std::lock_guard reclaim_lock(reclaim_mu_);
  GcReclaimStats local_stats;
  if (stats == nullptr) stats = &local_stats;
  *stats = {};
  for (int attempt = 0; attempt < kCasAttempts; ++attempt) {
    GcSlotState state;
    int32_t state_version;
    auto status = ReadState(&state, nullptr);
    if (!status.ok()) return status;
    if (expected_holders.empty()) {
      stats->paused_missing_holder = true;
      return Status::OK();
    }

    uint64_t min_floor = UINT64_MAX;
    status = ReadFloors(root_ + "/holders", expected_holders, &min_floor,
                        &stats->paused_missing_holder);
    if (!status.ok() || stats->paused_missing_holder) return status;
    bool missing;
    status = ReadFloors(root_ + "/op_holds", {}, &min_floor, &missing);
    if (!status.ok()) return status;

    auto updated = state;
    uint64_t scanned = 0;
    uint64_t aborted = 0;
    std::vector<VtRecord> scanned_vts;
    for (uint32_t i = 0;
         i < max_window && updated.scan_cursor_vt_seq < state.alloc_hi_seq;
         ++i) {
      const auto seq = updated.scan_cursor_vt_seq + 1;
      VtRecord vt;
      status = ReadVt(seq, &vt);
      if (status.IsNotFound()) break;
      if (!status.ok()) return status;
      ++scanned;
      if (vt.state == VtDecisionState::kPending) break;
      if (vt.state == VtDecisionState::kCommitted) {
        if (seq > min_floor) break;
        updated.admission_floor_vt_seq = seq;
      } else {
        ++aborted;
      }
      updated.scan_cursor_vt_seq = seq;
      scanned_vts.push_back(std::move(vt));
    }

    if (updated.scan_cursor_vt_seq != state.scan_cursor_vt_seq) {
      if (aborted > 0) cleaned_initial_backlog_ = false;
      std::lock_guard lock(state_mu_);
      GcSlotState current;
      status = ReadStateLocked(&current, &state_version);
      if (!status.ok()) return status;
      if (current.admission_ver != state.admission_ver ||
          current.scan_cursor_vt_seq != state.scan_cursor_vt_seq ||
          current.admission_floor_vt_seq != state.admission_floor_vt_seq) {
        ++stats->cas_retries;
        continue;
      }
      updated.alloc_hi_seq = current.alloc_hi_seq;
      updated.applied_vt_seq = current.applied_vt_seq;
      const auto path = StatePath();
      status = zk_->Multi(
          {{ZkMultiOp::kCheck, path, state_version, {}},
           {ZkMultiOp::kSet, path, state_version, EncodeState(updated)}},
          kCommit);
      CacheStateWriteLocked(status, updated, state_version);
      if (status.IsAborted()) {
        ++stats->cas_retries;
        continue;
      }
      if (!status.ok()) return status;
    }

    stats->scanned_vts += scanned;
    stats->skipped_aborted += aborted;
    stats->has_more = scanned_vts.size() == max_window &&
                      updated.scan_cursor_vt_seq < updated.alloc_hi_seq &&
                      updated.scan_cursor_vt_seq < min_floor;

    std::vector<VtRecord> applied_to_clean;
    applied_to_clean.reserve(kGcCheckpointVts);
    auto flush_applied = [&]() -> Status {
      if (applied_to_clean.empty()) return Status::OK();
      const auto pending_applied_seq = applied_to_clean.back().vt_seq;
      const bool backlog_was_clean = cleaned_initial_backlog_;
      cleaned_initial_backlog_ = false;
      for (int retry = 0; retry < kCasAttempts; ++retry) {
        uint64_t previous_applied_seq;
        {
          std::lock_guard lock(state_mu_);
          GcSlotState current;
          int32_t version;
          auto checkpoint = ReadStateLocked(&current, &version);
          if (!checkpoint.ok()) return checkpoint;
          previous_applied_seq = current.applied_vt_seq;
          if (pending_applied_seq > previous_applied_seq) {
            current.applied_vt_seq = pending_applied_seq;
            checkpoint = zk_->SetNode(StatePath(), EncodeState(current),
                                      version, kCommit);
            CacheStateWriteLocked(checkpoint, current, version);
            if (checkpoint.IsAborted()) {
              ++stats->cas_retries;
              continue;
            }
            if (!checkpoint.ok()) return checkpoint;
          }
          updated.applied_vt_seq = current.applied_vt_seq;
        }
        if (pending_applied_seq > previous_applied_seq) {
          for (const auto& vt : applied_to_clean) {
            if (vt.vt_seq <= previous_applied_seq) continue;
            ++stats->reclaimed_vts;
            stats->reclaimed_blocks += vt.block_count;
          }
        }
        auto cleanup = CleanupVtsBatch(applied_to_clean);
        if (!cleanup.ok()) return cleanup;
        applied_to_clean.clear();
        cleaned_initial_backlog_ = backlog_was_clean;
        return Status::OK();
      }
      return CasExhausted();
    };

    status = Status::OK();
    for (uint64_t seq = updated.applied_vt_seq;
         seq < updated.admission_floor_vt_seq;) {
      ++seq;
      VtRecord vt;
      if (seq > state.scan_cursor_vt_seq) {
        vt = std::move(scanned_vts[seq - state.scan_cursor_vt_seq - 1]);
      } else {
        status = ReadVt(seq, &vt);
      }
      if (status.IsNotFound()) {
        if (seq < updated.admission_floor_vt_seq) {
          status = Status::OK();
          continue;
        }
        GcSlotState current;
        status = ReadState(&current, nullptr);
        if (!status.ok()) break;
        if (current.applied_vt_seq >= seq) {
          updated.applied_vt_seq = current.applied_vt_seq;
        } else {
          status = Status::Corruption("missing admitted GC frontier VT");
        }
        break;
      }
      if (!status.ok()) break;
      if (vt.state == VtDecisionState::kAborted) continue;
      if (vt.state != VtDecisionState::kCommitted) {
        status = Status::Corruption("undecided VT inside GC admission floor");
        break;
      }
      status = ApplyVt(vt, pool_block_limit, release_fn);
      if (!status.ok()) break;
      applied_to_clean.push_back(std::move(vt));
      if (applied_to_clean.size() == kGcCheckpointVts) {
        status = flush_applied();
        if (!status.ok()) return status;
      }
    }
    const auto checkpoint = flush_applied();
    if (!checkpoint.ok()) return checkpoint;
    if (!status.ok()) return status;
    // Another owner may have checkpointed VTs but failed to delete staging
    // since this slot last checked its backlog.
    if (max_window == 0 || !cleaned_initial_backlog_ ||
        updated.scan_cursor_vt_seq > updated.admission_floor_vt_seq) {
      cleaned_initial_backlog_ = false;
      status = CleanScannedVts(updated);
      if (!status.ok()) return status;
      cleaned_initial_backlog_ = true;
    }
    return Status::OK();
  }
  return CasExhausted();
}

void HolderFloorTracker::ResetForPool(uint64_t pool_incarnation,
                                      int32_t slot_id) {
  std::lock_guard lock(mu_);
  const auto pool = std::make_pair(pool_incarnation, slot_id);
  if (pool_ == pool) return;
  pool_ = pool;
  published_floor_ = 0;
  pending_floor_ = 0;
  publishing_ = false;
}

bool HolderFloorTracker::TracksPool(uint64_t pool_incarnation,
                                    int32_t slot_id) const {
  std::lock_guard lock(mu_);
  return pool_ == std::make_pair(pool_incarnation, slot_id);
}

uint64_t HolderFloorTracker::PublishedFloor() const {
  std::lock_guard lock(mu_);
  return published_floor_;
}

uint64_t HolderFloorTracker::EffectiveFloor() const {
  std::lock_guard lock(mu_);
  return std::max(published_floor_, pending_floor_);
}

bool HolderFloorTracker::TryReservePendingFloor(
    uint64_t sampled_min_live_vt_seq, uint64_t* out_floor) {
  std::lock_guard lock(mu_);
  if (publishing_ || sampled_min_live_vt_seq <= published_floor_ ||
      sampled_min_live_vt_seq < pending_floor_) {
    return false;
  }
  pending_floor_ = sampled_min_live_vt_seq;
  publishing_ = true;
  *out_floor = pending_floor_;
  return true;
}

void HolderFloorTracker::OnFloorPublished(uint64_t floor) {
  std::lock_guard lock(mu_);
  published_floor_ = std::max(published_floor_, floor);
  if (pending_floor_ <= published_floor_) {
    pending_floor_ = 0;
    publishing_ = false;
  }
}

void HolderFloorTracker::OnFloorPublishFailed(uint64_t floor) {
  std::lock_guard lock(mu_);
  if (pending_floor_ == floor) publishing_ = false;
}

bool HolderFloorTracker::CanAdmitLocalVersion(
    uint64_t vt_seq, bool has_continuous_pin_or_op_hold) const {
  return has_continuous_pin_or_op_hold || vt_seq >= EffectiveFloor();
}

}  // namespace leveldb
