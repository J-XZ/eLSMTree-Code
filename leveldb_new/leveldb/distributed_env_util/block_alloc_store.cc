#include "distributed_env_util/block_alloc_store.h"

#include <charconv>
#include "distributed_env_util/const_value.h"
#include "util/crc32c.h"

namespace spdk_env {
using leveldb::Status;
using std::string;
using std::to_string;
using Op = ZkMultiOp;

Status RealBlockAllocZkBackend::EnsureParentPaths(
    const std::vector<string>& paths) {
  std::vector<string> full;
  for (const auto& path : paths) full.push_back(kZkRootNode + path);
  return client_->EnsureParentPaths(full);
}

Status RealBlockAllocZkBackend::GetNodeDataWithStat(const string& path,
                                                    string* data,
                                                    int32_t* version) {
  return client_->GetNodeDataSyncWithStat(path, data, version);
}

Status RealBlockAllocZkBackend::GetChildren(const string& path,
                                            std::vector<string>* children) {
  return client_->GetChildrenOfNodeSync(path, *children);
}

Status RealBlockAllocZkBackend::CreateNodeWithStat(const string& path,
                                                   const string& data,
                                                   int32_t* version) {
  return client_->CreateNodeSyncWithStat(path, data, version);
}

Status RealBlockAllocZkBackend::SetNodeDataWithVersion(const string& path,
                                                       const string& data,
                                                       int expected,
                                                       int32_t* version) {
  return client_->SetNodeDataSyncWithVersion(path, {data.begin(), data.end()},
                                             expected, version);
}

Status RealBlockAllocZkBackend::MultiSync(const std::vector<Op>& ops) {
  return client_->MultiSync(ops);
}

Status RealBlockAllocZkBackend::FencedMultiSyncWithVersion(
    const string& fence, int version, std::vector<Op> ops) {
  return client_->FencedMultiSyncWithVersion(fence, version, std::move(ops));
}

namespace {
const auto& fence = kBlobfsProxyBlockAllocEpochZkNode;

string Slot(uint64_t slot) {
  return kBlockAllocStateRootZkNode + "/slot_" + to_string(slot);
}

string Inc(uint64_t slot, uint64_t inc) {
  return Slot(slot) + "/inc_" + to_string(inc);
}

bool Number(std::string_view value, uint64_t* out) {
  const auto end = value.data() + value.size();
  const auto result = std::from_chars(value.data(), end, *out);
  return result.ec == std::errc() && result.ptr == end && *out != 0 &&
         value.front() != '0';
}

Status Required(Status s) {
  return s.IsNotFound() ? Status::Corruption("missing block allocation state")
                        : s;
}
}  // namespace

Status AcquireOwnerEpoch(BlockAllocZkBackend& zk, const string& payload,
                         uint64_t* epoch, int32_t* version) {
  auto s = zk.EnsureParentPaths(
      {kBlobfsProxyRootZkNode, kBlockAllocStateRootZkNode});
  if (!s.ok()) return s;
  string data;
  int32_t old = 0;
  s = zk.GetNodeDataWithStat(fence, &data, &old);
  uint64_t n = 0;
  const bool create = s.IsNotFound();
  if (!create) {
    if (!s.ok()) return s;
    if (!Number(std::string_view(data).substr(0, data.find('\n')), &n) ||
        n == UINT64_MAX || old < 0 || old == INT32_MAX)
      return Status::Corruption("invalid allocator epoch");
  }
  data = to_string(n + 1) + "\n" + payload;
  if (data.size() > BlockAllocStore::kMaxChunkBytes)
    return Status::InvalidArgument("owner payload too large");
  s = create ? zk.CreateNodeWithStat(fence, data, version)
             : zk.SetNodeDataWithVersion(fence, data, old, version);
  if (s.ok()) *epoch = n + 1;
  return s;
}

Status BlockAllocStore::PersistSlotMeta(uint64_t slot,
                                        const BlockAllocMetaPb& meta,
                                        int version) {
  const auto base = Inc(slot, meta.incarnation());
  return zk->FencedMultiSyncWithVersion(
      fence, version,
      {{Op::kCreate, Slot(slot), -1, {}},
       {Op::kCreate, base, -1, {}},
       {Op::kCreate, base + "/wal", -1, {}},
       {Op::kCreate, base + "/ckpt", -1, {}},
       {Op::kCreate, Slot(slot) + "/meta", -1, meta.SerializeAsString()}});
}

Status BlockAllocStore::Put(const string& path, const string& data,
                            int version) {
  string ignored;
  int32_t v = -1;
  auto s = zk->GetNodeDataWithStat(path, &ignored, &v);
  if (!s.ok() && !s.IsNotFound()) return s;
  return zk->FencedMultiSyncWithVersion(
      fence, version, {{s.ok() ? Op::kSet : Op::kCreate, path, v, data}});
}

Status BlockAllocStore::Stage(const string& prefix, uint64_t seq,
                              const string& bytes, bool checkpoint, int version,
                              string* header) {
  BlockAllocManifestPb m;
  m.set_seq(seq);
  m.set_crc(leveldb::crc32c::Value(bytes.data(), bytes.size()));
  m.set_total_bytes(bytes.size());
  if (!checkpoint && bytes.size() + 40 <= kMaxChunkBytes) {
    m.set_inline_data(bytes);
  } else {
    auto s = Put(prefix, {}, version);
    if (!s.ok()) return s;
    for (size_t i = 0; i < bytes.size(); i += kMaxChunkBytes) {
      s = Put(
          prefix + (checkpoint ? "/chunk_" : "/") + to_string(m.chunk_count()),
          bytes.substr(i, kMaxChunkBytes), version);
      if (!s.ok()) return s;
      m.set_chunk_count(m.chunk_count() + 1);
    }
  }
  *header = m.SerializeAsString();
  return Status::OK();
}

Status BlockAllocStore::Read(const string& prefix,
                             const BlockAllocManifestPb& m, string* bytes) {
  *bytes = m.inline_data();
  if (m.chunk_count()) {
    if (!bytes->empty() || !m.total_bytes() ||
        m.chunk_count() != 1 + (m.total_bytes() - 1) / kMaxChunkBytes)
      return Status::Corruption("invalid chunk count");
    for (uint64_t i = 0; i < m.chunk_count(); ++i) {
      string chunk;
      auto s = zk->GetNodeDataWithStat(prefix + to_string(i), &chunk, nullptr);
      if (!s.ok()) return Required(s);
      if (chunk.size() !=
          std::min<uint64_t>(kMaxChunkBytes, m.total_bytes() - bytes->size()))
        return Status::Corruption("invalid chunk length");
      bytes->append(chunk);
    }
  }
  if (bytes->size() != m.total_bytes() ||
      leveldb::crc32c::Value(bytes->data(), bytes->size()) != m.crc())
    return Status::Corruption("allocator checksum mismatch");
  return Status::OK();
}

Status BlockAllocStore::AppendWal(uint64_t slot, const BlockAllocMetaPb& meta,
                                  const string& record, int version) {
  const auto base = Inc(slot, meta.incarnation());
  const auto path = base + "/wal/" + to_string(meta.head());
  std::vector<Op> ops;
  if (meta.head() == 1 && meta.incarnation() > 1) {
    for (const auto& suffix : {"", "/wal", "/ckpt"})
      ops.push_back({Op::kCreate, base + suffix, -1, {}});
  }
  string header;
  auto s = Stage(path + "_c", meta.head(), record, false, version, &header);
  if (!s.ok()) return s;
  ops.push_back({Op::kCreate, path, -1, std::move(header)});
  ops.push_back({Op::kSet, Slot(slot) + "/meta", -1, meta.SerializeAsString()});
  return zk->FencedMultiSyncWithVersion(fence, version, std::move(ops));
}

Status BlockAllocStore::WriteCheckpoint(uint64_t slot, uint64_t inc,
                                        uint64_t seq, const string& snapshot,
                                        int version) {
  const auto base = Inc(slot, inc);
  string header;
  auto s = Stage(base + "/ckpt/" + to_string(seq), seq, snapshot, true, version,
                 &header);
  if (!s.ok()) return s;
  s = Put(base + "/ckpt_meta", header, version);
  if (!s.ok()) return s;
  const auto wal = base + "/wal";
  std::vector<string> children;
  s = zk->GetChildren(wal, &children);
  if (!s.ok()) return s;
  std::vector<Op> deletes;
  auto remove = [&](const string& path) {
    deletes.push_back({Op::kDelete, path, -1, {}});
    if (deletes.size() < 128) return Status::OK();
    auto status =
        zk->FencedMultiSyncWithVersion(fence, version, std::move(deletes));
    deletes.clear();
    return status;
  };
  for (const auto& child : children) {
    const bool chunks = child.ends_with("_c");
    uint64_t n;
    if (!Number(child.substr(0, child.size() - (chunks ? 2 : 0)), &n))
      return Status::Corruption("invalid WAL path");
    if (n > seq) continue;
    const auto path = wal + "/" + child;
    if (chunks) {
      std::vector<string> parts;
      s = zk->GetChildren(path, &parts);
      if (!s.ok()) return s;
      for (const auto& part : parts) {
        s = remove(path + "/" + part);
        if (!s.ok()) return s;
      }
    }
    s = remove(path);
    if (!s.ok()) return s;
  }
  if (deletes.empty()) return Status::OK();
  return zk->FencedMultiSyncWithVersion(fence, version, std::move(deletes));
}

Status BlockAllocStore::LoadSlotState(uint64_t slot, BlockAllocMetaPb* meta,
                                      string* snapshot,
                                      std::vector<string>* records) {
  string data;
  snapshot->clear();
  records->clear();
  auto s = zk->GetNodeDataWithStat(Slot(slot) + "/meta", &data, nullptr);
  if (!s.ok()) {
    if (!s.IsNotFound()) return s;
    std::vector<string> children;
    auto check = zk->GetChildren(Slot(slot), &children);
    if (check.IsNotFound()) return s;
    return check.ok() ? Status::Corruption("missing allocator meta") : check;
  }
  if (!meta->ParseFromString(data) || !meta->generation() ||
      !meta->incarnation() || !meta->block_count() ||
      meta->has_persistent_state() != (meta->head() != 0))
    return Status::Corruption("invalid allocator meta");
  const auto base = Inc(slot, meta->incarnation());
  uint64_t last = 0;
  BlockAllocManifestPb m;
  s = zk->GetNodeDataWithStat(base + "/ckpt_meta", &data, nullptr);
  if (s.ok()) {
    if (!m.ParseFromString(data) || !m.seq() || m.seq() > meta->head() ||
        !m.chunk_count())
      return Status::Corruption("invalid checkpoint manifest");
    last = m.seq();
    s = Read(base + "/ckpt/" + to_string(last) + "/chunk_", m, snapshot);
    if (!s.ok()) return s;
  } else if (!s.IsNotFound())
    return s;
  std::vector<string> children;
  s = zk->GetChildren(base + "/wal", &children);
  if (!s.ok()) return Required(s);
  std::vector<uint64_t> seqs;
  for (const auto& child : children) {
    if (child.ends_with("_c")) continue;
    uint64_t n;
    if (!Number(child, &n)) return Status::Corruption("invalid WAL sequence");
    if (n > last) seqs.push_back(n);
  }
  std::sort(seqs.begin(), seqs.end());
  for (auto n : seqs) {
    if (n != ++last) return Status::Corruption("WAL sequence gap");
    const auto path = base + "/wal/" + to_string(n);
    s = zk->GetNodeDataWithStat(path, &data, nullptr);
    if (!s.ok()) return Required(s);
    if (!m.ParseFromString(data) || m.seq() != n)
      return Status::Corruption("bad WAL");
    s = Read(path + "_c/", m, &records->emplace_back());
    if (!s.ok()) return s;
  }
  if (last != meta->head()) return Status::Corruption("WAL head mismatch");
  return Status::OK();
}

}  // namespace spdk_env
