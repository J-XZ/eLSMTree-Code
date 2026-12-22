#include "distributed_env_util/blobfs_distributed_file.h"
#include <algorithm>
#include <cstdint>
#include <cstring>

namespace spdk_env {
namespace {
constexpr uint64_t kMaxDecodedClusters = 1u << 20;
}  // namespace

std::vector<char> BlobfsDistributedFileMeta::EncodeMeta() const {
  std::vector<char> ret;
  ret.reserve(sizeof(current_used_size_) + sizeof(file_size_) +
              sizeof(uint64_t) + sizeof(uint64_t) * cluster_list_.size() +
              storage_node_name_.size() + 1 + sizeof(wal_owner_));

  ret.insert(ret.end(), reinterpret_cast<const char*>(&current_used_size_),
             reinterpret_cast<const char*>(&current_used_size_) +
                 sizeof(current_used_size_));

  ret.insert(ret.end(), reinterpret_cast<const char*>(&file_size_),
             reinterpret_cast<const char*>(&file_size_) + sizeof(file_size_));

  uint64_t cluster_list_size = cluster_list_.size();
  ret.insert(ret.end(), reinterpret_cast<char*>(&cluster_list_size),
             reinterpret_cast<char*>(&cluster_list_size) + sizeof(uint64_t));

  for (auto& cluster : cluster_list_) {
    ret.insert(ret.end(), reinterpret_cast<const char*>(&cluster),
               reinterpret_cast<const char*>(&cluster) + sizeof(uint64_t));
  }
  ret.insert(ret.end(), storage_node_name_.begin(), storage_node_name_.end());
  ret.insert(ret.end(), '\0');

  ret.insert(ret.end(), reinterpret_cast<const char*>(&wal_owner_),
             reinterpret_cast<const char*>(&wal_owner_) + sizeof(wal_owner_));
  return ret;
}

bool BlobfsDistributedFileMeta::DecodeFrom(char const* data, int value_len) {
  Clear();
  if (data == nullptr || value_len < 0) {
    return false;
  }
  const auto n = static_cast<uint64_t>(value_len);
  uint64_t offset = 0;
  auto fail = [this] {
    Clear();
    return false;
  };
  auto read_u64 = [&](uint64_t* out) -> bool {
    if (offset + sizeof(uint64_t) > n) {
      return false;
    }
    std::memcpy(out, data + offset, sizeof(uint64_t));
    offset += sizeof(uint64_t);
    return true;
  };

  if (!read_u64(&current_used_size_) || !read_u64(&file_size_)) {
    return fail();
  }
  uint64_t cluster_list_size = 0;
  if (!read_u64(&cluster_list_size) ||
      cluster_list_size > kMaxDecodedClusters) {
    return fail();
  }
  if (offset + cluster_list_size * sizeof(uint64_t) > n) {
    return fail();
  }
  cluster_list_.resize(cluster_list_size);
  for (auto& cluster : cluster_list_) {
    std::memcpy(&cluster, data + offset, sizeof(uint64_t));
    offset += sizeof(uint64_t);
  }

  auto read_string = [&](std::string& out) {
    const char* start = data + offset;
    const auto* nul = static_cast<const char*>(
        std::memchr(start, '\0', static_cast<size_t>(n - offset)));
    if (nul == nullptr) return false;
    out.assign(start, nul);
    offset += out.size() + 1;
    return true;
  };
  if (!read_string(storage_node_name_) || offset + sizeof(wal_owner_) != n) {
    return fail();
  }
  std::memcpy(&wal_owner_, data + offset, sizeof(wal_owner_));
  if (!HasCompleteBlobfsMeta()) {
    return fail();
  }
  return true;
}

void BlobfsDistributedFileMeta::Clear() {
  current_used_size_ = 0;
  file_size_ = 0;
#ifdef ELSMTREE_BLOB_META
  create_rpc_ns_ = 0;
#endif
  cluster_list_.clear();
  storage_node_name_ = "";
  dirty_ = false;
  file_name_ = "";
  which_copy_ = -1;
  actual_partition_ = -1;
  zk_version_ = -1;
  pool_ready_version_ = -1;
  wal_owner_ = UNKNOWN_WHICH_CLIENT;
}
BlobfsDistributedFileMeta::BlobfsDistributedFileMeta(
    BlobfsDistributedFileMeta&& other) noexcept
    : current_used_size_(other.current_used_size_),
      file_size_(other.file_size_),
#ifdef ELSMTREE_BLOB_META
      create_rpc_ns_(other.create_rpc_ns_),
#endif
      cluster_list_(std::move(other.cluster_list_)),
      storage_node_name_(std::move(other.storage_node_name_)),
      file_name_(std::move(other.file_name_)),
      which_copy_(other.which_copy_),
      actual_partition_(other.actual_partition_),
      zk_version_(other.zk_version_),
      pool_ready_version_(other.pool_ready_version_),
      dirty_(other.dirty_),
      wal_owner_(other.wal_owner_) {
  other.Clear();
}

leveldb::Status MergeReservedBlobfsMeta(
    BlobfsDistributedFileMeta& file_meta,
    const BlobfsDistributedFileMeta& decoded, uint64_t target_size) {
  const auto& name = file_meta.GetFileName();
  const auto& old_clusters = file_meta.GetClusterList();
  const auto& new_clusters = decoded.GetClusterList();
  if (!decoded.HasCompleteBlobfsMeta() || file_meta.GetWhichCopy() < 0 ||
      decoded.GetWhichCopy() != file_meta.GetWhichCopy() ||
      decoded.GetActualPartition() < 0 ||
      decoded.GetActualPartition() != file_meta.GetActualPartition() ||
      decoded.GetZkVersion() < file_meta.GetZkVersion() ||
      (decoded.GetWhichClient() != UNKNOWN_WHICH_CLIENT &&
       file_meta.GetWhichClient() != UNKNOWN_WHICH_CLIENT &&
       decoded.GetWhichClient() != file_meta.GetWhichClient()) ||
      decoded.GetFileSize() < file_meta.GetFileSize() ||
      (decoded.GetZkVersion() < 0) != (file_meta.GetZkVersion() < 0) ||
      decoded.GetStorageNodeName() != file_meta.GetStorageNodeName() ||
      decoded.GetFileSize() < target_size ||
      old_clusters.size() > new_clusters.size() ||
      !std::equal(old_clusters.begin(), old_clusters.end(),
                  new_clusters.begin())) {
    return leveldb::Status::Corruption("ReserveFilePb invalid metadata", name);
  }
  const bool was_dirty = file_meta.IsDirty();
  const auto used =
      std::max(file_meta.GetCurrentUsedSize(), decoded.GetCurrentUsedSize());
  const auto client = file_meta.GetWhichClient() == UNKNOWN_WHICH_CLIENT
                          ? decoded.GetWhichClient()
                          : file_meta.GetWhichClient();
  file_meta.SetClusterList(new_clusters);
  file_meta.SetFileSize(decoded.GetFileSize());
  file_meta.SetStorageNodeName(decoded.GetStorageNodeName());
  file_meta.SetActualPartition(decoded.GetActualPartition());
  file_meta.SetZkVersion(decoded.GetZkVersion());
  file_meta.SetCurrentUsedSize(used);
  file_meta.SetWhichClient(client);
  if (!was_dirty && used == decoded.GetCurrentUsedSize() &&
      client == decoded.GetWhichClient()) {
    file_meta.SetClean();
  }
  return leveldb::Status::OK();
}

leveldb::Status PutFileMetaWithOps(
    BlobfsDistributedFileMeta& file_meta,
    const std::function<leveldb::Status(const std::vector<char>&, int32_t,
                                        int32_t*)>& conditional_set,
    const std::function<leveldb::Status(BlobfsDistributedFileMeta*)>&
        stat_get) {
  if (!file_meta.IsDirty()) return leveldb::Status::OK();
  const auto& name = file_meta.GetFileName();

  if (file_meta.GetWhichCopy() < 0 || file_meta.GetActualPartition() < 0 ||
      file_meta.GetZkVersion() < 0 || !file_meta.HasCompleteBlobfsMeta()) {
    return leveldb::Status::InvalidArgument(
        "PutFileMeta invalid published file", name);
  }
  constexpr int kMaxAttempts = 8;
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    int32_t version = -1;
    auto status = conditional_set(file_meta.EncodeMeta(),
                                  file_meta.GetZkVersion(), &version);
    if (status.ok()) {
      if (version < 0) {
        return leveldb::Status::Corruption("PutFileMeta invalid new version",
                                           name);
      }
      file_meta.SetZkVersion(version);
      file_meta.SetClean();
      return status;
    }
    if (!status.IsAborted() || status.message() == "compute instance fenced")
      return status;

    BlobfsDistributedFileMeta latest;
    status = stat_get(&latest);
    if (!status.ok()) return status;
    const auto merged =
        MergeReservedBlobfsMeta(file_meta, latest, file_meta.GetFileSize());
    if (!merged.ok()) {
      return leveldb::Status::Corruption(
          "PutFileMeta invalid latest allocation", name);
    }
    const auto client = file_meta.GetWhichClient();
    if (latest.GetCurrentUsedSize() >= file_meta.GetCurrentUsedSize() &&
        (client == UNKNOWN_WHICH_CLIENT || latest.GetWhichClient() == client)) {
      file_meta.SetCurrentUsedSize(latest.GetCurrentUsedSize());
      file_meta.SetWhichClient(latest.GetWhichClient());
      file_meta.SetClean();
      return leveldb::Status::OK();
    }
  }
  return leveldb::Status::IOError("PutFileMeta exhausted retry budget", name);
}
}  // namespace spdk_env
