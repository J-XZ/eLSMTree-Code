#pragma once

#include "elsmtree_ha_probe.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "leveldb/status.h"
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace spdk_env {

#define UNKNOWN_WHICH_CLIENT -2

class BlobfsDistributedFileMeta {
 public:
  BlobfsDistributedFileMeta() = default;
  BlobfsDistributedFileMeta(const BlobfsDistributedFileMeta& other) = default;
  BlobfsDistributedFileMeta(BlobfsDistributedFileMeta&& other) noexcept;

  friend class StorageNodeFsMetaManager;

  BlobfsDistributedFileMeta& operator=(const BlobfsDistributedFileMeta&) =
      default;

  void Clear();

  std::vector<char> EncodeMeta() const;

  bool DecodeFrom(char const* data, int value_len);

  inline void SetClean() { dirty_ = false; }

  inline void SetCurrentUsedSize(uint64_t size) {
    if (current_used_size_ != size) {
      current_used_size_ = size;
      dirty_ = true;
    }
  }

  inline void SetFileSize(uint64_t size) {
    if (file_size_ != size) {
      file_size_ = size;
      dirty_ = true;
    }
  }

  inline void SetClusterList(const std::vector<uint64_t>& list) {
    cluster_list_ = list;
    actual_partition_ = -1;
    dirty_ = true;
  }

  inline void SetStorageNodeName(const std::string& name) {
    storage_node_name_ = name;
    actual_partition_ = -1;
    dirty_ = true;
  }

  [[nodiscard]] inline uint64_t GetCurrentUsedSize() const {
    return current_used_size_;
  }

  [[nodiscard]] inline uint64_t GetFileSize() const { return file_size_; }

  [[nodiscard]] inline const std::vector<uint64_t>& GetClusterList() const {
    return cluster_list_;
  }

  [[nodiscard]] inline const std::string& GetStorageNodeName() const {
    return storage_node_name_;
  }

  [[nodiscard]] inline bool IsDirty() const { return dirty_; }

  [[nodiscard]] inline const std::string& GetFileName() const {
    return file_name_;
  }

  inline void SetFileName(std::string_view name) { file_name_ = name; }
  [[nodiscard]] inline int GetWhichCopy() const { return which_copy_; }
  inline void SetWhichCopy(int which_copy) {
    if (which_copy_ != which_copy) {
      which_copy_ = which_copy;
      actual_partition_ = -1;
    }
  }
  [[nodiscard]] inline int32_t GetActualPartition() const {
    return actual_partition_;
  }
  inline void SetActualPartition(int32_t partition) {
    actual_partition_ = partition;
  }
  inline void SetWhichClient(int64_t which_client) {
    wal_owner_ = which_client;
    dirty_ = true;
  }

  [[nodiscard]] inline int64_t GetWhichClient() const { return wal_owner_; }

  int32_t GetZkVersion() const { return zk_version_; }
  void SetZkVersion(int32_t version) { zk_version_ = version; }
  int32_t GetPoolReadyVersion() const { return pool_ready_version_; }
  void SetPoolReadyVersion(int32_t version) { pool_ready_version_ = version; }

#ifdef ELSMTREE_BLOB_META
  void SetCreateRpcNs(uint64_t ns) { create_rpc_ns_ = ns; }
  uint64_t GetCreateRpcNs() const { return create_rpc_ns_; }
#endif

  [[nodiscard]] inline bool HasCompleteBlobfsMeta() const {
    return !cluster_list_.empty() && file_size_ != 0 &&
           !storage_node_name_.empty() && current_used_size_ <= file_size_;
  }

 private:
  uint64_t current_used_size_ = 0;
  uint64_t file_size_ = 0;
#ifdef ELSMTREE_BLOB_META
  uint64_t create_rpc_ns_{0};
#endif
  std::vector<uint64_t> cluster_list_;
  std::string storage_node_name_;
  std::string file_name_;

  int which_copy_ = -1;
  int32_t actual_partition_ = -1;
  int32_t zk_version_ = -1;
  int32_t pool_ready_version_ = -1;
  bool dirty_ = false;
  int64_t wal_owner_ = UNKNOWN_WHICH_CLIENT;
};

leveldb::Status MergeReservedBlobfsMeta(
    BlobfsDistributedFileMeta& file_meta,
    const BlobfsDistributedFileMeta& decoded, uint64_t target_size);

leveldb::Status PutFileMetaWithOps(
    BlobfsDistributedFileMeta& file_meta,
    const std::function<leveldb::Status(const std::vector<char>&, int32_t,
                                        int32_t*)>& conditional_set,
    const std::function<leveldb::Status(BlobfsDistributedFileMeta*)>& stat_get);

inline void BlobfsDistributedFileMeta2BlobfsDistributedFileMetaPb(
    const BlobfsDistributedFileMeta& meta,
    MakeAndRegisterWritableFilePbReply* pb) {
  pb->set_current_used_size(meta.GetCurrentUsedSize());
  pb->set_file_size(meta.GetFileSize());
  pb->set_storage_node_name(meta.GetStorageNodeName());
  pb->set_file_name(meta.GetFileName());
  pb->set_which_copy(meta.GetWhichCopy());
  pb->set_zk_version(meta.GetZkVersion());
  pb->set_pool_ready_version(meta.GetPoolReadyVersion());
#ifdef ELSMTREE_BLOB_META
  pb->set_create_rpc_ns(meta.GetCreateRpcNs());
#endif
  pb->set_which_client(meta.GetWhichClient());
  for (const auto c : meta.GetClusterList()) {
    pb->add_cluster_list(c);
  }
}

inline void BlobfsDistributedFileMetaPb2BlobfsDistributedFileMeta(
    const MakeAndRegisterWritableFilePbReply& pb,
    BlobfsDistributedFileMeta* meta) {
  meta->SetCurrentUsedSize(pb.current_used_size());
  meta->SetFileSize(pb.file_size());
  meta->SetStorageNodeName(pb.storage_node_name());
  meta->SetFileName(pb.file_name());
  meta->SetWhichCopy(pb.which_copy());
  meta->SetZkVersion(pb.zk_version());
  meta->SetPoolReadyVersion(pb.pool_ready_version());
#ifdef ELSMTREE_BLOB_META
  meta->SetCreateRpcNs(pb.create_rpc_ns());
#endif
  meta->SetWhichClient(pb.which_client());

  std::vector<uint64_t> cluster_list;
  cluster_list.reserve(pb.cluster_list_size());
  auto cluster_list_size = pb.cluster_list_size();
  for (int i = 0; i < cluster_list_size; ++i) {
    auto c = pb.cluster_list(i);
    cluster_list.push_back(c);
  }
  meta->SetClusterList(cluster_list);
  meta->SetClean();
}

}  // namespace spdk_env
