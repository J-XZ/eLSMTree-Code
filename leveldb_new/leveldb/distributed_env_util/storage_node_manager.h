#pragma once

#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_subvolume.h"
#include "spdk/blob.h"
#include "spdk/blobfs.h"
#include <absl/functional/any_invocable.h>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace spdk_env {

using BlobfsWriterId = spdk_file_writer;

int ConvertBlobfsClustersToParent(const std::vector<uint64_t>& child_clusters,
                                  const BlobfsSubvolume& subvolume,
                                  std::vector<uint64_t>* parent_clusters);

class StorageNodeFsMetaManager {
 public:
  bool SetBlobfsSubvolume(const BlobfsSubvolume& subvolume);

  const std::string& SpdkBdevName() const { return subvolume_.bdev; }

  uint32_t PartitionIndex() const { return subvolume_.index; }

 private:
  friend class BlobfsFileEnvServer;

#ifdef ELSM_FAULT_INJECTION
  int64_t fault_slot_ = -1;
#endif
  std::string name_{};
  spdk_bs_dev* bs_dev_ptr_{nullptr};
  int meta_core_{-1};
  spdk_filesystem* fs_ptr_{nullptr};
  BlobfsSubvolume subvolume_{};

  void CreateFileAsync_(
      std::string file_name, uint64_t size_bytes,
      std::optional<BlobfsWriterId> writer,
      absl::AnyInvocable<void(int, BlobfsDistributedFileMeta&&)> completion);
  int CreateFileSync_(const std::string& file_name,
                      BlobfsDistributedFileMeta& file, uint64_t size_bytes,
                      std::optional<BlobfsWriterId> writer);

  int ResizeFileSync_(const std::string& file_name, uint64_t new_size,
                      BlobfsDistributedFileMeta& file,
                      uint64_t* previous_physical_size = nullptr);

  void DeleteFileAsync_(std::string file_name, bool stat_first,
#ifdef ELSM_FAULT_INJECTION
                        bool rpc_delete,
#endif
                        absl::AnyInvocable<void(int, uint64_t)> completion);
  int DeleteFileSync_(const std::string& file_name);

  void GetFileStatSync_(const std::string& file_name, spdk_file_stat& stat);

  int GetFileClustersSync_(const std::string& file_name,
                           std::vector<uint64_t>* clusters,
                           uint64_t* size = nullptr,
                           std::optional<BlobfsWriterId>* writer = nullptr);

  struct ListedBlobfsFile {
    std::string name;
    uint64_t size = 0;
    std::optional<BlobfsWriterId> writer;
  };
  std::vector<ListedBlobfsFile> ListFilesWithSizeSync_(
      std::vector<std::string>* pending = nullptr);
};

}  // namespace spdk_env
