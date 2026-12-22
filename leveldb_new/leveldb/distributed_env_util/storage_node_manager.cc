#include "util/fault_injection.h"
#include "distributed_env_util/storage_node_manager.h"
#include "distributed_env_util/calculate_byte_static.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/send_request_to_core.h"
#include "spdk/blobfs.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace spdk_env {
namespace {

void CopyFileClusters(spdk_file* file, std::vector<uint64_t>* out) {
  uint64_t* clusters = nullptr;
  uint64_t count = 0;
  spdk_file_get_clusters(file, &clusters, &count);
  if (count == 0) {
    out->clear();
  } else {
    out->assign(clusters, clusters + count);
  }
}

}  // namespace

int ConvertBlobfsClustersToParent(const std::vector<uint64_t>& child_clusters,
                                  const BlobfsSubvolume& subvolume,
                                  std::vector<uint64_t>* parent_clusters) {
  if (parent_clusters == nullptr) {
    return -EINVAL;
  }
  parent_clusters->clear();
  if (subvolume.block_len == 0 ||
      kBlobfsLayoutClusterBytes % subvolume.block_len != 0 ||
      subvolume.num_blocks == 0) {
    return -EINVAL;
  }
  const uint64_t lba_per_cluster =
      kBlobfsLayoutClusterBytes / subvolume.block_len;
  parent_clusters->reserve(child_clusters.size());
  for (const uint64_t child : child_clusters) {
    if (child % lba_per_cluster != 0 || child > subvolume.num_blocks ||
        lba_per_cluster > subvolume.num_blocks - child) {
      parent_clusters->clear();
      return -ERANGE;
    }
    if (child > UINT64_MAX - subvolume.offset_blocks) {
      parent_clusters->clear();
      return -EOVERFLOW;
    }
    parent_clusters->push_back(subvolume.offset_blocks + child);
  }
  return 0;
}

bool StorageNodeFsMetaManager::SetBlobfsSubvolume(
    const BlobfsSubvolume& subvolume) {
  if (subvolume.parent.empty() || subvolume.bdev.empty() ||
      subvolume.parent != name_ || subvolume.block_len == 0 ||
      subvolume.num_blocks == 0 ||
      kBlobfsLayoutClusterBytes % subvolume.block_len != 0) {
    return false;
  }
  const uint64_t lba_per_cluster =
      kBlobfsLayoutClusterBytes / subvolume.block_len;
  if (subvolume.num_blocks % lba_per_cluster != 0 ||
      subvolume.offset_blocks > UINT64_MAX - subvolume.num_blocks) {
    return false;
  }
  if (bs_dev_ptr_ != nullptr &&
      (bs_dev_ptr_->blocklen != subvolume.block_len ||
       subvolume.num_blocks > bs_dev_ptr_->blockcnt)) {
    return false;
  }
  subvolume_ = subvolume;
  return true;
}

void StorageNodeFsMetaManager::CreateFileAsync_(
    std::string file_name, uint64_t size_bytes,
    std::optional<BlobfsWriterId> writer,
    absl::AnyInvocable<void(int, BlobfsDistributedFileMeta&&)> completion) {
  struct CreateFileArg {
    StorageNodeFsMetaManager* manager;
    std::string file_name;
    uint64_t size_bytes;
    std::optional<BlobfsWriterId> writer;
    absl::AnyInvocable<void(int, BlobfsDistributedFileMeta&&)> completion;
    BlobfsDistributedFileMeta meta;
#ifdef ELSM_FAULT_INJECTION
    fault_injection::BlobfsOperation operation{
        manager->PartitionIndex(), manager->fault_slot_, file_name, false};
#endif
  };

  auto start = [](void* raw) {
    auto* args = static_cast<CreateFileArg*>(raw);
    auto* manager = args->manager;
    auto finish = [](void* ctx, int rc) {
      std::unique_ptr<CreateFileArg> args(static_cast<CreateFileArg*>(ctx));
#ifdef ELSM_FAULT_INJECTION
      elsm_blobfs_swap_operation(nullptr);
#endif
      if (rc == 0) {
        args->meta.SetFileName(args->file_name);
        args->meta.file_size_ = args->size_bytes;
        args->meta.current_used_size_ = 0;
        args->meta.storage_node_name_ = args->manager->name_;
      }
      args->completion(rc, std::move(args->meta));
    };

    if (!manager->bs_dev_ptr_ ||
        manager->bs_dev_ptr_->blocklen != manager->subvolume_.block_len) {
      finish(args, -EINVAL);
      return;
    }
#ifdef ELSM_FAULT_INJECTION
    elsm_blobfs_swap_operation(&args->operation);
#endif
    spdk_fs_create_file_ext_async(
        manager->fs_ptr_, args->file_name.c_str(), args->size_bytes,
        args->writer ? &*args->writer : nullptr,
        [](void* ctx, const uint64_t* clusters, uint64_t count) {
          auto* args = static_cast<CreateFileArg*>(ctx);
          if (count == 0) return -EIO;
          const std::vector<uint64_t> raw_clusters(clusters, clusters + count);
          return ConvertBlobfsClustersToParent(raw_clusters,
                                               args->manager->subvolume_,
                                               &args->meta.cluster_list_);
        },
        finish, args);
  };

  auto* args = new CreateFileArg{
      this,
      std::move(file_name),
      size_bytes == 0 ? BlobfsInitialFileSizeBytes(0) : size_bytes,
      writer,
      std::move(completion),
      {}};
  DispatchOnCore(meta_core_, start, args);
}

int StorageNodeFsMetaManager::CreateFileSync_(
    const std::string& file_name, BlobfsDistributedFileMeta& file,
    uint64_t size_bytes, std::optional<BlobfsWriterId> writer) {
  FileSyncResult result(meta_core_);
  CreateFileAsync_(file_name, size_bytes, writer,
                   [&file, &result](int rc, BlobfsDistributedFileMeta&& meta) {
                     if (rc == 0) {
                       file.SetFileName(meta.GetFileName());
                       file.file_size_ = meta.file_size_;
                       file.current_used_size_ = 0;
                       file.storage_node_name_ =
                           std::move(meta.storage_node_name_);
                       file.cluster_list_ = std::move(meta.cluster_list_);
                     } else {
                       file.cluster_list_.clear();
                     }
                     result.Complete(rc);
                   });
  return result.Wait();
}

void StorageNodeFsMetaManager::DeleteFileAsync_(
    std::string file_name, bool stat_first,
#ifdef ELSM_FAULT_INJECTION
    bool rpc_delete,
#endif
    absl::AnyInvocable<void(int, uint64_t)> completion) {
  struct DeleteFileArg {
    StorageNodeFsMetaManager* manager;
    std::string file_name;
    bool stat_first;
#ifdef ELSM_FAULT_INJECTION
    bool rpc_delete;
#endif
    absl::AnyInvocable<void(int, uint64_t)> completion;
    uint64_t size = 0;
#ifdef ELSM_FAULT_INJECTION
    fault_injection::BlobfsOperation operation{
        manager->PartitionIndex(), manager->fault_slot_, file_name, true};
#endif

    void Delete() {
#ifdef ELSM_FAULT_INJECTION
      if (rpc_delete) elsm_blobfs_swap_operation(&operation);
#endif
      spdk_fs_delete_file_async(
          manager->fs_ptr_, file_name.c_str(),
          [](void* raw, int rc) {
            std::unique_ptr<DeleteFileArg> args(
                static_cast<DeleteFileArg*>(raw));
#ifdef ELSM_FAULT_INJECTION
            elsm_blobfs_swap_operation(nullptr);
            if (args->rpc_delete && rc == 0) {
              ELSM_FAULT_POINT("blobfs_delete_after_blobfs_before_reply",
                               args->manager->PartitionIndex(),
                               args->manager->fault_slot_, args->file_name);
            }
#endif
            if (rc != 0 && rc != -ENOENT) {
              thread_safe_print::ThreadSafePrintLineToStdErr(
                  "Error deleting file: ", args->file_name, " status=", rc);
            }
            if (rc == 0) {
              auto* pending = args.release();
              spdk_fs_file_stat_async(
                  pending->manager->fs_ptr_, pending->file_name.c_str(),
                  [](void* raw, spdk_file_stat*, int status) {
                    std::unique_ptr<DeleteFileArg> args(
                        static_cast<DeleteFileArg*>(raw));
                    args->completion(status == -ENOENT ? 0 : -EBUSY,
                                     args->size);
                  },
                  pending);
            } else {
              args->completion(rc, args->size);
            }
          },
          this);
    }
  };

  auto start = [](void* raw) {
    auto* args = static_cast<DeleteFileArg*>(raw);
    if (args->stat_first) {
      spdk_fs_file_stat_async(
          args->manager->fs_ptr_, args->file_name.c_str(),
          [](void* raw, struct spdk_file_stat* stat, int rc) {
            auto* args = static_cast<DeleteFileArg*>(raw);
            if (rc == 0) args->size = stat->size;
            args->Delete();
          },
          args);
    } else {
      args->Delete();
    }
  };

  auto* args = new DeleteFileArg{this, std::move(file_name), stat_first,
#ifdef ELSM_FAULT_INJECTION
                                 rpc_delete,
#endif
                                 std::move(completion)};
  DispatchOnCore(meta_core_, start, args);
}

int StorageNodeFsMetaManager::DeleteFileSync_(const std::string& file_name) {
  FileSyncResult result(meta_core_);
  DeleteFileAsync_(file_name, false,
#ifdef ELSM_FAULT_INJECTION
                   false,
#endif
                   [&result](int rc, uint64_t) { result.Complete(rc); });
  return result.Wait();
}

int StorageNodeFsMetaManager::ResizeFileSync_(
    const std::string& file_name, uint64_t new_size,
    BlobfsDistributedFileMeta& file, uint64_t* previous_physical_size) {
  if (bs_dev_ptr_ == nullptr || bs_dev_ptr_->blocklen != subvolume_.block_len) {
    file.cluster_list_.clear();
    return -EINVAL;
  }
  std::vector<uint64_t> raw_clusters;
  struct ResizeFileArg {
    uint64_t new_size;
    uint64_t* previous_physical_size;
    std::vector<uint64_t>& clusters;
    FileSyncResult* result = nullptr;
    spdk_file* file = nullptr;
    int truncate_rc = 0;
  } args{new_size, previous_physical_size, raw_clusters};
  const int rc = RunOnCoreAsyncResult(meta_core_, [&](FileSyncResult& result) {
    args.result = &result;
    spdk_fs_open_file_async(
        fs_ptr_, file_name.c_str(), 0,
        [](void* ctx, spdk_file* file, int open_rc) {
          auto* args = static_cast<ResizeFileArg*>(ctx);
          if (open_rc != 0) {
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "Error opening file: ", open_rc);
            args->result->Complete(open_rc);
            return;
          }
          args->file = file;
          if (args->previous_physical_size) {
            const auto physical_size = spdk_file_get_length(file);
            *args->previous_physical_size = physical_size;
            args->new_size = std::max(args->new_size, physical_size);
          }
          spdk_file_truncate_async(
              file, args->new_size,
              [](void* ctx, int truncate_rc) {
                auto* args = static_cast<ResizeFileArg*>(ctx);
                args->truncate_rc = truncate_rc;
                if (truncate_rc != 0) {
                  thread_safe_print::ThreadSafePrintLineToStdErr(
                      "Error resizing file: ", truncate_rc);
                } else {
                  CopyFileClusters(args->file, &args->clusters);
                }
                spdk_file_close_async(
                    args->file,
                    [](void* ctx, int close_rc) {
                      auto* args = static_cast<ResizeFileArg*>(ctx);
                      if (close_rc != 0) {
                        thread_safe_print::ThreadSafePrintLineToStdErr(
                            "Error closing file: ", close_rc);
                      }
                      args->result->Complete(args->truncate_rc != 0
                                                 ? args->truncate_rc
                                                 : close_rc);
                    },
                    args);
              },
              args);
        },
        &args);
  });
  if (rc != 0) {
    file.cluster_list_.clear();
    return rc;
  }
  if (new_size != 0 && raw_clusters.empty()) {
    file.cluster_list_.clear();
    return -EIO;
  }
  const int convert_rc = ConvertBlobfsClustersToParent(raw_clusters, subvolume_,
                                                       &file.cluster_list_);
  if (convert_rc != 0) {
    return convert_rc;
  }
  file.file_size_ = args.new_size;
  return 0;
}

void StorageNodeFsMetaManager::GetFileStatSync_(const std::string& file_name,
                                                spdk_file_stat& stat) {
  struct StatArg {
    spdk_file_stat& stat;
    FileSyncResult* result = nullptr;
  } args{stat};
  RunOnCoreAsyncResult(meta_core_, [&](FileSyncResult& result) {
    args.result = &result;
    spdk_fs_file_stat_async(
        fs_ptr_, file_name.c_str(),
        [](void* ctx, struct spdk_file_stat* stat, int rc) {
          auto* args = static_cast<StatArg*>(ctx);
          args->stat = rc == 0 ? *stat : spdk_file_stat{};
          args->result->Complete(rc);
        },
        &args);
  });
}

int StorageNodeFsMetaManager::GetFileClustersSync_(
    const std::string& file_name, std::vector<uint64_t>* clusters,
    uint64_t* size, std::optional<BlobfsWriterId>* writer) {
  if (clusters == nullptr) {
    return -EINVAL;
  }
  if (bs_dev_ptr_ == nullptr || bs_dev_ptr_->blocklen != subvolume_.block_len) {
    clusters->clear();
    return -EINVAL;
  }
  std::vector<uint64_t> raw_clusters;
  struct GetClustersArg {
    uint64_t* size;
    std::optional<BlobfsWriterId>* writer;
    std::vector<uint64_t>& clusters;
    FileSyncResult* result = nullptr;
  } args{size, writer, raw_clusters};
  const int rc = RunOnCoreAsyncResult(meta_core_, [&](FileSyncResult& result) {
    args.result = &result;
    spdk_fs_open_file_async(
        fs_ptr_, file_name.c_str(), 0,
        [](void* ctx, spdk_file* file, int open_rc) {
          auto* args = static_cast<GetClustersArg*>(ctx);
          if (open_rc != 0 || file == nullptr) {
            args->result->Complete(open_rc != 0 ? open_rc : -EIO);
            return;
          }
          if (args->size) *args->size = spdk_file_get_length(file);
          if (args->writer) {
            const auto* writer = spdk_file_get_writer(file);
            *args->writer = writer ? std::optional{*writer} : std::nullopt;
          }
          CopyFileClusters(file, &args->clusters);
          spdk_file_close_async(file, FileSyncResult::CompleteFromCallback,
                                args->result);
        },
        &args);
  });
  if (rc != 0) {
    clusters->clear();
    return rc;
  }
  return ConvertBlobfsClustersToParent(raw_clusters, subvolume_, clusters);
}

std::vector<StorageNodeFsMetaManager::ListedBlobfsFile>
StorageNodeFsMetaManager::ListFilesWithSizeSync_(
    std::vector<std::string>* pending) {
  std::vector<ListedBlobfsFile> files;
  RunOnCoreSync(meta_core_, [&] {
    if (pending) {
      spdk_fs_foreach_pending_delete(
          fs_ptr_,
          [](void* ctx, const char* name) {
            static_cast<std::vector<std::string>*>(ctx)->emplace_back(name);
          },
          pending);
    }
    for (auto* file = spdk_fs_iter_first(fs_ptr_); file != nullptr;
         file = spdk_fs_iter_next(file)) {
      if (const char* name = spdk_file_get_name(file)) {
        const auto* writer = spdk_file_get_writer(file);
        files.push_back({name, spdk_file_get_length(file),
                         writer ? std::optional{*writer} : std::nullopt});
      }
    }
  });
  return files;
}

}  // namespace spdk_env
