#pragma once

#include "distributed_env_util/blobfs_layout.h"

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <vector>

namespace spdk_env {

struct BlobfsSubvolume {
  std::string parent;
  std::string bdev;
  uint32_t index = 0;
  uint32_t block_len = 0;
  uint64_t offset_blocks = 0;
  uint64_t num_blocks = 0;
};

bool ListBlobfsSubvolumes(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    std::vector<BlobfsSubvolume>* subvolumes, std::string* error);

bool ListBlobfsMemberSubvolumes(const BlobfsLayoutMember& member,
                                uint32_t partition_count,
                                std::vector<BlobfsSubvolume>* subvolumes,
                                std::string* error);

bool PrepareBlobfsParentSubvolumes(const BlobfsLayoutMember& member,
                                   uint32_t partition_count,
                                   std::vector<BlobfsSubvolume>* subvolumes,
                                   std::string* error);

bool PrepareBlobfsSubvolumes(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    bool require_all_parents, std::vector<BlobfsSubvolume>* subvolumes,
    std::string* error);

using BlobfsSubvolumeDetectCallback =
    std::function<void(int fserrno, const std::string& error)>;

void DetectBlobfsSubvolumes(const std::vector<BlobfsSubvolume>& subvolumes,
                            BlobfsSubvolumeDetectCallback done);

}  // namespace spdk_env
