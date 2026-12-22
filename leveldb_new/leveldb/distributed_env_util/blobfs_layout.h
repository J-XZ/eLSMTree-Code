#pragma once

#include "elsmtree_blobfs_geometry.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace spdk_env {

inline constexpr uint32_t kBlobfsLayoutClusterBytes =
    ELSMTREE_BLOBFS_CLUSTER_BYTES;

struct LargeBinaryPath {
  uint64_t slot;
  std::string bdev;
  uint64_t index;
};

std::optional<LargeBinaryPath> ParseLargeBinaryPath(std::string_view path);

struct BlobfsParentGeometry {
  uint32_t block_len = 0;
  uint64_t block_count = 0;
};

struct BlobfsLayoutMember {
  std::string bdev;
  uint32_t block_len = 0;
  uint64_t block_count = 0;
  uint64_t part_blocks = 0;
  uint64_t tail_blocks = 0;
};

struct BlobfsLayoutPool {
  std::vector<BlobfsLayoutMember> members;
};

struct BlobfsLayout {
  uint32_t partition_count = 0;
  uint32_t cluster_bytes = kBlobfsLayoutClusterBytes;
  std::vector<BlobfsLayoutPool> pools;
};

bool BuildBlobfsLayoutV2(
    uint32_t partition_count,
    const std::vector<std::vector<std::string>>& groups,
    const std::map<std::string, BlobfsParentGeometry>& geometry,
    BlobfsLayout* out, std::string* error);

bool BlobfsLayoutMatchesConfigV2(
    const BlobfsLayout& layout, uint32_t partition_count,
    const std::vector<std::vector<std::string>>& groups, std::string* error);

bool BlobfsLayoutMatchesGeometryV2(
    const BlobfsLayout& layout,
    const std::map<std::string, BlobfsParentGeometry>& present_geometry,
    std::string* error);

bool BlobfsPartitionFromParentLba(const BlobfsLayoutMember& member,
                                  uint32_t partition_count, uint64_t parent_lba,
                                  uint32_t* partition);

bool EncodeBlobfsLayoutV2(const BlobfsLayout& layout, std::string* out,
                          std::string* error);

bool DecodeBlobfsLayoutV2(const std::string& text, BlobfsLayout* out,
                          std::string* error);

}  // namespace spdk_env
