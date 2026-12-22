/*   SPDX-License-Identifier: BSD-3-Clause */

#ifndef ELSMTREE_BLOBFS_GEOMETRY_H
#define ELSMTREE_BLOBFS_GEOMETRY_H

#include <stdint.h>

#define ELSMTREE_BLOBFS_CLUSTER_BYTES (1024u * 1024u)

static inline int
elsmtree_blobfs_member_geometry(uint32_t block_len, uint64_t block_count,
                                uint32_t partition_count,
                                uint64_t *part_blocks, uint64_t *tail_blocks,
                                const char **error_msg) {
  uint64_t total_bytes;
  uint64_t partition_bytes;
  uint64_t part_bytes;

  if (block_len == 0) {
    *error_msg = "block_len must be positive";
    return -1;
  }
  if (ELSMTREE_BLOBFS_CLUSTER_BYTES % block_len != 0) {
    *error_msg = "cluster size is not a multiple of block_len";
    return -1;
  }
  if (block_count == 0) {
    *error_msg = "block_count must be positive";
    return -1;
  }
  if (block_count > UINT64_MAX / block_len) {
    *error_msg = "block_count * block_len overflows";
    return -1;
  }
  if (partition_count == 0) {
    *error_msg = "partition_count must be positive";
    return -1;
  }
  total_bytes = block_count * block_len;
  partition_bytes = (uint64_t)partition_count * ELSMTREE_BLOBFS_CLUSTER_BYTES;
  if (total_bytes < partition_bytes) {
    *error_msg = "partition count leaves a zero-size aligned subvolume";
    return -1;
  }
  part_bytes = (total_bytes / partition_bytes) * ELSMTREE_BLOBFS_CLUSTER_BYTES;
  *part_blocks = part_bytes / block_len;
  if (*part_blocks == 0) {
    *error_msg = "partition count leaves a zero-size aligned subvolume";
    return -1;
  }
  if (*part_blocks > block_count / partition_count) {
    *error_msg = "partition exceeds parent block count";
    return -1;
  }
  *tail_blocks = block_count - (uint64_t)partition_count * *part_blocks;
  return 0;
}

#endif
