#ifndef SPDK_ELSMTREE_COPY_H
#define SPDK_ELSMTREE_COPY_H

#include "spdk/assert.h"
#include "spdk/stdinc.h"

#define SPDK_NVME_OPC_ELSMTREE_COPY 0xE1
#define ELSMTREE_COPY_MAX_RANGES 128
#define ELSMTREE_COPY_MAX_BLOCKS_PER_RANGE 1024

struct elsmtree_copy_range {
  uint64_t source_lba;
  uint64_t destination_lba;
  uint32_t block_count;
  uint32_t reserved;
};

SPDK_STATIC_ASSERT(sizeof(struct elsmtree_copy_range) == 24, "invalid eLSMTree COPY wire size");

#endif
