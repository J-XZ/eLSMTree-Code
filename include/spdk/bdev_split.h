/*   SPDX-License-Identifier: BSD-3-Clause */

#ifndef SPDK_BDEV_SPLIT_H
#define SPDK_BDEV_SPLIT_H

#include "spdk/stdinc.h"

#ifdef __cplusplus
extern "C" {
#endif

int spdk_bdev_split_create_parts(const char *base_bdev_name, uint32_t split_count,
                                 uint64_t split_size_mb);
int spdk_bdev_split_part_name(const char *base_bdev_name, uint32_t index,
                              char *buf, size_t size);

#ifdef __cplusplus
}
#endif

#endif
