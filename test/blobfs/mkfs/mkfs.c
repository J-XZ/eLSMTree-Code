/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2017 Intel Corporation.
 *   All rights reserved.
 */

#include "spdk/stdinc.h"

#include "spdk/event.h"
#include "spdk/bdev.h"
#include "spdk/bdev_split.h"
#include "spdk/blobfs.h"
#include "spdk/blobfs_bdev.h"
#include "spdk/log.h"
#include "spdk/string.h"

#include "elsmtree_blobfs_geometry.h"

const char *g_bdev_name;
static uint64_t g_cluster_size;
static uint32_t g_partition_count;
static char *g_part_name;
static size_t g_part_name_size;
static uint32_t g_part_index;

static void split_init_next(void);

static void
split_init_done(void *cb_arg, int fserrno) {
  if (fserrno != 0) {
    fprintf(stderr, "\nFailed to initialize filesystem on bdev %s, fserrno=%d\n",
            g_part_name, fserrno);
    spdk_app_stop(1);
    return;
  }

  printf("done.\n");
  ++g_part_index;
  split_init_next();
}

static void
split_init_next(void) {
  if (g_part_index == g_partition_count) {
    spdk_app_stop(0);
    return;
  }
  if (spdk_bdev_split_part_name(g_bdev_name, g_part_index, g_part_name,
                                g_part_name_size) != 0) {
    fprintf(stderr, "\nFailed to build subvolume name for %s index %u\n",
            g_bdev_name, g_part_index);
    spdk_app_stop(1);
    return;
  }

  printf("Initializing filesystem on bdev %s...", g_part_name);
  fflush(stdout);
  spdk_blobfs_bdev_create(g_part_name, (uint32_t)g_cluster_size,
                          split_init_done, NULL);
}

static void
spdk_mkfs_run(void *arg1) {
  struct spdk_bdev *parent;
  struct spdk_bdev_opts bdev_opts;
  const char *message = NULL;
  uint64_t part_blocks = 0;
  uint64_t tail_blocks = 0;
  uint64_t part_bytes;
  uint64_t split_size_mb;
  int rc;

  parent = spdk_bdev_get_by_name(g_bdev_name);
  if (parent == NULL) {
    fprintf(stderr, "Blobfs parent bdev not found: %s\n", g_bdev_name);
    spdk_app_stop(1);
    return;
  }
  if (elsmtree_blobfs_member_geometry(
          spdk_bdev_get_block_size(parent), spdk_bdev_get_num_blocks(parent),
          g_partition_count, &part_blocks, &tail_blocks, &message) != 0) {
    fprintf(stderr, "Invalid Blobfs layout for %s: %s\n", g_bdev_name, message);
    spdk_app_stop(1);
    return;
  }
  part_bytes = part_blocks * spdk_bdev_get_block_size(parent);
  if (part_bytes == 0 || part_bytes % ELSMTREE_BLOBFS_CLUSTER_BYTES != 0) {
    fprintf(stderr, "Subvolume size is not cluster aligned for %s\n",
            g_bdev_name);
    spdk_app_stop(1);
    return;
  }
  split_size_mb = part_bytes / ELSMTREE_BLOBFS_CLUSTER_BYTES;
  spdk_bdev_get_opts(&bdev_opts, sizeof(bdev_opts));
  bdev_opts.bdev_auto_examine = false;
  rc = spdk_bdev_set_opts(&bdev_opts);
  if (rc != 0) {
    fprintf(stderr, "Failed to disable bdev auto examine for %s\n", g_bdev_name);
    spdk_app_stop(1);
    return;
  }
  rc = spdk_bdev_split_create_parts(g_bdev_name, g_partition_count,
                                    split_size_mb);
  if (rc != 0) {
    fprintf(stderr, "Failed to create %u subvolumes for %s, rc=%d\n",
            g_partition_count, g_bdev_name, rc);
    spdk_app_stop(1);
    return;
  }

  const uint32_t parent_block_len = spdk_bdev_get_block_size(parent);
  for (uint32_t index = 0; index < g_partition_count; ++index) {
    char name[256];
    if (spdk_bdev_split_part_name(g_bdev_name, index, name, sizeof(name)) !=
        0) {
      fprintf(stderr, "Failed to build subvolume name for %s index %u\n",
              g_bdev_name, index);
      spdk_app_stop(1);
      return;
    }
    struct spdk_bdev *part = spdk_bdev_get_by_name(name);
    if (part == NULL ||
        spdk_bdev_get_block_size(part) != parent_block_len ||
        spdk_bdev_get_num_blocks(part) != part_blocks) {
      fprintf(stderr, "Subvolume %s missing or geometry mismatch\n", name);
      spdk_app_stop(1);
      return;
    }
  }

  g_part_name_size = strlen(g_bdev_name) + 16;
  g_part_name = malloc(g_part_name_size);
  if (g_part_name == NULL) {
    fprintf(stderr, "Failed to allocate subvolume name for %s\n", g_bdev_name);
    spdk_app_stop(1);
    return;
  }
  g_part_index = 0;
  split_init_next();
}

static void
mkfs_usage(void) {
  printf(" -C <size>                 cluster size\n");
  printf(" -P <count>                required positive number of aligned subvolumes\n");
}

static int
parse_partition_count(const char *arg) {
  uint64_t value = 0;
  const char *p = arg;

  if (arg == NULL || arg[0] == '\0') {
    return -EINVAL;
  }
  for (; *p != '\0'; ++p) {
    if (*p < '0' || *p > '9') {
      return -EINVAL;
    }
    if (value > (UINT32_MAX - (uint64_t)(*p - '0')) / 10) {
      return -EINVAL;
    }
    value = value * 10 + (uint64_t)(*p - '0');
  }
  if (value == 0) {
    return -EINVAL;
  }
  g_partition_count = (uint32_t)value;
  return 0;
}

static int
mkfs_parse_arg(int ch, char *arg) {
  bool has_prefix;

  switch (ch) {
    case 'C':
      spdk_parse_capacity(arg, &g_cluster_size, &has_prefix);
      break;
    case 'P':
      return parse_partition_count(arg);
    default:
      return -EINVAL;
  }
  return 0;
}

int main(int argc, char **argv) {
  struct spdk_app_opts opts = {};
  int rc                    = 0;

  if (argc < 3) {
    SPDK_ERRLOG("usage: %s <conffile> <bdevname> -P count [-C cluster_size]\n",
                argv[0]);
    exit(1);
  }

  spdk_app_opts_init(&opts, sizeof(opts));
  opts.name             = "spdk_mkfs";
  opts.json_config_file = argv[1];
  opts.reactor_mask     = "0x3";
  opts.shutdown_cb      = NULL;

  spdk_fs_set_cache_size(512);
  g_bdev_name = argv[2];
  if ((rc = spdk_app_parse_args(argc, argv, &opts, "C:P:", NULL,
                                mkfs_parse_arg, mkfs_usage)) !=
      SPDK_APP_PARSE_ARGS_SUCCESS) {
    exit(rc);
  }

  if (g_partition_count == 0) {
    SPDK_ERRLOG("-P <count> with a positive partition count is required\n");
    return 1;
  }
  if (g_cluster_size == 0) {
    g_cluster_size = ELSMTREE_BLOBFS_CLUSTER_BYTES;
  } else if (g_cluster_size != ELSMTREE_BLOBFS_CLUSTER_BYTES) {
    SPDK_ERRLOG("BlobFS requires %u-byte cluster size\n",
                ELSMTREE_BLOBFS_CLUSTER_BYTES);
    return 1;
  }

  rc = spdk_app_start(&opts, spdk_mkfs_run, NULL);
  spdk_app_fini();

  return rc;
}
