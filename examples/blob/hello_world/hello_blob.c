/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2017 Intel Corporation.
 *   All rights reserved.
 */

#include "spdk/bdev.h"
#include "spdk/blob.h"
#include "spdk/blob_bdev.h"
#include "spdk/env.h"
#include "spdk/event.h"
#include "spdk/log.h"
#include "spdk/stdinc.h"
#include "spdk/string.h"

char *g_bdeg_name = NULL;

/*
 * We'll use this struct to gather housekeeping hello_context to pass between
 * our events and callbacks.
 */
struct hello_context_t {
  struct spdk_blob_store *bs;
  struct spdk_blob *blob;
  spdk_blob_id blobid;
  struct spdk_io_channel *channel;
  uint8_t *read_buff;
  uint8_t *write_buff;
  uint64_t io_unit_size;
  int rc;
} __attribute__((aligned(64)));

/*
 * Free up memory that we allocated.
 */
static void HelloCleanup(struct hello_context_t *hello_context) {
  spdk_free(hello_context->read_buff);
  spdk_free(hello_context->write_buff);
  free(hello_context);
}

/*
 * Callback routine for the blobstore unload.
 */
static void UnloadComplete(void *cb_arg, int bserrno) {
  struct hello_context_t *hello_context = cb_arg;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    SPDK_ERRLOG("Error %d unloading the bobstore\n", bserrno);
    hello_context->rc = bserrno;
  }

  spdk_app_stop(hello_context->rc);
}

/*
 * Unload the blobstore, cleaning up as needed.
 */
static void unload_bs(struct hello_context_t *hello_context, char *msg, int bserrno) {
  if (bserrno) {
    SPDK_ERRLOG("%s (err %d)\n", msg, bserrno);
    hello_context->rc = bserrno;
  }
  if (hello_context->bs) {
    if (hello_context->channel) {
      spdk_bs_free_io_channel(hello_context->channel);
    }
    spdk_bs_unload(hello_context->bs, UnloadComplete, hello_context);
  } else {
    spdk_app_stop(bserrno);
  }
}

/*
 * Callback routine for the deletion of a blob.
 */
static void delete_complete(void *arg1, int bserrno) {
  struct hello_context_t *hello_context = arg1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in delete completion", bserrno);
    return;
  }

  /* We're all done, we can unload the blobstore. */
  unload_bs(hello_context, "", 0);
}

/*
 * Function for deleting a blob.
 */
static void delete_blob(void *arg1, int bserrno) {
  struct hello_context_t *hello_context = arg1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in close completion", bserrno);
    return;
  }

  spdk_bs_delete_blob(hello_context->bs, hello_context->blobid, delete_complete, hello_context);
}

/*
 * Callback function for reading a blob.
 */
static void read_complete(void *arg1, int bserrno) {
  struct hello_context_t *hello_context = arg1;
  int match_res                         = -1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in read completion", bserrno);
    return;
  }

  /* Now let's make sure things match. */
  match_res =
    memcmp(hello_context->write_buff, hello_context->read_buff, hello_context->io_unit_size);
  if (match_res) {
    unload_bs(hello_context, "Error in data compare", -1);
    return;
  }
  SPDK_NOTICELOG("read SUCCESS and data matches!\n");

  /* Now let's close it and delete the blob in the callback. */
  spdk_blob_close(hello_context->blob, delete_blob, hello_context);
}

/*
 * Function for reading a blob.
 */
static void read_blob(struct hello_context_t *hello_context) {
  SPDK_NOTICELOG("entry\n");

  hello_context->read_buff =
    spdk_malloc(hello_context->io_unit_size, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
  if (hello_context->read_buff == NULL) {
    unload_bs(hello_context, "Error in memory allocation", -ENOMEM);
    return;
  }

  /* Issue the read and compare the results in the callback. */
  spdk_blob_io_read(
    hello_context->blob, hello_context->channel, hello_context->read_buff, 0, 1, read_complete,
    hello_context
  );
}

/*
 * Callback function for writing a blob.
 */
static void write_complete(void *arg1, int bserrno) {
  struct hello_context_t *hello_context = arg1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in write completion", bserrno);
    return;
  }

  /* Now let's read back what we wrote and make sure it matches. */
  read_blob(hello_context);
}

/*
 * Function for writing to a blob.
 */
static void blob_write(struct hello_context_t *hello_context) {
  SPDK_NOTICELOG("entry\n");

  /*
   * Buffers for data transfer need to be allocated via SPDK. We will
   * transfer 1 io_unit of 4K aligned data at offset 0 in the blob.
   */
  hello_context->write_buff =
    spdk_malloc(hello_context->io_unit_size, 0x1000, NULL, SPDK_ENV_LCORE_ID_ANY, SPDK_MALLOC_DMA);
  if (hello_context->write_buff == NULL) {
    unload_bs(hello_context, "Error in allocating memory", -ENOMEM);
    return;
  }
  memset(hello_context->write_buff, 0x5a, hello_context->io_unit_size);

  /* Now we have to allocate a channel. */
  hello_context->channel = spdk_bs_alloc_io_channel(hello_context->bs);
  if (hello_context->channel == NULL) {
    unload_bs(hello_context, "Error in allocating channel", -ENOMEM);
    return;
  }

  /* Let's perform the write, 1 io_unit at offset 0. */
  spdk_blob_io_write(
    hello_context->blob, hello_context->channel, hello_context->write_buff, 0, 1, write_complete,
    hello_context
  );
}

/*
 * Callback function for syncing metadata.
 */
static void sync_complete(void *arg1, int bserrno) {
  struct hello_context_t *hello_context = arg1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in sync callback", bserrno);
    return;
  }

  blob_write(hello_context);
}

static void resize_complete(void *cb_arg, int bserrno) {
  struct hello_context_t *hello_context = cb_arg;
  uint64_t total                        = 0;

  if (bserrno) {
    unload_bs(hello_context, "Error in blob resize", bserrno);
    return;
  }

  total = spdk_blob_get_num_clusters(hello_context->blob);
  SPDK_NOTICELOG("resized blob now has USED clusters of %" PRIu64 "\n", total);

  /*
   * Metadata is stored in volatile memory for performance
   * reasons and therefore needs to be synchronized with
   * non-volatile storage to make it persistent. This can be
   * done manually, as shown here, or if not it will be done
   * automatically when the blob is closed. It is always a
   * good idea to sync after making metadata changes unless
   * it has an unacceptable impact on application performance.
   */
  spdk_blob_sync_md(hello_context->blob, sync_complete, hello_context);
}

static void open_complete(void *cb_arg, struct spdk_blob *blob, int bserrno) {
  struct hello_context_t *hello_context = cb_arg;
  uint64_t free                         = 0;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in open completion", bserrno);
    return;
  }

  hello_context->blob = blob;
  free                = spdk_bs_free_cluster_count(hello_context->bs);
  SPDK_NOTICELOG("blobstore has FREE clusters of %" PRIu64 "\n", free);

  spdk_blob_resize(hello_context->blob, free, resize_complete, hello_context);
}

static void blob_create_complete(void *arg1, spdk_blob_id blobid, int bserrno) {
  struct hello_context_t *hello_context = arg1;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error in blob create callback", bserrno);
    return;
  }

  hello_context->blobid = blobid;
  SPDK_NOTICELOG("new blob id %" PRIu64 "\n", hello_context->blobid);

  spdk_bs_open_blob(hello_context->bs, hello_context->blobid, open_complete, hello_context);
}

/*
 * Function for creating a blob.
 */
static void create_blob(struct hello_context_t *hello_context) {
  SPDK_NOTICELOG("entry\n");
  spdk_bs_create_blob(hello_context->bs, blob_create_complete, hello_context);
}

static void bs_init_complete(void *cb_arg, struct spdk_blob_store *bs, int bserrno) {
  printf("bs_init_complete\n");
  struct hello_context_t *hello_context = cb_arg;

  SPDK_NOTICELOG("entry\n");
  if (bserrno) {
    unload_bs(hello_context, "Error initing the blobstore", bserrno);
    return;
  }

  hello_context->bs = bs;
  SPDK_NOTICELOG("blobstore: %p\n", hello_context->bs);
  hello_context->io_unit_size = spdk_bs_get_io_unit_size(hello_context->bs);

  create_blob(hello_context);
}

static void base_bdev_event_cb(
  enum spdk_bdev_event_type type, struct spdk_bdev *bdev, void *event_ctx
) {
  SPDK_WARNLOG("Unsupported bdev event: type %d\n", type);
}

static void hello_start(void *arg1) {
  struct hello_context_t *hello_context = arg1;
  struct spdk_bs_dev *bs_dev            = NULL;
  int rc;

  SPDK_NOTICELOG("entry\n");

  rc = spdk_bdev_create_bs_dev_ext(g_bdeg_name, base_bdev_event_cb, NULL, &bs_dev);
  if (rc != 0) {
    SPDK_ERRLOG("Could not create blob bdev, %s!!\n", spdk_strerror(-rc));
    spdk_app_stop(-1);
    return;
  }

  spdk_bs_init(bs_dev, NULL, bs_init_complete, hello_context);
  printf("spdk_bs_init\n");
}

int main(int argc, char **argv) {  // NOLINT
  struct spdk_app_opts opts             = {};
  int rc                                = 0;
  struct hello_context_t *hello_context = NULL;

  SPDK_NOTICELOG("entry\n");

  /* Set default values in opts structure. */
  spdk_app_opts_init(&opts, sizeof(opts));

  /*
   * Setup a few specifics before we init, for most SPDK cmd line
   * apps, the config file will be passed in as an arg but to make
   * this example super simple we just hardcode it. We also need to
   * specify a name for the app.
   */
  opts.name             = "hello_blob";
  opts.json_config_file = argv[1];
  g_bdeg_name           = argv[2];

  printf("opts.json_config_file = %s\n", opts.json_config_file);

  hello_context = calloc(1, sizeof(struct hello_context_t));
  if (hello_context != NULL) {
    rc = spdk_app_start(&opts, hello_start, hello_context);
    if (rc) {
      SPDK_NOTICELOG("ERROR!\n");
    } else {
      SPDK_NOTICELOG("SUCCESS!\n");
    }

    HelloCleanup(hello_context);
  } else {
    SPDK_ERRLOG("Could not alloc hello_context struct!!\n");
    rc = -ENOMEM;
  }

  spdk_app_fini();
  return rc;
}
