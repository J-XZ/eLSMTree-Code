/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2017 Intel Corporation.
 *   All rights reserved.
 *   Copyright (c) 2022-2023 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 */

#ifndef SPDK_BLOBSTORE_H
#define SPDK_BLOBSTORE_H

#include "spdk/assert.h"
#include "spdk/blob.h"
#include "spdk/queue.h"
#include "spdk/util.h"
#include "spdk/tree.h"
#include "spdk/thread.h"

#include "request.h"

/* In Memory Data Structures
 *
 * The following data structures exist only in memory.
 */

#define SPDK_BLOB_OPTS_CLUSTER_SZ          (1024 * 1024)
#define SPDK_BLOB_OPTS_NUM_MD_PAGES        UINT32_MAX
#define SPDK_BLOB_OPTS_MAX_MD_OPS          32
#define SPDK_BLOB_OPTS_DEFAULT_CHANNEL_OPS 512
#define SPDK_BLOB_BLOBID_HIGH_BIT          (1ULL << 32)

struct spdk_xattr {
  uint32_t index;
  uint16_t value_len;
  char *name;
  void *value;
  TAILQ_ENTRY(spdk_xattr)
  link;
};

/* The mutable part of the blob data that is sync'd to
 * disk. The data in here is both mutable and persistent.
 */
struct spdk_blob_mut_data {
  /* Number of data clusters in the blob */
  uint64_t num_clusters;

  /* Array LBAs that are the beginning of a cluster, in
   * the order they appear in the blob.
   */
  uint64_t *clusters;

  /* The size of the clusters array. This is greater than or
   * equal to 'num_clusters'.
   */
  size_t cluster_array_size;

  /* Number of extent pages */
  uint64_t num_extent_pages;

  /* Array of page offsets into the metadata region,
   * containing extents. Can contain entries for not yet
   * allocated pages. */
  uint32_t *extent_pages;

  /* The size of the extent page array. This is greater than or
   * equal to 'num_extent_pages'. */
  size_t extent_pages_array_size;

  /* Number of metadata pages */
  uint32_t num_pages;

  /* Array of page offsets into the metadata region, in
   * the order of the metadata page sequence.
   */
  uint32_t *pages;
};

enum spdk_blob_state {
  /* The blob in-memory version does not match the on-disk
   * version.
   */
  SPDK_BLOB_STATE_DIRTY,

  /* The blob in memory version of the blob matches the on disk
   * version.
   */
  SPDK_BLOB_STATE_CLEAN,

  /* The in-memory state being synchronized with the on-disk
   * blob state. */
  SPDK_BLOB_STATE_LOADING,
};

TAILQ_HEAD(spdk_xattr_tailq, spdk_xattr);

struct spdk_blob_list {
  spdk_blob_id id;
  size_t clone_count;
  TAILQ_HEAD(, spdk_blob_list)
  clones;
  TAILQ_ENTRY(spdk_blob_list)
  link;
};

struct spdk_blob {
  struct spdk_blob_store *bs;

  uint32_t open_ref;

  spdk_blob_id id;
  spdk_blob_id parent_id;

  enum spdk_blob_state state;

  /* Two copies of the mutable data. One is a version
   * that matches the last known data on disk (clean).
   * The other (active) is the current data. Syncing
   * a blob makes the clean match the active.
   */
  struct spdk_blob_mut_data clean;
  struct spdk_blob_mut_data active;

  bool invalid;
  bool data_ro;
  bool md_ro;

  uint64_t invalid_flags;
  uint64_t data_ro_flags;
  uint64_t md_ro_flags;

  struct spdk_bs_dev *back_bs_dev;

  /* TODO: The xattrs are mutable, but we don't want to be
   * copying them unnecessarily. Figure this out.
   */
  struct spdk_xattr_tailq xattrs;
  struct spdk_xattr_tailq xattrs_internal;

  RB_ENTRY(spdk_blob)
  link;

  uint32_t frozen_refcnt;
  bool locked_operation_in_progress;
  enum blob_clear_method clear_method;
  bool extent_rle_found;
  bool extent_table_found;
  bool use_extent_table;

  /* A list of pending metadata pending_persists */
  TAILQ_HEAD(, spdk_blob_persist_ctx)
  pending_persists;
  TAILQ_HEAD(, spdk_blob_persist_ctx)
  persists_to_complete;

  /* Number of data clusters retrieved from extent table,
   * that many have to be read from extent pages. */
  uint64_t remaining_clusters_in_et;

  /* Pending change-log op for next successful MD persist (0=infer). */
  uint32_t changelog_op;
};


/* Opt E: deferred work while checkpoint holds used-bitmap freeze.
 * Queue is protected by used_lock; mutations run on md_thread only.
 */
enum spdk_bs_ckpt_wait_kind {
  BS_CKPT_WAIT_MARK_DIRTY = 0,
  BS_CKPT_WAIT_SEQ_CPL,
  BS_CKPT_WAIT_CREATE,
  BS_CKPT_WAIT_CLUSTER_ALLOC,
};

struct spdk_bs_checkpoint_waiter {
  enum spdk_bs_ckpt_wait_kind kind;
  spdk_bs_sequence_t *seq;
  spdk_bs_sequence_cpl cb_fn;
  void *cb_arg;
  bool resume_via_mark_dirty;
  spdk_blob_op_with_id_complete create_cb_fn;
  void *create_cb_arg;
  struct spdk_blob *blob;
  struct spdk_io_channel *ch;
  uint64_t io_unit;
  spdk_bs_user_op_t *user_op;
  TAILQ_ENTRY(spdk_bs_checkpoint_waiter) link;
};

enum spdk_bs_deferred_free_type {
  BS_DEFER_FREE_MD_PAGE = 0,
  BS_DEFER_FREE_CLUSTER,
  BS_DEFER_FREE_BLOBID,
};

/* Opt E: frees that would clear used masks during checkpoint are queued
 * (over-count / leak-safe) and applied when checkpoint_in_progress clears.
 */
struct spdk_bs_deferred_free {
  enum spdk_bs_deferred_free_type type;
  uint32_t index;
  TAILQ_ENTRY(spdk_bs_deferred_free) link;
};

struct spdk_blob_store {
  uint64_t md_start; /* Offset from beginning of disk, in pages */
  uint32_t md_len;   /* Count, in pages */

  struct spdk_io_channel *md_channel;
  uint32_t max_channel_ops;

  struct spdk_thread *md_thread;

  struct spdk_bs_dev *dev;

  struct spdk_bit_array *used_md_pages; /* Protected by used_lock */
  struct spdk_bit_pool *used_clusters;  /* Protected by used_lock */
  struct spdk_bit_array *used_blobids;
  struct spdk_bit_array *open_blobids;

  struct spdk_spinlock used_lock;

  uint32_t cluster_sz;
  uint64_t total_clusters;
  uint64_t total_data_clusters;
  uint64_t num_free_clusters; /* Protected by used_lock */
  uint64_t pages_per_cluster;
  uint8_t pages_per_cluster_shift;
  uint32_t io_unit_size;

  spdk_blob_id super_blob;
  struct spdk_bs_type bstype;

  struct spdk_bs_cpl unload_cpl;
  int unload_err;

  RB_HEAD(spdk_blob_tree, spdk_blob)
  open_blobs;
  TAILQ_HEAD(, spdk_blob_list)
  snapshots;

  bool clean;

  /* Opt E: while true, block/queue mutations that update used bitmaps.
   * Checkpoint runs on the md channel sequence; claim/alloc/create/release
   * and bs_mark_dirty check this flag so clean=1 cannot be written against
   * a racing allocation/free snapshot.
   *
   * THREADING: checkpoint_waits / deferred_frees are touched only on
   * bs->md_thread (asserted) and under used_lock for queue mutations.
   */
  bool checkpoint_in_progress;
  TAILQ_HEAD(, spdk_bs_checkpoint_waiter) checkpoint_waits;
  TAILQ_HEAD(, spdk_bs_deferred_free) deferred_frees;

  /* Change log (feature DUAL_LOG): keep baseline clean=1 across mutations. */
  uint32_t log_start;
  uint32_t log_len;
  uint32_t log_capacity;
  uint32_t log_count;
  uint64_t log_next_seq;
  uint64_t ckpt_epoch;

  spdk_bs_esnap_dev_create esnap_bs_dev_create;
  void *esnap_ctx;

  /* If external snapshot channels are being destroyed while
   * the blobstore is unloaded, the unload is deferred until
   * after the channel destruction completes.
   */
  uint32_t esnap_channels_unloading;
  spdk_bs_op_complete esnap_unload_cb_fn;
  void *esnap_unload_cb_arg;
};

struct spdk_bs_channel {
  struct spdk_bs_request_set *req_mem;
  TAILQ_HEAD(, spdk_bs_request_set)
  reqs;

  struct spdk_blob_store *bs;

  struct spdk_bs_dev *dev;
  struct spdk_io_channel *dev_channel;

  /* This page is only used during insert of a new cluster. */
  struct spdk_blob_md_page *new_cluster_page;

  TAILQ_HEAD(, spdk_bs_request_set)
  need_cluster_alloc;
  TAILQ_HEAD(, spdk_bs_request_set)
  queued_io;

  RB_HEAD(blob_esnap_channel_tree, blob_esnap_channel)
  esnap_channels;
};

/** operation type */
enum spdk_blob_op_type {
  SPDK_BLOB_WRITE,
  SPDK_BLOB_READ,
  SPDK_BLOB_UNMAP,
  SPDK_BLOB_WRITE_ZEROES,
  SPDK_BLOB_WRITEV,
  SPDK_BLOB_READV,
};

/* back bs_dev */

#define BLOB_SNAPSHOT             "SNAP"
#define SNAPSHOT_IN_PROGRESS      "SNAPTMP"
#define SNAPSHOT_PENDING_REMOVAL  "SNAPRM"
#define BLOB_EXTERNAL_SNAPSHOT_ID "EXTSNAP"

struct spdk_blob_bs_dev {
  struct spdk_bs_dev bs_dev;
  struct spdk_blob *blob;
};

/* On-Disk Data Structures
 *
 * The following data structures exist on disk.
 */
#define SPDK_BS_VERSION         3 /* current version */

#pragma pack(push, 1)

#define SPDK_MD_MASK_TYPE_USED_PAGES    0
#define SPDK_MD_MASK_TYPE_USED_CLUSTERS 1
#define SPDK_MD_MASK_TYPE_USED_BLOBIDS  2

struct spdk_bs_md_mask {
  uint8_t type;
  uint32_t length; /* In bits */
  uint8_t mask[0];
};

#define SPDK_MD_DESCRIPTOR_TYPE_PADDING        0
#define SPDK_MD_DESCRIPTOR_TYPE_XATTR          2
#define SPDK_MD_DESCRIPTOR_TYPE_FLAGS          3
#define SPDK_MD_DESCRIPTOR_TYPE_XATTR_INTERNAL 4

/* Following descriptors define cluster layout in a blob.
 * EXTENT_RLE cannot be present in blobs metadata,
 * at the same time as EXTENT_TABLE and EXTENT_PAGE descriptors. */

/* EXTENT_RLE descriptor holds an array of LBA that points to
 * beginning of allocated clusters. The array is run-length encoded,
 * with 0's being unallocated clusters. It is part of serialized
 * metadata chain for a blob. */
#define SPDK_MD_DESCRIPTOR_TYPE_EXTENT_RLE   1
/* EXTENT_TABLE descriptor holds array of md page offsets that
 * point to pages with EXTENT_PAGE descriptor. The 0's in the array
 * are run-length encoded, non-zero values are unallocated pages.
 * It is part of serialized metadata chain for a blob. */
#define SPDK_MD_DESCRIPTOR_TYPE_EXTENT_TABLE 5
/* EXTENT_PAGE descriptor holds an array of LBAs that point to
 * beginning of allocated clusters. The array is run-length encoded,
 * with 0's being unallocated clusters. It is NOT part of
 * serialized metadata chain for a blob. */
#define SPDK_MD_DESCRIPTOR_TYPE_EXTENT_PAGE  6

struct spdk_blob_md_descriptor_xattr {
  uint8_t type;
  uint32_t length;

  uint16_t name_length;
  uint16_t value_length;

  char name[0];
  /* String name immediately followed by string value. */
};

struct spdk_blob_md_descriptor_extent_rle {
  uint8_t type;
  uint32_t length;

  struct {
    uint32_t cluster_idx;
    uint32_t length; /* In units of clusters */
  } extents[0];
};

struct spdk_blob_md_descriptor_extent_table {
  uint8_t type;
  uint32_t length;

  /* Number of data clusters in the blob */
  uint64_t num_clusters;

  struct {
    uint32_t page_idx;
    uint32_t num_pages; /* In units of pages */
  } extent_page[0];
};

struct spdk_blob_md_descriptor_extent_page {
  uint8_t type;
  uint32_t length;

  /* First cluster index in this extent page */
  uint32_t start_cluster_idx;

  uint32_t cluster_idx[0];
};

#define SPDK_BLOB_THIN_PROV          (1ULL << 0)
#define SPDK_BLOB_INTERNAL_XATTR     (1ULL << 1)
#define SPDK_BLOB_EXTENT_TABLE       (1ULL << 2)
#define SPDK_BLOB_EXTERNAL_SNAPSHOT  (1ULL << 3)
#define SPDK_BLOB_INVALID_FLAGS_MASK (SPDK_BLOB_THIN_PROV | SPDK_BLOB_INTERNAL_XATTR | \
                                      SPDK_BLOB_EXTENT_TABLE | SPDK_BLOB_EXTERNAL_SNAPSHOT)

#define SPDK_BLOB_READ_ONLY          (1ULL << 0)
#define SPDK_BLOB_DATA_RO_FLAGS_MASK SPDK_BLOB_READ_ONLY

#define SPDK_BLOB_CLEAR_METHOD_SHIFT 0
#define SPDK_BLOB_CLEAR_METHOD       (3ULL << SPDK_BLOB_CLEAR_METHOD_SHIFT)
#define SPDK_BLOB_MD_RO_FLAGS_MASK   SPDK_BLOB_CLEAR_METHOD

struct spdk_blob_md_descriptor_flags {
  uint8_t type;
  uint32_t length;

  /*
   * If a flag in invalid_flags is set that the application is not aware of,
   *  it will not allow the blob to be opened.
   */
  uint64_t invalid_flags;

  /*
   * If a flag in data_ro_flags is set that the application is not aware of,
   *  allow the blob to be opened in data_read_only and md_read_only mode.
   */
  uint64_t data_ro_flags;

  /*
   * If a flag in md_ro_flags is set the application is not aware of,
   *  allow the blob to be opened in md_read_only mode.
   */
  uint64_t md_ro_flags;
};

struct spdk_blob_md_descriptor {
  uint8_t type;
  uint32_t length;
};

#define SPDK_INVALID_MD_PAGE UINT32_MAX

struct spdk_blob_md_page {
  spdk_blob_id id;

  uint32_t sequence_num;
  uint32_t reserved0;

  /* Descriptors here */
  uint8_t descriptors[4072];

  uint32_t next;
  uint32_t crc;
};

#define SPDK_BS_PAGE_SIZE 0x1000
SPDK_STATIC_ASSERT(SPDK_BS_PAGE_SIZE == sizeof(struct spdk_blob_md_page), "Invalid md page size");

#define SPDK_BS_MAX_DESC_SIZE SPDK_SIZEOF_MEMBER(struct spdk_blob_md_page, descriptors)

/* Maximum number of extents a single Extent Page can fit.
 * For an SPDK_BS_PAGE_SIZE of 4K SPDK_EXTENTS_PER_EP would be 512. */
#define SPDK_EXTENTS_PER_EP_MAX ((SPDK_BS_MAX_DESC_SIZE - sizeof(struct spdk_blob_md_descriptor_extent_page)) / sizeof(uint32_t))
#define SPDK_EXTENTS_PER_EP     (spdk_align64pow2(SPDK_EXTENTS_PER_EP_MAX + 1) >> 1u)

#define SPDK_BS_SUPER_BLOCK_SIG "SPDKBLOB"

/* Layer A dual-slot (ping-pong) checkpoint metadata, overlays reserved[].
 * Slot 0 geometry uses used_*_mask_* fields; slot 1 uses slot1_*.
 */
#define SPDK_BS_CKPT_MAGIC		0x4455434bu	/* "DUCK" little-endian */
#define SPDK_BS_CKPT_FEATURE_DUAL_LOG	2u	/* dual-slot + durable change log */

/* Durable mutation log after dual-slot masks (Create/Delete/Resize). */
#define SPDK_BS_CHANGELOG_MAGIC		0x4c474843u	/* "CHGL" */
#define SPDK_BS_CHANGELOG_OP_CREATE	1u
#define SPDK_BS_CHANGELOG_OP_DELETE	2u
#define SPDK_BS_CHANGELOG_OP_RESIZE	3u
#define SPDK_BS_CHANGELOG_ENTRY_SIZE	256u
#define SPDK_BS_CHANGELOG_MAX_FREED	40u
#define SPDK_BS_CHANGELOG_DEFAULT_PAGES	65u	/* ~1040 entries at 256B */
#define SPDK_BS_CHANGELOG_WATERMARK_NUM	3u	/* auto-checkpoint at 3/4 capacity */
#define SPDK_BS_CHANGELOG_WATERMARK_DEN	4u

struct spdk_bs_ckpt_meta {
	uint32_t magic;
	uint32_t feature;
	uint64_t epoch;
	uint32_t active_slot;
	uint32_t slot1_page_mask_start;
	uint32_t slot1_page_mask_len;
	uint32_t slot1_cluster_mask_start;
	uint32_t slot1_cluster_mask_len;
	uint32_t slot1_blobid_mask_start;
	uint32_t slot1_blobid_mask_len;
	/* Change log region (pages from disk start). */
	uint32_t log_start;
	uint32_t log_len;	/* pages */
	uint32_t log_capacity;	/* max entries */
	uint32_t log_reserved;
};

SPDK_STATIC_ASSERT(sizeof(struct spdk_bs_ckpt_meta) <= 4000, "ckpt meta exceeds reserved");

struct spdk_bs_changelog_entry {
	uint32_t magic;
	uint32_t seq;
	uint64_t epoch;		/* baseline epoch this mutates */
	uint32_t op;		/* CREATE|DELETE|RESIZE */
	uint32_t freed_n;	/* cluster ids freed (DELETE/RESIZE) */
	spdk_blob_id blob_id;
	uint32_t freed[SPDK_BS_CHANGELOG_MAX_FREED];
	uint32_t crc;
	uint8_t pad[60];
};

SPDK_STATIC_ASSERT(sizeof(struct spdk_bs_changelog_entry) == SPDK_BS_CHANGELOG_ENTRY_SIZE,
		   "changelog entry size");

struct spdk_bs_super_block {
  uint8_t signature[8];
  uint32_t version;
  uint32_t length;
  uint32_t clean; /* If there was a clean shutdown, this is 1. */
  spdk_blob_id super_blob;

  uint32_t cluster_size; /* In bytes */

  uint32_t used_page_mask_start; /* Offset from beginning of disk, in pages */
  uint32_t used_page_mask_len;   /* Count, in pages */

  uint32_t used_cluster_mask_start; /* Offset from beginning of disk, in pages */
  uint32_t used_cluster_mask_len;   /* Count, in pages */

  uint32_t md_start; /* Offset from beginning of disk, in pages */
  uint32_t md_len;   /* Count, in pages */

  struct spdk_bs_type bstype; /* blobstore type */

  uint32_t used_blobid_mask_start; /* Offset from beginning of disk, in pages */
  uint32_t used_blobid_mask_len;   /* Count, in pages */

  uint64_t size;         /* size of blobstore in bytes */
  uint32_t io_unit_size; /* Size of io unit in bytes */

  uint8_t reserved[4000]; /* starts with spdk_bs_ckpt_meta */
  uint32_t crc;
};

static inline struct spdk_bs_ckpt_meta *
bs_super_ckpt_meta(struct spdk_bs_super_block *super)
{
	return (struct spdk_bs_ckpt_meta *)super->reserved;
}

static inline const struct spdk_bs_ckpt_meta *
bs_super_ckpt_meta_const(const struct spdk_bs_super_block *super)
{
	return (const struct spdk_bs_ckpt_meta *)super->reserved;
}

SPDK_STATIC_ASSERT(sizeof(struct spdk_bs_super_block) == 0x1000, "Invalid super block size");

#pragma pack(pop)

struct spdk_bs_dev *bs_create_zeroes_dev(void);
struct spdk_bs_dev *bs_create_blob_bs_dev(struct spdk_blob *blob);
struct spdk_io_channel *blob_esnap_get_io_channel(struct spdk_io_channel *ch,
                                                  struct spdk_blob *blob);

/* Unit Conversions
 *
 * The blobstore works with several different units:
 * - Byte: Self explanatory
 * - LBA: The logical blocks on the backing storage device.
 * - Page: The read/write units of blobs and metadata. This is
 *         an offset into a blob in units of 4KiB.
 * - Cluster Index: The disk is broken into a sequential list of
 *		    clusters. This is the offset from the beginning.
 *
 * NOTE: These conversions all act on simple magnitudes, not with any sort
 *        of knowledge about the blobs themselves. For instance, converting
 *        a page to an lba with the conversion function below simply converts
 *        a number of pages to an equivalent number of lbas, but that
 *        lba certainly isn't the right lba that corresponds to a page offset
 *        for a particular blob.
 */
static inline uint64_t
bs_byte_to_lba(struct spdk_blob_store *bs, uint64_t length) {
  assert(length % bs->dev->blocklen == 0);

  return length / bs->dev->blocklen;
}

static inline uint64_t
bs_dev_byte_to_lba(struct spdk_bs_dev *bs_dev, uint64_t length) {
  assert(length % bs_dev->blocklen == 0);

  return length / bs_dev->blocklen;
}

static inline uint64_t
bs_page_to_lba(struct spdk_blob_store *bs, uint64_t page) {
  return page * SPDK_BS_PAGE_SIZE / bs->dev->blocklen;
}

static inline uint64_t
bs_md_page_to_lba(struct spdk_blob_store *bs, uint32_t page) {
  assert(page < bs->md_len);
  return bs_page_to_lba(bs, page + bs->md_start);
}

static inline uint64_t
bs_dev_page_to_lba(struct spdk_bs_dev *bs_dev, uint64_t page) {
  return page * SPDK_BS_PAGE_SIZE / bs_dev->blocklen;
}

static inline uint64_t
bs_io_unit_per_page(struct spdk_blob_store *bs) {
  return SPDK_BS_PAGE_SIZE / bs->io_unit_size;
}

static inline uint64_t
bs_io_unit_to_page(struct spdk_blob_store *bs, uint64_t io_unit) {
  return io_unit / bs_io_unit_per_page(bs);
}

static inline uint64_t
bs_cluster_to_page(struct spdk_blob_store *bs, uint32_t cluster) {
  return (uint64_t)cluster * bs->pages_per_cluster;
}

static inline uint32_t
bs_page_to_cluster(struct spdk_blob_store *bs, uint64_t page) {
  assert(page % bs->pages_per_cluster == 0);

  return page / bs->pages_per_cluster;
}

static inline uint64_t
bs_cluster_to_lba(struct spdk_blob_store *bs, uint32_t cluster) {
  assert(bs->cluster_sz / bs->dev->blocklen > 0);

  return (uint64_t)cluster * (bs->cluster_sz / bs->dev->blocklen);
}

static inline uint32_t
bs_lba_to_cluster(struct spdk_blob_store *bs, uint64_t lba) {
  assert(lba % (bs->cluster_sz / bs->dev->blocklen) == 0);

  return lba / (bs->cluster_sz / bs->dev->blocklen);
}

static inline uint64_t
bs_io_unit_to_back_dev_lba(struct spdk_blob *blob, uint64_t io_unit) {
  return io_unit * (blob->bs->io_unit_size / blob->back_bs_dev->blocklen);
}

static inline uint64_t
bs_cluster_to_extent_table_id(uint64_t cluster_num) {
  return cluster_num / SPDK_EXTENTS_PER_EP;
}

static inline uint32_t *
bs_cluster_to_extent_page(struct spdk_blob *blob, uint64_t cluster_num) {
  uint64_t extent_table_id = bs_cluster_to_extent_table_id(cluster_num);

  assert(blob->use_extent_table);
  assert(extent_table_id < blob->active.extent_pages_array_size);

  return &blob->active.extent_pages[extent_table_id];
}

static inline uint64_t
bs_io_units_per_cluster(struct spdk_blob *blob) {
  uint64_t io_units_per_cluster;
  uint8_t shift = blob->bs->pages_per_cluster_shift;

  if (shift != 0) {
    io_units_per_cluster = bs_io_unit_per_page(blob->bs) << shift;
  } else {
    io_units_per_cluster = bs_io_unit_per_page(blob->bs) * blob->bs->pages_per_cluster;
  }

  return io_units_per_cluster;
}

/* End basic conversions */

static inline uint64_t
bs_blobid_to_page(spdk_blob_id id) {
  return id & 0xFFFFFFFF;
}

/* The blob id is a 64 bit number. The lower 32 bits are the page_idx. The upper
 * 32 bits are not currently used. Stick a 1 there just to catch bugs where the
 * code assumes blob id == page_idx.
 */
static inline spdk_blob_id
bs_page_to_blobid(uint64_t page_idx) {
  if (page_idx > UINT32_MAX) {
    return SPDK_BLOBID_INVALID;
  }
  return SPDK_BLOB_BLOBID_HIGH_BIT | page_idx;
}

/* Given an io unit offset into a blob, look up the LBA for the
 * start of that io unit.
 */
static inline uint64_t
bs_blob_io_unit_to_lba(struct spdk_blob *blob, uint64_t io_unit) {
  uint64_t lba;
  uint64_t pages_per_cluster;
  uint8_t shift;
  uint64_t io_units_per_cluster;
  uint64_t io_units_per_page;
  uint64_t page;

  page              = bs_io_unit_to_page(blob->bs, io_unit);

  pages_per_cluster = blob->bs->pages_per_cluster;
  shift             = blob->bs->pages_per_cluster_shift;
  io_units_per_page = bs_io_unit_per_page(blob->bs);

  assert(page < blob->active.num_clusters * pages_per_cluster);

  if (shift != 0) {
    io_units_per_cluster = io_units_per_page << shift;
    lba                  = blob->active.clusters[page >> shift];
  } else {
    io_units_per_cluster = io_units_per_page * pages_per_cluster;
    lba                  = blob->active.clusters[page / pages_per_cluster];
  }
  lba += io_unit % io_units_per_cluster;
  return lba;
}

/* Given an io_unit offset into a blob, look up the number of io_units until the
 * next cluster boundary.
 */
static inline uint32_t
bs_num_io_units_to_cluster_boundary(struct spdk_blob *blob, uint64_t io_unit) {
  uint64_t io_units_per_cluster;

  io_units_per_cluster = bs_io_units_per_cluster(blob);

  return io_units_per_cluster - (io_unit % io_units_per_cluster);
}

/* Given an io_unit offset into a blob, look up the number of pages into blob to beginning of current cluster */
static inline uint32_t
bs_io_unit_to_cluster_start(struct spdk_blob *blob, uint64_t io_unit) {
  uint64_t pages_per_cluster;
  uint64_t page;

  pages_per_cluster = blob->bs->pages_per_cluster;
  page              = bs_io_unit_to_page(blob->bs, io_unit);

  return page - (page % pages_per_cluster);
}

/* Given an io_unit offset into a blob, look up the number of pages into blob to beginning of current cluster */
static inline uint32_t
bs_io_unit_to_cluster_number(struct spdk_blob *blob, uint64_t io_unit) {
  uint64_t pages_per_cluster = blob->bs->pages_per_cluster;
  uint8_t shift              = blob->bs->pages_per_cluster_shift;
  uint32_t page_offset;

  page_offset = io_unit / bs_io_unit_per_page(blob->bs);
  if (shift != 0) {
    return page_offset >> shift;
  } else {
    return page_offset / pages_per_cluster;
  }
}

/* Given an io unit offset into a blob, look up if it is from allocated cluster. */
static inline bool
bs_io_unit_is_allocated(struct spdk_blob *blob, uint64_t io_unit) {
  uint64_t lba;
  uint64_t page;
  uint64_t pages_per_cluster;
  uint8_t shift;

  shift             = blob->bs->pages_per_cluster_shift;
  pages_per_cluster = blob->bs->pages_per_cluster;
  page              = bs_io_unit_to_page(blob->bs, io_unit);

  assert(page < blob->active.num_clusters * pages_per_cluster);

  if (shift != 0) {
    lba = blob->active.clusters[page >> shift];
  } else {
    lba = blob->active.clusters[page / pages_per_cluster];
  }

  if (lba == 0) {
    assert(spdk_blob_is_thin_provisioned(blob));
    return false;
  } else {
    return true;
  }
}

#endif
