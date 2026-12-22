/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2019 Intel Corporation.
 *   All rights reserved.
 */

#include "spdk_cunit.h"
#include "spdk/bdev_module.h"
#include "spdk/blob.h"
#include "spdk/blob_bdev.h"
#include "spdk/string.h"
#include "spdk/stdinc.h"

#include "blobfs/bdev/blobfs_fuse.h"
#include "common/lib/ut_multithread.c"
#include "unit/lib/blob/bs_dev_common.c"
#include "blobfs/blobfs.c"
#include "blobfs/tree.c"

DEFINE_STUB(spdk_mempool_lookup, struct spdk_mempool *, (const char *name), NULL);
DEFINE_STUB(spdk_memory_domain_memzero, int, (struct spdk_memory_domain *src_domain,
		void *src_domain_ctx, struct iovec *iov, uint32_t iovcnt,
		void (*cpl_cb)(void *, int), void *cpl_cb_arg), 0);

int g_fserrno;

bool g_bdev_create_bs_dev_ext_fail = false;
bool g_fs_load_fail = false;
bool g_fs_unload_fail = false;
bool g_bs_bdev_claim_fail = false;
bool g_blobfs_fuse_start_fail = false;
static struct blobfs_bdev_operation_ctx *g_fs_ctx;

const char *g_bdev_name = "ut_bdev";
struct spdk_bdev g_bdev;

static void
bs_dev_destroy(struct spdk_bs_dev *dev)
{
}

static struct spdk_bdev *
bs_dev_get_base_bdev(struct spdk_bs_dev *dev)
{
	return &g_bdev;
}

int
spdk_bdev_create_bs_dev_ext(const char *bdev_name, spdk_bdev_event_cb_t event_cb,
			    void *event_ctx, struct spdk_bs_dev **_bs_dev)
{
	static struct spdk_bs_dev bs_dev;

	if (g_bdev_create_bs_dev_ext_fail) {
		return -EINVAL;
	}

	bs_dev.destroy = bs_dev_destroy;
	bs_dev.get_base_bdev = bs_dev_get_base_bdev;

	*_bs_dev = &bs_dev;

	return 0;
}

static void
mock_fs_load(struct spdk_bs_dev *dev, fs_send_request_fn send_request_fn,
	     spdk_fs_op_with_handle_complete cb_fn, void *cb_arg)
{
	int rc = 0;

	if (g_fs_load_fail) {
		rc = -1;
	}

	cb_fn(cb_arg, NULL, rc);

	return;
}

static void
mock_fs_unload(struct spdk_filesystem *fs, spdk_fs_op_complete cb_fn, void *cb_arg)
{
	int rc = 0;

	if (g_fs_unload_fail) {
		rc = -1;
	}

	cb_fn(cb_arg, rc);
	return;
}

static void
mock_fs_init(struct spdk_bs_dev *dev, struct spdk_blobfs_opts *opt,
	     fs_send_request_fn send_request_fn,
	     spdk_fs_op_with_handle_complete cb_fn, void *cb_arg)
{
	int rc = 0;

	if (g_fs_load_fail) {
		rc = -1;
	}

	cb_fn(cb_arg, NULL, rc);
	return;
}

int
spdk_bs_bdev_claim(struct spdk_bs_dev *bs_dev, struct spdk_bdev_module *module)
{
	if (g_bs_bdev_claim_fail) {
		return -1;
	}

	return 0;
}

int
blobfs_fuse_start(const char *bdev_name, const char *mountpoint, struct spdk_filesystem *fs,
		  blobfs_fuse_unmount_cb cb_fn, void *cb_arg, struct spdk_blobfs_fuse **_bfuse)
{
	if (g_blobfs_fuse_start_fail) {
		return -1;
	}

	/* store the ctx for unmount operation */
	g_fs_ctx = cb_arg;

	return 0;
}

void
spdk_bdev_close(struct spdk_bdev_desc *desc)
{
}

static int
mock_thread_send_msg(const struct spdk_thread *thread, spdk_msg_fn fn, void *ctx)
{
	fn(ctx);
	return 0;
}

static struct spdk_thread *
mock_get_thread(void)
{
	struct spdk_thread *thd = (struct spdk_thread *)0x1;

	return thd;
}

const char *
spdk_bdev_get_name(const struct spdk_bdev *bdev)
{
	return g_bdev_name;
}

#define spdk_fs_load mock_fs_load
#define spdk_fs_unload mock_fs_unload
#define spdk_fs_init mock_fs_init
#define spdk_thread_send_msg mock_thread_send_msg
#define spdk_get_thread mock_get_thread
#include "blobfs/bdev/blobfs_bdev.c"
#undef spdk_fs_load
#undef spdk_fs_unload
#undef spdk_fs_init
#undef spdk_thread_send_msg
#undef spdk_get_thread

void
blobfs_fuse_send_request(fs_request_fn fn, void *arg)
{
}

void
blobfs_fuse_stop(struct spdk_blobfs_fuse *bfuse)
{
}

static void
blobfs_bdev_op_complete(void *cb_arg, int fserrno)
{
	g_fserrno = fserrno;
}

static void
spdk_blobfs_bdev_detect_test(void)
{
	/* spdk_bdev_create_bs_dev_ext() fails */
	g_bdev_create_bs_dev_ext_fail = true;
	spdk_blobfs_bdev_detect(g_bdev_name, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_bdev_create_bs_dev_ext_fail = false;

	/* spdk_fs_load() fails */
	g_fs_load_fail = true;
	spdk_blobfs_bdev_detect(g_bdev_name, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_fs_load_fail = false;

	/* spdk_fs_unload() fails */
	g_fs_unload_fail = true;
	spdk_blobfs_bdev_detect(g_bdev_name, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_fs_unload_fail = false;

	/* no fail */
	spdk_blobfs_bdev_detect(g_bdev_name, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno == 0);
}

static void
spdk_blobfs_bdev_create_test(void)
{
	uint32_t cluster_sz = 1024 * 1024;

	/* spdk_bdev_create_bs_dev_ext() fails */
	g_bdev_create_bs_dev_ext_fail = true;
	spdk_blobfs_bdev_create(g_bdev_name, cluster_sz, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_bdev_create_bs_dev_ext_fail = false;

	/* spdk_bs_bdev_claim() fails */
	g_bs_bdev_claim_fail = true;
	spdk_blobfs_bdev_create(g_bdev_name, cluster_sz, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_bs_bdev_claim_fail = false;

	/* spdk_fs_init() fails */
	g_fs_load_fail = true;
	spdk_blobfs_bdev_create(g_bdev_name, cluster_sz, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_fs_load_fail = false;

	/* spdk_fs_unload() fails */
	g_fs_unload_fail = true;
	spdk_blobfs_bdev_create(g_bdev_name, cluster_sz, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_fs_unload_fail = false;

	/* no fail */
	spdk_blobfs_bdev_create(g_bdev_name, cluster_sz, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno == 0);
}

static void
spdk_blobfs_bdev_mount_test(void)
{
#ifdef SPDK_CONFIG_FUSE
	const char *mountpoint = "/mnt";

	/* spdk_bdev_create_bs_dev_ext() fails */
	g_bdev_create_bs_dev_ext_fail = true;
	spdk_blobfs_bdev_mount(g_bdev_name, mountpoint, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_bdev_create_bs_dev_ext_fail = false;

	/* spdk_bs_bdev_claim() fails */
	g_bs_bdev_claim_fail = true;
	spdk_blobfs_bdev_mount(g_bdev_name, mountpoint, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_bs_bdev_claim_fail = false;

	/* spdk_fs_load() fails */
	g_fs_load_fail = true;
	spdk_blobfs_bdev_mount(g_bdev_name, mountpoint, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_fs_load_fail = false;

	/* blobfs_fuse_start() fails */
	g_blobfs_fuse_start_fail = true;
	spdk_blobfs_bdev_mount(g_bdev_name, mountpoint, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno != 0);

	g_blobfs_fuse_start_fail = false;

	/* no fail */
	spdk_blobfs_bdev_mount(g_bdev_name, mountpoint, blobfs_bdev_op_complete, NULL);
	CU_ASSERT(g_fserrno == 0);
	CU_ASSERT(g_fs_ctx != NULL);

	/* after mount operation success , we need make sure unmount operation success */
	blobfs_bdev_unmount(g_fs_ctx);
	CU_ASSERT(g_fserrno == 0);
#endif
}

struct create_result {
	int rc;
	uint64_t count;
	uint64_t clusters[2];
	int inspect_rc;
};

static void
record_completion(void *arg, int rc)
{
	*(int *)arg = rc;
}

static void
record_create_result(void *arg, int rc)
{
	struct create_result *result = arg;

	CU_ASSERT_EQUAL(result->rc, -EINPROGRESS);
	result->rc = rc;
}

static void
record_filesystem(void *arg, struct spdk_filesystem *fs, int rc)
{
	CU_ASSERT_EQUAL(rc, 0);
	*(struct spdk_filesystem **)arg = fs;
}

static void
record_open_file(void *arg, struct spdk_file *file, int rc)
{
	CU_ASSERT_EQUAL(rc, 0);
	*(struct spdk_file **)arg = rc == 0 ? file : NULL;
}

static int
inspect_allocation(void *arg, const uint64_t *clusters, uint64_t count)
{
	struct create_result *result = arg;

	result->count = count;
	if (count != SPDK_COUNTOF(result->clusters)) {
		return -EINVAL;
	}
	memcpy(result->clusters, clusters, sizeof(result->clusters));
	return result->inspect_rc;
}

static void
poll_blobfs_cache(void)
{
	struct spdk_thread *md_thread = spdk_get_thread();
	struct spdk_thread *cache_thread = g_cache_pool_thread;

	spdk_set_thread(cache_thread);
	for (unsigned int i = 0; i < 32; ++i) {
		spdk_thread_poll(cache_thread, 0, 0);
		if (spdk_thread_is_exited(cache_thread)) {
			spdk_thread_destroy(cache_thread);
			break;
		}
		if (g_fs_count != 0 && g_cache_pool != NULL) {
			break;
		}
	}
	spdk_set_thread(md_thread);
}

static void
spdk_blobfs_create_ext_test(void)
{
	const char *names[] = {"direct", "during-checkpoint"};
	const struct spdk_file_writer writer = {0x04030201, UINT64_C(0x8c0b0a0908070605)};
	const uint8_t encoded[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 0x8c};
	struct create_result created[SPDK_COUNTOF(names)] = {
		{.rc = -EINPROGRESS}, {.rc = -EINPROGRESS},
	};
	struct create_result rejected = {.rc = -EINPROGRESS, .inspect_rc = -EBUSY};
	struct spdk_filesystem *fs = NULL;
	int checkpoint_rc = -EINPROGRESS;
	int rc;

	SPDK_CU_ASSERT_FATAL(allocate_threads(1) == 0);
	set_thread(0);
	g_dev_buffer = calloc(1, DEV_BUFFER_SIZE);
	SPDK_CU_ASSERT_FATAL(g_dev_buffer != NULL);
	spdk_fs_init(init_dev(), NULL, NULL, record_filesystem, &fs);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(fs != NULL);
	poll_blobfs_cache();

	const uint64_t length = spdk_bs_get_cluster_size(fs->bs) + 7;
	spdk_fs_create_file_ext_async(fs, names[0], length, &writer, inspect_allocation,
				      record_create_result, &created[0]);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(created[0].rc == 0);
	CU_ASSERT_EQUAL(created[0].count, 2);
	CU_ASSERT_EQUAL(spdk_file_get_length(fs_find_file(fs, names[0])), length);

	spdk_fs_checkpoint_async(fs, record_completion, &checkpoint_rc);
	SPDK_CU_ASSERT_FATAL(fs->bs->checkpoint_in_progress);
	spdk_fs_create_file_ext_async(fs, names[1], length, &writer, inspect_allocation,
				      record_create_result, &created[1]);
	struct spdk_bs_checkpoint_waiter *waiter = TAILQ_FIRST(&fs->bs->checkpoint_waits);
	SPDK_CU_ASSERT_FATAL(waiter != NULL);
	CU_ASSERT_EQUAL(waiter->kind, BS_CKPT_WAIT_CREATE);
	CU_ASSERT_EQUAL(created[1].rc, -EINPROGRESS);
	poll_threads();
	CU_ASSERT_EQUAL(checkpoint_rc, 0);
	SPDK_CU_ASSERT_FATAL(created[1].rc == 0);
	CU_ASSERT_EQUAL(created[1].count, 2);
	CU_ASSERT_EQUAL(spdk_file_get_length(fs_find_file(fs, names[1])), length);
	for (size_t i = 0; i < SPDK_COUNTOF(names); ++i) {
		struct spdk_file *file = fs_find_file(fs, names[i]);
		const struct spdk_file_writer *w = spdk_file_get_writer(file);
		uint64_t lba = bs_md_page_to_lba(fs->bs, bs_blobid_to_page(file->blobid));
		struct spdk_blob_md_page *root = (void *)&g_dev_buffer[lba * DEV_BUFFER_BLOCKLEN];
		const void *value;
		size_t len;

		SPDK_CU_ASSERT_FATAL(w != NULL);
		CU_ASSERT_EQUAL(w->node_id, writer.node_id);
		CU_ASSERT_EQUAL(w->boot_inc, writer.boot_inc);
		SPDK_CU_ASSERT_FATAL(fs_md_page_find_xattr(root, "writer", &value, &len) == 0);
		SPDK_CU_ASSERT_FATAL(len == sizeof(encoded));
		CU_ASSERT_EQUAL(memcmp(value, encoded, len), 0);
	}
	rc = -EINPROGRESS;
	spdk_fs_create_file_ext_async(fs, "L1", length, NULL, NULL, record_completion, &rc);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(rc == 0);

	const uint64_t free_clusters = spdk_bs_free_cluster_count(fs->bs);
	const uint32_t blob_count = spdk_bit_array_count_set(fs->bs->used_blobids);
	spdk_fs_create_file_ext_async(fs, "rejected", length, &writer, inspect_allocation,
				      record_create_result, &rejected);
	poll_threads();
	CU_ASSERT_EQUAL(rejected.rc, -EBUSY);
	CU_ASSERT_EQUAL(rejected.count, 2);
	CU_ASSERT_PTR_NULL(fs_find_file(fs, "rejected"));
	CU_ASSERT_EQUAL(spdk_bs_free_cluster_count(fs->bs), free_clusters);
	CU_ASSERT_EQUAL(spdk_bit_array_count_set(fs->bs->used_blobids), blob_count);
	struct spdk_file *entry;
	TAILQ_FOREACH(entry, &fs->files, tailq) {
		CU_ASSERT_STRING_NOT_EQUAL(entry->name, "rejected");
	}

	rc = -EINPROGRESS;
	spdk_fs_unload(fs, record_completion, &rc);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(rc == 0);
	poll_blobfs_cache();
	SPDK_CU_ASSERT_FATAL(g_cache_pool_thread == NULL);

	fs = NULL;
	spdk_fs_load(init_dev(), NULL, record_filesystem, &fs);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(fs != NULL);
	poll_blobfs_cache();
	SPDK_CU_ASSERT_FATAL(fs_find_file(fs, "L1") != NULL);
	CU_ASSERT_PTR_NULL(spdk_file_get_writer(fs_find_file(fs, "L1")));
	for (size_t i = 0; i < SPDK_COUNTOF(names); ++i) {
		struct spdk_file *file = NULL;
		const void *value = NULL;
		size_t value_len = 0;
		uint64_t *clusters, count;

		struct spdk_file *recovered = fs_find_file(fs, names[i]);
		SPDK_CU_ASSERT_FATAL(recovered != NULL);
		CU_ASSERT_PTR_NULL(recovered->blob);
		const struct spdk_file_writer *w = spdk_file_get_writer(recovered);
		SPDK_CU_ASSERT_FATAL(w != NULL);
		CU_ASSERT_EQUAL(w->node_id, writer.node_id);
		CU_ASSERT_EQUAL(w->boot_inc, writer.boot_inc);
		spdk_fs_open_file_async(fs, names[i], 0, record_open_file, &file);
		poll_threads();
		SPDK_CU_ASSERT_FATAL(file != NULL);
		CU_ASSERT_EQUAL(spdk_file_get_length(file), length);
		CU_ASSERT_EQUAL(file->blob->clear_method,
				i == 0 ? BLOB_CLEAR_WITH_NONE : BLOB_CLEAR_WITH_DEFAULT);
		rc = spdk_blob_get_xattr_value(file->blob, "length", &value, &value_len);
		SPDK_CU_ASSERT_FATAL(rc == 0 && value_len == sizeof(length));
		CU_ASSERT_EQUAL(memcmp(value, &length, sizeof(length)), 0);
		spdk_file_get_clusters(file, &clusters, &count);
		SPDK_CU_ASSERT_FATAL(count == SPDK_COUNTOF(created[i].clusters));
		CU_ASSERT_EQUAL(memcmp(clusters, created[i].clusters, sizeof(created[i].clusters)), 0);

		rc = -EINPROGRESS;
		spdk_file_close_async(file, record_completion, &rc);
		poll_threads();
		SPDK_CU_ASSERT_FATAL(rc == 0);
	}
	CU_ASSERT_PTR_NULL(fs_find_file(fs, "rejected"));
	CU_ASSERT_EQUAL(spdk_bs_free_cluster_count(fs->bs), free_clusters);
	CU_ASSERT_EQUAL(spdk_bit_array_count_set(fs->bs->used_blobids), blob_count);

	rc = -EINPROGRESS;
	spdk_fs_unload(fs, record_completion, &rc);
	poll_threads();
	SPDK_CU_ASSERT_FATAL(rc == 0);
	poll_blobfs_cache();
	SPDK_CU_ASSERT_FATAL(g_cache_pool_thread == NULL);
	free(g_dev_buffer);
	free_threads();
}

int
main(int argc, char **argv)
{
	CU_pSuite	suite = NULL;
	unsigned int	num_failures;

	CU_set_error_action(CUEA_ABORT);
	CU_initialize_registry();

	suite = CU_add_suite("blobfs_bdev_ut", NULL, NULL);

	CU_ADD_TEST(suite, spdk_blobfs_bdev_detect_test);
	CU_ADD_TEST(suite, spdk_blobfs_bdev_create_test);
	CU_ADD_TEST(suite, spdk_blobfs_bdev_mount_test);
	CU_ADD_TEST(suite, spdk_blobfs_create_ext_test);

	CU_basic_set_mode(CU_BRM_VERBOSE);
	CU_basic_run_tests();
	num_failures = CU_get_number_of_failures();
	CU_cleanup_registry();

	return num_failures;
}
