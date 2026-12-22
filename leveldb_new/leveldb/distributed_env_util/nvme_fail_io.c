#define _GNU_SOURCE

#include "distributed_env_util/nvme_fail_io.h"
#include "elsmtree_ha_probe.h"

#include <assert.h>
#include <elf.h>
#include <errno.h>
#include <fcntl.h>
#include <link.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "bdev_nvme.h"
#define nvme_ns_tree spdk_internal_nvme_ns_tree
#include "nvme_internal.h"
#undef nvme_ns_tree
#include "spdk/bdev.h"
#include "spdk/log.h"
#include "spdk/nvme.h"
#include "spdk/string.h"
#include "spdk/thread.h"
#include "spdk/util.h"

#include <inttypes.h>
#include <stdio.h>
#include <time.h>

/* libspdk_bdev_nvme.so is built with spdk_blank.map (local: *). The helpers
 * we need exist in .symtab but are not exported, and rebuild_code=2 never
 * rebuilds SPDK. Resolve them once from the loaded object's symbol table. */

typedef struct nvme_ctrlr* (*nvme_ctrlr_get_by_name_fn)(const char* name);
typedef void (*nvme_ctrlr_op_rpc_fn)(struct nvme_ctrlr* nvme_ctrlr,
                                     enum nvme_ctrlr_op op,
                                     bdev_nvme_ctrlr_op_cb cb_fn, void* cb_arg);
typedef void (*bdev_nvme_abort_retry_ios_fn)(
    struct nvme_bdev_channel* nbdev_ch);
typedef int (*bdev_nvme_delete_fn)(const char* name,
                                   const struct nvme_path_id* path_id);
typedef int (*bdev_nvme_create_fn)(struct spdk_nvme_transport_id* trid,
                                   const char* base_name, const char** names,
                                   uint32_t count,
                                   spdk_bdev_create_nvme_fn cb_fn, void* cb_ctx,
                                   struct spdk_nvme_ctrlr_opts* drv_opts,
                                   struct nvme_ctrlr_opts* bdev_opts,
                                   bool multipath);

struct fail_io_syms {
  nvme_ctrlr_get_by_name_fn get_by_name;
  nvme_ctrlr_op_rpc_fn op_rpc;
  bdev_nvme_abort_retry_ios_fn abort_retry_ios;
  bdev_nvme_delete_fn detach;
  bdev_nvme_create_fn attach;
};

struct fail_io_ctx {
  struct nvme_ctrlr* nvme_ctrlr;
  struct spdk_thread* orig_thread;
  void (*cb_fn)(void* cb_arg, int rc);
  void* cb_arg;
  int rc;
  char name[128];
};

#ifdef ELSMTREE_HA_FA_TS
static uint64_t fa_realtime_ns(void) {
  struct timespec ts;

  clock_gettime(CLOCK_REALTIME, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}
#endif

static void fa_ts(const char* tag, const char* name) {
#ifdef ELSMTREE_HA_FA_TS
  fprintf(stderr, "FA_TS tag=%s realtime_ns=%" PRIu64 " name=%s\n", tag,
          fa_realtime_ns(), name != NULL ? name : "");
  fflush(stderr);
#else
  (void)tag;
  (void)name;
#endif
}

static void fa_ts_rc(const char* tag, const char* name, int rc) {
#ifdef ELSMTREE_HA_FA_TS
  fprintf(stderr, "FA_TS tag=%s realtime_ns=%" PRIu64 " name=%s rc=%d\n", tag,
          fa_realtime_ns(), name != NULL ? name : "", rc);
  fflush(stderr);
#else
  (void)tag;
  (void)name;
  (void)rc;
#endif
}

struct elf_sym_query {
  const char* lib_needle;
  const char* sym_name;
  void* addr;
};

static struct fail_io_syms g_fail_io_syms;
static pthread_once_t g_fail_io_syms_once = PTHREAD_ONCE_INIT;

static void* elf_find_sym(const char* path, uintptr_t load_bias,
                          const char* name) {
  struct stat st;
  const ElfW(Ehdr) * eh;
  const ElfW(Shdr) * sh;
  const ElfW(Shdr)* sym_sh = NULL;
  const ElfW(Sym) * syms;
  const char* strs;
  void* mapped;
  size_t nsyms;
  size_t i;
  int fd;
  void* addr = NULL;

  fd = open(path, O_RDONLY);
  if (fd < 0) {
    return NULL;
  }
  if (fstat(fd, &st) != 0 || st.st_size <= 0) {
    close(fd);
    return NULL;
  }
  mapped = mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
  close(fd);
  if (mapped == MAP_FAILED) {
    return NULL;
  }
  eh = mapped;
  if (memcmp(eh->e_ident, ELFMAG, SELFMAG) != 0 || eh->e_shoff == 0 ||
      eh->e_shentsize != sizeof(ElfW(Shdr))) {
    munmap(mapped, (size_t)st.st_size);
    return NULL;
  }
  sh = (const ElfW(Shdr)*)((const char*)mapped + eh->e_shoff);
  for (i = 0; i < eh->e_shnum; ++i) {
    if (sh[i].sh_type == SHT_SYMTAB) {
      sym_sh = &sh[i];
      break;
    }
  }
  if (sym_sh == NULL || sym_sh->sh_link >= eh->e_shnum ||
      sh[sym_sh->sh_link].sh_type != SHT_STRTAB ||
      sym_sh->sh_entsize != sizeof(ElfW(Sym))) {
    munmap(mapped, (size_t)st.st_size);
    return NULL;
  }
  syms = (const ElfW(Sym)*)((const char*)mapped + sym_sh->sh_offset);
  strs = (const char*)mapped + sh[sym_sh->sh_link].sh_offset;
  nsyms = sym_sh->sh_size / sizeof(ElfW(Sym));
  for (i = 0; i < nsyms; ++i) {
    if (syms[i].st_name == 0 || syms[i].st_value == 0) {
      continue;
    }
    if (ELF64_ST_TYPE(syms[i].st_info) != STT_FUNC) {
      continue;
    }
    if (strcmp(strs + syms[i].st_name, name) == 0) {
      addr = (void*)(load_bias + (uintptr_t)syms[i].st_value);
      break;
    }
  }
  munmap(mapped, (size_t)st.st_size);
  return addr;
}

static int phdr_find_sym(struct dl_phdr_info* info, size_t size, void* data) {
  struct elf_sym_query* q = data;

  (void)size;
  if (info->dlpi_name == NULL || info->dlpi_name[0] == '\0') {
    return 0;
  }
  if (strstr(info->dlpi_name, q->lib_needle) == NULL) {
    return 0;
  }
  q->addr =
      elf_find_sym(info->dlpi_name, (uintptr_t)info->dlpi_addr, q->sym_name);
  return q->addr != NULL ? 1 : 0;
}

static void* lookup_bdev_nvme_sym(const char* name) {
  struct elf_sym_query q = {
      .lib_needle = "libspdk_bdev_nvme.so",
      .sym_name = name,
      .addr = NULL,
  };

  dl_iterate_phdr(phdr_find_sym, &q);
  return q.addr;
}

static void resolve_fail_io_syms(void) {
  g_fail_io_syms.get_by_name =
      (nvme_ctrlr_get_by_name_fn)lookup_bdev_nvme_sym("nvme_ctrlr_get_by_name");
  g_fail_io_syms.op_rpc =
      (nvme_ctrlr_op_rpc_fn)lookup_bdev_nvme_sym("nvme_ctrlr_op_rpc");
  g_fail_io_syms.abort_retry_ios =
      (bdev_nvme_abort_retry_ios_fn)lookup_bdev_nvme_sym(
          "bdev_nvme_abort_retry_ios");
  g_fail_io_syms.detach =
      (bdev_nvme_delete_fn)lookup_bdev_nvme_sym("bdev_nvme_delete");
  g_fail_io_syms.attach =
      (bdev_nvme_create_fn)lookup_bdev_nvme_sym("bdev_nvme_create");
  if (g_fail_io_syms.get_by_name == NULL || g_fail_io_syms.op_rpc == NULL) {
    SPDK_ERRLOG(
        "fail_io_without_detach: missing bdev_nvme symbols "
        "get_by_name=%p op_rpc=%p\n",
        (void*)g_fail_io_syms.get_by_name, (void*)g_fail_io_syms.op_rpc);
  }
  if (g_fail_io_syms.detach == NULL || g_fail_io_syms.attach == NULL) {
    SPDK_ERRLOG(
        "add_replica nvme: missing bdev_nvme symbols "
        "detach=%p attach=%p\n",
        (void*)g_fail_io_syms.detach, (void*)g_fail_io_syms.attach);
  }
  if (g_fail_io_syms.abort_retry_ios == NULL) {
    SPDK_WARNLOG(
        "add_replica nvme: missing bdev_nvme_abort_retry_ios symbol\n");
  }
}

void SpdkAbortNvmeBdevRetryIosOnCurrentThread(struct spdk_bdev_desc* desc) {
  if (desc == NULL) {
    return;
  }
  pthread_once(&g_fail_io_syms_once, resolve_fail_io_syms);
  if (g_fail_io_syms.abort_retry_ios == NULL) {
    return;
  }

  struct spdk_bdev* bdev = spdk_bdev_desc_get_bdev(desc);
  if (bdev == NULL || strcmp(spdk_bdev_get_module_name(bdev), "nvme") != 0) {
    return;
  }

  struct nvme_bdev* nbdev = SPDK_CONTAINEROF(bdev, struct nvme_bdev, disk);
  struct spdk_io_channel* mod_ch = spdk_get_io_channel(nbdev);
  if (mod_ch != NULL) {
    g_fail_io_syms.abort_retry_ios(
        (struct nvme_bdev_channel*)spdk_io_channel_get_ctx(mod_ch));
    spdk_put_io_channel(mod_ch);
  }
}

static const struct fail_io_syms* fail_io_syms(void) {
  pthread_once(&g_fail_io_syms_once, resolve_fail_io_syms);
  if (g_fail_io_syms.get_by_name == NULL || g_fail_io_syms.op_rpc == NULL) {
    return NULL;
  }
  return &g_fail_io_syms;
}

static void fail_io_complete_on_orig(void* arg) {
  struct fail_io_ctx* ctx = arg;

  ctx->cb_fn(ctx->cb_arg, ctx->rc);
  free(ctx);
}

static void fail_io_finish(void* cb_arg, int rc) {
  struct fail_io_ctx* ctx = cb_arg;

  ctx->rc = rc;
  fa_ts_rc("fail_nvme_c_done", ctx->name, rc);
  if (ctx->orig_thread == spdk_get_thread()) {
    fail_io_complete_on_orig(ctx);
    return;
  }
  spdk_thread_send_msg(ctx->orig_thread, fail_io_complete_on_orig, ctx);
}

static struct nvme_ctrlr* lookup_nvme_ctrlr(const char* name) {
  const struct fail_io_syms* syms;
  struct nvme_ctrlr* nvme_ctrlr;
  struct spdk_bdev* bdev;
  struct nvme_bdev* nbdev;

  if (name == NULL) {
    return NULL;
  }
  syms = fail_io_syms();
  if (syms == NULL) {
    return NULL;
  }

  nvme_ctrlr = syms->get_by_name(name);
  if (nvme_ctrlr != NULL) {
    return nvme_ctrlr;
  }

  bdev = spdk_bdev_get_by_name(name);
  if (bdev == NULL) {
    return NULL;
  }
  if (strcmp(spdk_bdev_get_module_name(bdev), "nvme") != 0) {
    return NULL;
  }
  nbdev = SPDK_CONTAINEROF(bdev, struct nvme_bdev, disk);
  return TAILQ_FIRST(&nbdev->nbdev_ctrlr->ctrlrs);
}

static void abort_reconnect_then_disable(void* arg) {
  struct fail_io_ctx* ctx = arg;
  struct nvme_ctrlr* nvme_ctrlr = ctx->nvme_ctrlr;
  const struct fail_io_syms* syms;
  bool aborted_reconnect_poller = false;
  bool clear_ctrlr_reset_state = false;

  assert(nvme_ctrlr->thread == spdk_get_thread());
  fa_ts("fail_nvme_c_enter", ctx->name);
  syms = fail_io_syms();
  if (syms == NULL) {
    fail_io_finish(ctx, -ENOENT);
    return;
  }

  pthread_mutex_lock(&nvme_ctrlr->mutex);
  if (nvme_ctrlr->destruct) {
    pthread_mutex_unlock(&nvme_ctrlr->mutex);
    fa_ts("fail_nvme_destruct", ctx->name);
    fail_io_finish(ctx, -ENXIO);
    return;
  }
  if (nvme_ctrlr->disabled) {
    pthread_mutex_unlock(&nvme_ctrlr->mutex);
    fa_ts("fail_nvme_already_disabled", ctx->name);
    fail_io_finish(ctx, 0);
    return;
  }

  if (nvme_ctrlr->reset_detach_poller != NULL) {
    /* Dead-target reconnect_poll_async can block in rdma_get_cm_event
     * (replica_ha_std1: metadata_daemon reactor stuck, Apply harvest CreateFile
     * never returns). fail() + skip-CM DISABLE is enough; do not drive
     * reconnect to completion on this thread. */
    fa_ts("fail_nvme_reconnect_abort", ctx->name);
    spdk_poller_unregister(&nvme_ctrlr->reset_detach_poller);
    aborted_reconnect_poller = true;
    clear_ctrlr_reset_state = true;
  }
  if (nvme_ctrlr->reconnect_is_delayed || nvme_ctrlr->disconnected_cb != NULL) {
    clear_ctrlr_reset_state = true;
  }
  nvme_ctrlr->disconnected_cb = NULL;

  spdk_poller_unregister(&nvme_ctrlr->reconnect_delay_timer);
  nvme_ctrlr->reconnect_is_delayed = false;
  nvme_ctrlr->resetting = false;
  nvme_ctrlr->opts.reconnect_delay_sec = 0;
  nvme_ctrlr->dont_retry = true;
  pthread_mutex_unlock(&nvme_ctrlr->mutex);

  if (aborted_reconnect_poller) {
    int unlock_rc;

    nvme_ctrlr->ctrlr->is_resetting = false;
    nvme_ctrlr->ctrlr->is_disconnecting = false;
    nvme_ctrlr->ctrlr->prepare_for_reset = false;
    unlock_rc = nvme_robust_mutex_unlock(&nvme_ctrlr->ctrlr->ctrlr_lock);
    if (unlock_rc != 0) {
      SPDK_ERRLOG(
          "fail_io_without_detach: unlock ctrlr_lock failed for %s: rc=%d\n",
          ctx->name, unlock_rc);
    }
  } else if (clear_ctrlr_reset_state) {
    nvme_robust_mutex_lock(&nvme_ctrlr->ctrlr->ctrlr_lock);
    nvme_ctrlr->ctrlr->is_resetting = false;
    nvme_ctrlr->ctrlr->is_disconnecting = false;
    nvme_ctrlr->ctrlr->prepare_for_reset = false;
    nvme_robust_mutex_unlock(&nvme_ctrlr->ctrlr->ctrlr_lock);
  }

  /* fail() marks is_failed and disconnects adminq. DISABLE then tears down
   * I/O qpairs. nvme_rdma skips the 1s CM/linger wait per qpair when failed,
   * otherwise a dead target costs ~1s × host cores (4 on this profile). */
  fa_ts("fail_nvme_ctrlr_fail", ctx->name);
  spdk_nvme_ctrlr_fail(nvme_ctrlr->ctrlr);

  fa_ts("fail_nvme_disable_issue", ctx->name);
  syms->op_rpc(nvme_ctrlr, NVME_CTRLR_OP_DISABLE, fail_io_finish, ctx);
}

void SpdkFailNvmeIoWithoutDetach(const char* name,
                                 void (*cb_fn)(void* cb_arg, int rc),
                                 void* cb_arg) {
  struct fail_io_ctx* ctx;
  struct nvme_ctrlr* nvme_ctrlr;

  if (cb_fn == NULL) {
    return;
  }

  nvme_ctrlr = lookup_nvme_ctrlr(name);
  if (nvme_ctrlr == NULL) {
    SPDK_NOTICELOG("fail_io_without_detach: no controller for %s\n",
                   name != NULL ? name : "(null)");
    cb_fn(cb_arg, -ENODEV);
    return;
  }

  ctx = calloc(1, sizeof(*ctx));
  if (ctx == NULL) {
    cb_fn(cb_arg, -ENOMEM);
    return;
  }
  ctx->nvme_ctrlr = nvme_ctrlr;
  ctx->orig_thread = spdk_get_thread();
  ctx->cb_fn = cb_fn;
  ctx->cb_arg = cb_arg;
  snprintf(ctx->name, sizeof(ctx->name), "%s", name);

  if (nvme_ctrlr->thread == spdk_get_thread()) {
    abort_reconnect_then_disable(ctx);
    return;
  }
  spdk_thread_send_msg(nvme_ctrlr->thread, abort_reconnect_then_disable, ctx);
}

struct attach_ctx {
  void (*cb_fn)(void* cb_arg, int rc);
  void* cb_arg;
  char** names;
  uint32_t name_cap;
};

static void attach_done(void* cb_ctx, size_t bdev_count, int rc) {
  struct attach_ctx* ctx = cb_ctx;

  (void)bdev_count;
  ctx->cb_fn(ctx->cb_arg, rc);
  free(ctx->names);
  free(ctx);
}

int SpdkNvmeControllerExists(const char* name) {
  pthread_once(&g_fail_io_syms_once, resolve_fail_io_syms);
  return lookup_nvme_ctrlr(name) != NULL;
}

void SpdkDetachNvmeController(const char* name, const char* traddr,
                              const char* trsvcid, const char* nqn,
                              void (*cb_fn)(void* cb_arg, int rc),
                              void* cb_arg) {
  struct nvme_path_id path = {};
  const struct fail_io_syms* syms;
  int rc;

  if (cb_fn == NULL) {
    return;
  }
  pthread_once(&g_fail_io_syms_once, resolve_fail_io_syms);
  syms = &g_fail_io_syms;
  if (name == NULL || name[0] == '\0' || syms->detach == NULL) {
    cb_fn(cb_arg, -EINVAL);
    return;
  }

  /* bdev_nvme_delete rejects path_id == NULL. A zeroed path matches every
   * remaining path (same as RPC with only the controller name). When the
   * dead RDMA path is known, fill it so we do not touch unrelated paths. */
  if (traddr != NULL && traddr[0] != '\0') {
    rc = spdk_nvme_transport_id_populate_trstring(&path.trid, "RDMA");
    if (rc < 0 ||
        spdk_nvme_transport_id_parse_trtype(&path.trid.trtype, "RDMA") < 0 ||
        spdk_nvme_transport_id_parse_adrfam(&path.trid.adrfam, "IPv4") < 0) {
      cb_fn(cb_arg, -EINVAL);
      return;
    }
    snprintf(path.trid.traddr, sizeof(path.trid.traddr), "%s", traddr);
    if (trsvcid != NULL && trsvcid[0] != '\0') {
      snprintf(path.trid.trsvcid, sizeof(path.trid.trsvcid), "%s", trsvcid);
    }
    if (nqn != NULL && nqn[0] != '\0') {
      snprintf(path.trid.subnqn, sizeof(path.trid.subnqn), "%s", nqn);
    }
  }

  rc = syms->detach(name, &path);
  if (rc == -ENODEV) {
    rc = 0;
  }
  cb_fn(cb_arg, rc);
}

void SpdkAttachNvmeController(const char* name, const char* traddr,
                              const char* trsvcid, const char* nqn,
                              const char* hostnqn,
                              void (*cb_fn)(void* cb_arg, int rc),
                              void* cb_arg) {
  struct spdk_nvme_transport_id trid = {};
  struct spdk_nvme_ctrlr_opts drv_opts;
  struct nvme_ctrlr_opts bdev_opts;
  struct attach_ctx* ctx;
  int rc;

  if (cb_fn == NULL) {
    return;
  }
  pthread_once(&g_fail_io_syms_once, resolve_fail_io_syms);
  if (name == NULL || traddr == NULL || trsvcid == NULL || nqn == NULL ||
      g_fail_io_syms.attach == NULL) {
    cb_fn(cb_arg, -EINVAL);
    return;
  }

  rc = spdk_nvme_transport_id_populate_trstring(&trid, "RDMA");
  if (rc < 0 || spdk_nvme_transport_id_parse_trtype(&trid.trtype, "RDMA") < 0 ||
      spdk_nvme_transport_id_parse_adrfam(&trid.adrfam, "IPv4") < 0) {
    cb_fn(cb_arg, -EINVAL);
    return;
  }
  snprintf(trid.traddr, sizeof(trid.traddr), "%s", traddr);
  snprintf(trid.trsvcid, sizeof(trid.trsvcid), "%s", trsvcid);
  snprintf(trid.subnqn, sizeof(trid.subnqn), "%s", nqn);

  spdk_nvme_ctrlr_get_default_ctrlr_opts(&drv_opts, sizeof(drv_opts));
  if (hostnqn != NULL && hostnqn[0] != '\0') {
    snprintf(drv_opts.hostnqn, sizeof(drv_opts.hostnqn), "%s", hostnqn);
  }
  memset(&bdev_opts, 0, sizeof(bdev_opts));
  bdev_opts.ctrlr_loss_timeout_sec = 0;
  bdev_opts.reconnect_delay_sec = 0;
  bdev_opts.fast_io_fail_timeout_sec = 0;

  ctx = calloc(1, sizeof(*ctx));
  if (ctx == NULL) {
    cb_fn(cb_arg, -ENOMEM);
    return;
  }
  ctx->cb_fn = cb_fn;
  ctx->cb_arg = cb_arg;
  ctx->name_cap = 128;
  ctx->names = calloc(ctx->name_cap, sizeof(*ctx->names));
  if (ctx->names == NULL) {
    free(ctx);
    cb_fn(cb_arg, -ENOMEM);
    return;
  }

  rc = g_fail_io_syms.attach(&trid, name, (const char**)ctx->names,
                             ctx->name_cap, attach_done, ctx, &drv_opts,
                             &bdev_opts, false);
  if (rc != 0) {
    attach_done(ctx, 0, rc);
  }
}
