/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2019 Intel Corporation.
 *   All rights reserved.
 */

#include "spdk/nvmf.h"

#include <bits/pthreadtypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>

#include "spdk/bdev.h"
#include "spdk/env.h"
#include "spdk/event.h"
#include "spdk/init.h"
#include "spdk/likely.h"
#include "spdk/rpc.h"
#include "spdk/stdinc.h"
#include "spdk/string.h"
#include "spdk/thread.h"

#include "spdk_internal/event.h"
#include "sys/prctl.h"

#define NVMF_DEFAULT_SUBSYSTEMS 32
uint32_t g_main_core = 0;

enum nvmf_target_state {
  kNvmfInitSubsystem = 0,
  kNvmfInitTarget,
  kNvmfInitPollGroups,
  kNvmfInitStartSubsystems,
  kNvmfRunning,
  kNvmfFiniStopSubsystems,
  kNvmfFiniPollGroups,
  kNvmfFiniTarget,
  kNvmfFiniSubsystem,
};

#define K_ALIGN32 32
#define K_ALIGN16 16

struct nvmf_lw_thread {
  TAILQ_ENTRY(nvmf_lw_thread)
  link;
  bool resched;
} __attribute__((aligned(K_ALIGN32)));

struct nvmf_reactor {
  uint32_t core;

  struct spdk_ring *threads;

  TAILQ_ENTRY(nvmf_reactor)
  link;
} __attribute__((aligned(K_ALIGN32)));

struct nvmf_target_poll_group {
  struct spdk_nvmf_poll_group *group;
  struct spdk_thread *thread;

  TAILQ_ENTRY(nvmf_target_poll_group)
  link;
} __attribute__((aligned(K_ALIGN32)));

struct nvmf_target {
  struct spdk_nvmf_tgt *tgt;

  int max_subsystems;
} __attribute__((aligned(K_ALIGN16)));

TAILQ_HEAD(, nvmf_reactor)
g_reactors = TAILQ_HEAD_INITIALIZER(g_reactors);
TAILQ_HEAD(, nvmf_target_poll_group)
g_poll_groups                              = TAILQ_HEAD_INITIALIZER(g_poll_groups);

static const char *g_rpc_addr              = SPDK_DEFAULT_RPC_ADDR;
static uint32_t g_num_poll_groups          = 0;
static struct nvmf_reactor *g_main_reactor = NULL;
static struct nvmf_reactor *g_next_reactor = NULL;
static struct spdk_thread *g_init_thread   = NULL;
static struct spdk_thread *g_fini_thread   = NULL;
static struct nvmf_target g_nvmf_tgt       = {
  .max_subsystems = NVMF_DEFAULT_SUBSYSTEMS,
};

static struct nvmf_target_poll_group *g_next_pg = NULL;
static pthread_mutex_t g_mutex                  = PTHREAD_MUTEX_INITIALIZER;
static bool g_reactors_exit                     = false;
static enum nvmf_target_state g_target_state;
static bool g_intr_received                    = false;

static uint32_t g_migrate_pg_period_us         = 0;
static struct spdk_poller *g_migrate_pg_poller = NULL;

static void NvmfTargetAdvanceState(void);
static int NvmfScheduleSpdkThread(struct spdk_thread *thread);

static void Usage(char *program_name) {
  printf("%s options", program_name);
  printf("\n");
  printf("\t[-g period of round robin poll group migration (us) (default: 0 (disabled))]\n");
  printf("\t[-h show this usage]\n");
  printf("\t[-i shared memory ID (optional)]\n");
  printf("\t[-m core mask for DPDK]\n");
  printf("\t[-n max subsystems for target(default: 32)]\n");
  printf("\t[-r RPC listen address (default /var/tmp/spdk.sock)]\n");
  printf("\t[-s memory size in MB for DPDK (default: 0MB)]\n");
  printf("\t[-u disable PCI access]\n");
}

static int ParseArgs(int argc, char **argv, struct spdk_env_opts *opts) {
  int op         = 0;
  long int value = 0;

  while ((op = getopt(argc, argv, "g:i:m:n:p:r:s:u:h")) != -1) {
    switch (op) {
      case 'g':
        value = spdk_strtol(optarg, 10);
        if (value < 0) {
          fprintf(stderr, "converting a string to integer failed\n");
          return -EINVAL;
        }
        g_migrate_pg_period_us = value;
        break;
      case 'i':
        value = spdk_strtol(optarg, 10);
        if (value < 0) {
          fprintf(stderr, "converting a string to integer failed\n");
          return -EINVAL;
        }
        opts->shm_id = value;
        break;
      case 'm':
        opts->core_mask = optarg;
        break;
      case 'n':
        g_nvmf_tgt.max_subsystems = spdk_strtol(optarg, 10);
        if (g_nvmf_tgt.max_subsystems < 0) {
          fprintf(stderr, "converting a string to integer failed\n");
          return -EINVAL;
        }
        break;
      case 'r':
        g_rpc_addr = optarg;
        break;
      case 's':
        value = spdk_strtol(optarg, 10);
        if (value < 0) {
          fprintf(stderr, "converting a string to integer failed\n");
          return -EINVAL;
        }
        opts->mem_size = value;
        break;
      case 'u':
        opts->no_pci = true;
        break;
      case 'h':
        Usage(argv[0]);
        exit(EXIT_SUCCESS);
      default:
        Usage(argv[0]);
        return 1;
    }
  }

  return 0;
}

static int NvmfReactorRun(void *arg) {
  struct nvmf_reactor *nvmf_reactor = arg;
  struct nvmf_lw_thread *lw_thread  = NULL;  // lw = low weight
  struct spdk_thread *thread        = NULL;

  do {
    if (spdk_ring_dequeue(nvmf_reactor->threads, (void **)&lw_thread, 1)) {
      thread = spdk_thread_get_from_ctx(lw_thread);

      spdk_thread_poll(thread, 0, 0);

      if (spdk_unlikely(spdk_thread_is_exited(thread) && spdk_thread_is_idle(thread))) {
        spdk_thread_destroy(thread);
      } else if (spdk_unlikely(lw_thread->resched)) {
        lw_thread->resched = false;
        NvmfScheduleSpdkThread(thread);
      } else {
        spdk_ring_enqueue(nvmf_reactor->threads, (void **)&lw_thread, 1, NULL);
      }
    } else {
      // printf("register = %x, core = %d, spdk_thread = %x\n", nvmf_reactor, nvmf_reactor->core,
      // thread); printf("nvmf_reactor_run: spdk_ring_dequeue failed\n");
    }
  } while (!g_reactors_exit);

  while (spdk_ring_dequeue(nvmf_reactor->threads, (void **)&lw_thread, 1)) {  // NOLINT
    thread = spdk_thread_get_from_ctx(lw_thread);
    spdk_set_thread(thread);

    if (spdk_thread_is_exited(thread)) {
      spdk_thread_destroy(thread);
    } else {
      /* This thread is not exited yet, and may need to communicate with other threads
       * to be exited. So mark it as exiting, and check again after traversing other threads.
       */
      spdk_thread_exit(thread);
      spdk_thread_poll(thread, 0, 0);
      spdk_ring_enqueue(nvmf_reactor->threads, (void **)&lw_thread, 1, NULL);
    }
  }

  return 0;
}

static int NvmfScheduleSpdkThread(struct spdk_thread *thread) {
  struct nvmf_reactor *nvmf_reactor = NULL;
  struct nvmf_lw_thread *lw_thread  = NULL;
  struct spdk_cpuset *cpumask       = NULL;
  uint32_t i                        = 0;

  /**
   * Lightweight threads may have a requested cpumask.
   * This is a request only - the scheduler does not have to honor it.
   * For this scheduler implementation, each reactor is pinned to
   * a particular core so honoring the request is reasonably easy.
   */
  cpumask   = spdk_thread_get_cpumask(thread);

  lw_thread = spdk_thread_get_ctx(thread);
  assert(lw_thread != NULL);
  memset(lw_thread, 0, sizeof(*lw_thread));

  /**
   * assign lightweight threads to nvmf reactor(core)
   * Here we use the mutex.The way the actual SPDK event framework
   * solves this is by using internal rings for messages between reactors
   */
  pthread_mutex_lock(&g_mutex);
  for (i = 0; i < spdk_env_get_core_count(); i++) {
    if (g_next_reactor == NULL) {
      g_next_reactor = TAILQ_FIRST(&g_reactors);
    }

    nvmf_reactor   = g_next_reactor;
    g_next_reactor = TAILQ_NEXT(g_next_reactor, link);

    /* each spdk_thread has the core affinity */
    if (spdk_cpuset_get_cpu(cpumask, nvmf_reactor->core)) {
      spdk_ring_enqueue(nvmf_reactor->threads, (void **)&lw_thread, 1, NULL);
      printf(
        "Attach low wright thread %s to reactor %d\n", GetSpdkThreadName(thread), nvmf_reactor->core
      );

      break;
    }
  }
  pthread_mutex_unlock(&g_mutex);

  if (i == spdk_env_get_core_count()) {
    fprintf(stderr, "failed to schedule spdk thread\n");
    return -1;
  }
  return 0;
}

static void NvmfRequestSpdkThreadReschedule(struct spdk_thread *thread) {
  struct nvmf_lw_thread *lw_thread = NULL;

  assert(thread == spdk_get_thread());

  lw_thread = spdk_thread_get_ctx(thread);

  assert(lw_thread != NULL);

  lw_thread->resched = true;
}

static int NvmfReactorThreadOp(struct spdk_thread *thread, enum spdk_thread_op op) {
  switch (op) {
    case SPDK_THREAD_OP_NEW:
      return NvmfScheduleSpdkThread(thread);
    case SPDK_THREAD_OP_RESCHED:
      NvmfRequestSpdkThreadReschedule(thread);
      return 0;
    default:
      return -ENOTSUP;
  }
}

static bool NvmfReactorThreadOpSupported(enum spdk_thread_op op) {
  switch (op) {
    case SPDK_THREAD_OP_NEW:
    case SPDK_THREAD_OP_RESCHED:
      return true;
    default:
      return false;
  }
}

static int NvmfInitThreads(void) {
  int rc     = 0;
  uint32_t i = 0;
  char thread_name[32];
  struct nvmf_reactor *nvmf_reactor = NULL;
  struct spdk_cpuset cpumask;
  g_main_core = spdk_env_get_current_core();

  /**
   * Whenever SPDK creates a new lightweight thread it will call
   * nvmf_schedule_spdk_thread asking for the application to begin
   * polling it via spdk_thread_poll(). Each lightweight thread in
   * SPDK optionally allocates extra memory to be used by the application
   * framework. The size of the extra memory allocated is the second parameter.
   */
  spdk_thread_lib_init_ext(
    NvmfReactorThreadOp, NvmfReactorThreadOpSupported, sizeof(struct nvmf_lw_thread),
    SPDK_DEFAULT_MSG_MEMPOOL_SIZE
  );

  SPDK_ENV_FOREACH_CORE(i) {
    nvmf_reactor = calloc(1, sizeof(struct nvmf_reactor));
    if (!nvmf_reactor) {
      fprintf(stderr, "failed to alloc nvmf reactor\n");
      rc = -ENOMEM;
      goto err_exit;
    }

    nvmf_reactor->core    = i;

    nvmf_reactor->threads = spdk_ring_create(SPDK_RING_TYPE_MP_SC, 1024, SPDK_ENV_SOCKET_ID_ANY);
    if (!nvmf_reactor->threads) {
      fprintf(stderr, "failed to alloc ring\n");
      free(nvmf_reactor);
      rc = -ENOMEM;
      goto err_exit;
    }

    TAILQ_INSERT_TAIL(&g_reactors, nvmf_reactor, link);

    if (i == g_main_core) {
      g_main_reactor = nvmf_reactor;
      g_next_reactor = g_main_reactor;
    } else {
      rc = spdk_env_thread_launch_pinned(i, NvmfReactorRun, nvmf_reactor);
      if (rc) {
        fprintf(stderr, "failed to pin reactor launch\n");
        goto err_exit;
      }
    }
  }

  spdk_cpuset_zero(&cpumask);
  spdk_cpuset_set_cpu(&cpumask, g_main_core, true);
  snprintf(thread_name, sizeof(thread_name), "nvmf_main_thread");

  g_init_thread = spdk_thread_create(thread_name, &cpumask);
  if (!g_init_thread) {
    fprintf(stderr, "failed to create spdk thread\n");
    return -1;
  }

  fprintf(stdout, "nvmf threads initialize successfully\n");
  return 0;

err_exit:
  return rc;
}

static void NvmfDestroyThreads(void) {
  struct nvmf_reactor *nvmf_reactor = NULL, *tmp = NULL;

  TAILQ_FOREACH_SAFE(nvmf_reactor, &g_reactors, link, tmp) {
    spdk_ring_free(nvmf_reactor->threads);
    free(nvmf_reactor);
  }

  pthread_mutex_destroy(&g_mutex);
  spdk_thread_lib_fini();
  fprintf(stdout, "nvmf threads destroy successfully\n");
}

static void NvmfTgtDestroyDone(void *ctx, int status) {
  fprintf(stdout, "destroyed the nvmf target service\n");

  g_target_state = kNvmfFiniSubsystem;
  NvmfTargetAdvanceState();
}

static void NvmfDestroyNvmfTgt(void) {
  if (g_nvmf_tgt.tgt) {
    spdk_nvmf_tgt_destroy(g_nvmf_tgt.tgt, NvmfTgtDestroyDone, NULL);
  } else {
    g_target_state = kNvmfFiniSubsystem;
  }
}

static void NvmfCreateNvmfTgt(void) {
  struct spdk_nvmf_subsystem *subsystem = NULL;
  struct spdk_nvmf_target_opts tgt_opts = {};

  tgt_opts.max_subsystems               = g_nvmf_tgt.max_subsystems;
  snprintf(tgt_opts.name, sizeof(tgt_opts.name), "%s", "nvmf_example");
  g_nvmf_tgt.tgt = spdk_nvmf_tgt_create(&tgt_opts);
  if (g_nvmf_tgt.tgt == NULL) {
    fprintf(stderr, "spdk_nvmf_tgt_create() failed\n");
    goto error;
  }

  subsystem = spdk_nvmf_subsystem_create(
    g_nvmf_tgt.tgt, SPDK_NVMF_DISCOVERY_NQN, SPDK_NVMF_SUBTYPE_DISCOVERY, 0
  );
  if (subsystem == NULL) {
    fprintf(stderr, "failed to create discovery nvmf library subsystem\n");
    goto error;
  }

  spdk_nvmf_subsystem_set_allow_any_host(subsystem, true);

  fprintf(stdout, "created a nvmf target service\n");

  g_target_state = kNvmfInitPollGroups;
  return;

error:
  g_target_state = kNvmfFiniTarget;
}

static void NvmfTgtSubsystemStopNext(
  struct spdk_nvmf_subsystem *subsystem, void *cb_arg, int status
) {
  (void)status;
  int rc    = 0;

  subsystem = spdk_nvmf_subsystem_get_next(subsystem);
  if (subsystem) {
    rc = spdk_nvmf_subsystem_stop(subsystem, NvmfTgtSubsystemStopNext, cb_arg);
    if (rc) {
      NvmfTgtSubsystemStopNext(subsystem, cb_arg, 0);
      fprintf(stderr, "Unable to stop NVMe-oF subsystem. Trying others.\n");
    }
    return;
  }

  fprintf(stdout, "all subsystems of target stopped\n");

  g_target_state = kNvmfFiniPollGroups;
  NvmfTargetAdvanceState();
}

static void NvmfTgtStopSubsystems(struct nvmf_target *nvmf_tgt) {
  struct spdk_nvmf_subsystem *subsystem = NULL;
  int rc                                = 0;

  subsystem                             = spdk_nvmf_subsystem_get_first(nvmf_tgt->tgt);
  if (spdk_likely(subsystem)) {
    rc = spdk_nvmf_subsystem_stop(subsystem, NvmfTgtSubsystemStopNext, NULL);
    if (rc) {
      NvmfTgtSubsystemStopNext(subsystem, NULL, 0);
      fprintf(stderr, "Unable to stop NVMe-oF subsystem. Trying others.\n");
    }
  } else {
    g_target_state = kNvmfFiniPollGroups;
  }
}

static void NvmfTgtSubsystemStartNext(
  struct spdk_nvmf_subsystem *subsystem, void *cb_arg, int status
) {
  (void)status;
  int rc    = 0;

  subsystem = spdk_nvmf_subsystem_get_next(subsystem);
  if (subsystem) {
    rc = spdk_nvmf_subsystem_start(subsystem, NvmfTgtSubsystemStartNext, cb_arg);
    if (rc) {
      g_target_state = kNvmfFiniStopSubsystems;
      fprintf(stderr, "Unable to start NVMe-oF subsystem. shutting down app.\n");
      NvmfTargetAdvanceState();
    }
    return;
  }

  fprintf(stdout, "\nall subsystems of target started\n");

  g_target_state = kNvmfRunning;
  NvmfTargetAdvanceState();
}

static void NvmfTgtStartSubsystems(struct nvmf_target *nvmf_tgt) {
  struct spdk_nvmf_subsystem *subsystem = NULL;
  int rc                                = 0;

  subsystem                             = spdk_nvmf_subsystem_get_first(nvmf_tgt->tgt);
  if (spdk_likely(subsystem)) {
    rc = spdk_nvmf_subsystem_start(subsystem, NvmfTgtSubsystemStartNext, NULL);
    if (rc) {
      fprintf(stderr, "Unable to start NVMe-oF subsystem. shutting down app.\n");
      g_target_state = kNvmfFiniStopSubsystems;
    }
  } else {
    g_target_state = kNvmfRunning;
  }
}

static void NvmfTgtCreatePollGroupsDone(void *ctx) {
  struct nvmf_target_poll_group *pg = ctx;

  if (!g_next_pg) {
    g_next_pg = pg;
  }

  TAILQ_INSERT_TAIL(&g_poll_groups, pg, link);

  assert(g_num_poll_groups < spdk_env_get_core_count());

  if (++g_num_poll_groups == spdk_env_get_core_count()) {
    fprintf(stdout, "create targets's poll groups done\n");

    g_target_state = kNvmfInitStartSubsystems;
    NvmfTargetAdvanceState();
  }
}

static void NvmfTgtCreatePollGroup(void *ctx) {
  struct nvmf_target_poll_group *pg = NULL;

  pg                                = calloc(1, sizeof(struct nvmf_target_poll_group));
  if (!pg) {
    fprintf(stderr, "failed to allocate poll group\n");
    assert(false);
    return;
  }

  pg->thread = spdk_get_thread();
  pg->group  = spdk_nvmf_poll_group_create(g_nvmf_tgt.tgt);
  if (!pg->group) {
    fprintf(stderr, "failed to create poll group of the target\n");
    free(pg);
    assert(false);
    return;
  }

  spdk_thread_send_msg(g_init_thread, NvmfTgtCreatePollGroupsDone, pg);
}

static void NvmfPollGroupsCreate(void) {
  struct spdk_cpuset tmp_cpumask = {};
  uint32_t i                     = 0;
  char thread_name[32];
  struct spdk_thread *thread = NULL;

  assert(g_init_thread != NULL);

  SPDK_ENV_FOREACH_CORE(i) {
    spdk_cpuset_zero(&tmp_cpumask);
    spdk_cpuset_set_cpu(&tmp_cpumask, i, true);
    snprintf(thread_name, sizeof(thread_name), "nvmf_tgt_poll_group_%u", i);

    thread = spdk_thread_create(thread_name, &tmp_cpumask);
    assert(thread != NULL);

    spdk_thread_send_msg(thread, NvmfTgtCreatePollGroup, NULL);
  }
}

static void _nvmf_tgt_destroy_poll_groups_done(void *ctx) {
  assert(g_num_poll_groups > 0);

  if (--g_num_poll_groups == 0) {
    fprintf(stdout, "destroy targets's poll groups done\n");

    g_target_state = kNvmfFiniTarget;
    NvmfTargetAdvanceState();
  }
}

static void NvmfTgtDestroyPollGroupsDone(void *cb_arg, int status) {
  (void)status;
  struct nvmf_target_poll_group *pg = cb_arg;

  free(pg);

  spdk_thread_send_msg(g_fini_thread, _nvmf_tgt_destroy_poll_groups_done, NULL);

  spdk_thread_exit(spdk_get_thread());
}

static void NvmfTgtDestroyPollGroup(void *ctx) {
  struct nvmf_target_poll_group *pg = ctx;

  spdk_nvmf_poll_group_destroy(pg->group, NvmfTgtDestroyPollGroupsDone, pg);
}

static void NvmfPollGroupsDestroy(void) {
  struct nvmf_target_poll_group *pg = NULL, *tmp = NULL;

  g_fini_thread = spdk_get_thread();
  assert(g_fini_thread != NULL);

  TAILQ_FOREACH_SAFE(pg, &g_poll_groups, link, tmp) {
    TAILQ_REMOVE(&g_poll_groups, pg, link);
    spdk_thread_send_msg(pg->thread, NvmfTgtDestroyPollGroup, pg);
  }
}

static void NvmfSubsystemFiniDone(void *cb_arg) {
  (void)cb_arg;
  fprintf(stdout, "bdev subsystem finish successfully\n");
  spdk_rpc_finish();
  g_reactors_exit = true;
}

static void NvmfSubsystemInitDone(int rc, void *cb_arg) {
  fprintf(stdout, "bdev subsystem init successfully\n");

  rc = spdk_rpc_initialize(g_rpc_addr);
  if (rc) {
    spdk_app_stop(rc);
    return;
  }

  spdk_rpc_set_state(SPDK_RPC_RUNTIME);

  g_target_state = kNvmfInitTarget;
  NvmfTargetAdvanceState();
}

static void MigratePollGroupByRr(void *ctx) {
  uint32_t current_core = 0, next_core = 0;
  struct spdk_cpuset cpumask = {};

  current_core               = spdk_env_get_current_core();
  next_core                  = spdk_env_get_next_core(current_core);
  if (next_core == UINT32_MAX) {
    next_core = spdk_env_get_first_core();
  }

  spdk_cpuset_set_cpu(&cpumask, next_core, true);

  spdk_thread_set_cpumask(&cpumask);
}

static int MigratePollGroupsByRr(void *ctx) {
  struct nvmf_target_poll_group *pg = NULL;

  TAILQ_FOREACH(pg, &g_poll_groups, link) {
    spdk_thread_send_msg(pg->thread, MigratePollGroupByRr, NULL);
  }

  return SPDK_POLLER_BUSY;
}

static void NvmfTargetAdvanceState(void) {  // NOLINT
  enum nvmf_target_state prev_state;        // NOLINT

  do {
    prev_state = g_target_state;

    switch (g_target_state) {
      case kNvmfInitSubsystem:
        spdk_subsystem_init(NvmfSubsystemInitDone, NULL);
        return;
      case kNvmfInitTarget:
        fprintf(stdout, "created a nvmf target service 0\n");
        NvmfCreateNvmfTgt();
        break;
      case kNvmfInitPollGroups:
        fprintf(stdout, "nvmf target create poll groups 0\n");
        NvmfPollGroupsCreate();
        break;
      case kNvmfInitStartSubsystems:
        fprintf(stdout, "nvmf target start subsystems 0\n");
        NvmfTgtStartSubsystems(&g_nvmf_tgt);
        break;
      case kNvmfRunning:
        fprintf(stdout, "nvmf target is running 0\n");
        if (g_migrate_pg_period_us != 0) {
          g_migrate_pg_poller =
            SPDK_POLLER_REGISTER(MigratePollGroupsByRr, NULL, g_migrate_pg_period_us);
        }
        break;
      case kNvmfFiniStopSubsystems:
        fprintf(stdout, "nvmf target stop subsystems 0\n");
        spdk_poller_unregister(&g_migrate_pg_poller);
        NvmfTgtStopSubsystems(&g_nvmf_tgt);
        break;
      case kNvmfFiniPollGroups:
        fprintf(stdout, "nvmf target destroy poll groups 0\n");
        NvmfPollGroupsDestroy();
        break;
      case kNvmfFiniTarget:
        fprintf(stdout, "nvmf target destroy 0\n");
        NvmfDestroyNvmfTgt();
        break;
      case kNvmfFiniSubsystem:
        fprintf(stdout, "nvmf target subsystem destroy 0\n");
        spdk_subsystem_fini(NvmfSubsystemFiniDone, NULL);
        break;
      default:
        fprintf(stderr, "nvmf target invalid state %d\n", g_target_state);
        abort();
    }
  } while (g_target_state != prev_state);  // NOLINT
}

static void NvmfTargetAppStart(void *arg) {
  (void)arg;
  g_target_state = kNvmfInitSubsystem;

  NvmfTargetAdvanceState();
}

static void HelloWorld(void *arg) {
  (void)arg;
  printf("NVMf hello world!\n");
}

static void NvmfShutdownCb_(void *ctx) {
  /* Still in initialization state, defer shutdown operation */
  if (g_target_state < kNvmfRunning) {
    spdk_thread_send_msg(spdk_get_thread(), NvmfShutdownCb_, NULL);
    return;
  }
  if (g_target_state > kNvmfRunning) {
    /* Already in Shutdown status, ignore the signal */
    return;
  }

  g_target_state = kNvmfFiniStopSubsystems;
  NvmfTargetAdvanceState();
}

static void NvmfShutdownCb(int signo) {
  if (!g_intr_received) {
    g_intr_received = true;
    spdk_thread_send_msg(g_init_thread, NvmfShutdownCb_, NULL);
  }
}

static int NvmfSetupSignalHandlers(void) {
  struct sigaction sigact;
  sigset_t sigmask;
  int signals[]   = {SIGINT, SIGTERM};
  int num_signals = sizeof(signals) / sizeof(int);
  int rc = 0, i = 0;

  rc = sigemptyset(&sigmask);
  if (rc) {
    fprintf(stderr, "errno:%d--failed to empty signal set\n", errno);
    return rc;
  }
  memset(&sigact, 0, sizeof(sigact));
  rc = sigemptyset(&sigact.sa_mask);
  if (rc) {
    fprintf(stderr, "errno:%d--failed to empty signal set\n", errno);
    return rc;
  }

  /* Install the same handler for SIGINT and SIGTERM */
  sigact.sa_handler = NvmfShutdownCb;

  for (i = 0; i < num_signals; i++) {
    rc = sigaction(signals[i], &sigact, NULL);
    if (rc < 0) {
      fprintf(stderr, "errno:%d--sigaction() failed\n", errno);
      return rc;
    }
    rc = sigaddset(&sigmask, signals[i]);
    if (rc) {
      fprintf(stderr, "errno:%d--failed to add set\n", errno);
      return rc;
    }
  }

  pthread_sigmask(SIG_UNBLOCK, &sigmask, NULL);

  return 0;
}

static void hello_bdev_event_cb(
  enum spdk_bdev_event_type type, struct spdk_bdev *bdev, void *event_ctx
) {
  SPDK_NOTICELOG("Unsupported bdev event: type %d\n", type);
}

pthread_mutex_t g_test_thread_mutex;
typedef void (*fs_request_fn)(void *arg);

static void CallFn(void *arg1, void *arg2) {
  fs_request_fn fn = (fs_request_fn)(arg1);
  fn(arg2);
}

static void SendRequestToGlobalLocalCore(fs_request_fn fn, void *arg) {
  struct spdk_event *event = spdk_event_allocate(g_main_core, CallFn, (void *)(fn), arg);
  spdk_event_call(event);
}

void GetBlockDevice(void *arg) {
  struct spdk_bdev_desc **bdev_desc = (struct spdk_bdev_desc **)arg;
  int rc = spdk_bdev_open_ext("Raid0p0n1", true, hello_bdev_event_cb, NULL, bdev_desc);
  if (rc != 0) {
    printf("open bdev failed\n");
  } else {
    pthread_mutex_unlock(&g_test_thread_mutex);
  }
}

void *TestThreadRun(void *unused) {
  prctl(PR_SET_NAME, "test thread", 0, 0, 0);  // NOLINT
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(3, &cpuset);  // pid ******'s current affinity mask: 8
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);

  getchar();
  getchar();
  struct spdk_bdev_desc *bdev_desc = NULL;
  pthread_mutex_init(&g_test_thread_mutex, NULL);
  pthread_mutex_lock(&g_test_thread_mutex);
  SendRequestToGlobalLocalCore(GetBlockDevice, (void *)(&bdev_desc));
  pthread_mutex_lock(&g_test_thread_mutex);

  if (bdev_desc == NULL) {
    printf("open bdev failed\n");
  }

  return NULL;
}

int main(int argc, char **argv) {
  int rc = 0;
  struct spdk_env_opts opts;

  spdk_env_opts_init(&opts);
  opts.name = "nvmf-example";

  rc        = ParseArgs(argc, argv, &opts);
  if (rc != 0) {
    return rc;
  }

  if (spdk_env_init(&opts) < 0) {
    fprintf(stderr, "unable to initialize SPDK env\n");
    return -EINVAL;
  }

  rc = NvmfInitThreads();
  assert(rc == 0);

  /* Send a message to the thread assigned to the main reactor
   * that continues initialization. This is how we bootstrap the
   * program so that all code from here on is running on an SPDK thread.
   */
  assert(g_init_thread != NULL);

  rc = NvmfSetupSignalHandlers();
  assert(rc == 0);

  spdk_thread_send_msg(g_init_thread, HelloWorld, NULL);
  spdk_thread_send_msg(g_init_thread, NvmfTargetAppStart, NULL);

  // pthread_t tid;
  // pthread_create(&tid, NULL, TestThreadRun, NULL);

  printf("\nnvmf_reactor_run\n");
  NvmfReactorRun(g_main_reactor);

  spdk_env_thread_wait_all();
  NvmfDestroyThreads();

  spdk_env_fini();

  return rc;
}
