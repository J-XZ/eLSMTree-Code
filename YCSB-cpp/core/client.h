//
//  client.h
//  YCSB-cpp
//
//  Copyright (c) 2020 Youngjae Lee <ls4154.lee@gmail.com>.
//  Copyright (c) 2014 Jinglei Ren <jinglei@ren.systems>.
//

#ifndef YCSB_C_CLIENT_H_
#define YCSB_C_CLIENT_H_

#include "core_workload.h"
#include "db.h"
#include "thread_safe_printx.h"
#include "utils/countdown_latch.h"
#include "utils/rate_limit.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <pthread.h>
#include <thread>

const auto kSleepAfterLoad = 5;

extern std::atomic<int> g_change_hot_sport;

namespace ycsbc {
#ifdef YCSB_KV_LOG
inline std::atomic<bool> stop_requested{false};
#endif
void BindClientThreadToYcsbCores(int thread_index);
void ResetTraceBarrier(uint64_t num_threads);
void PrepareTrace(
  const std::vector<std::string> &trace_file_list, int worker, size_t segment,
  bool single_segment = false
);
void ClearThreadTrace();

struct ClientThreadResult {
  int64_t ok_ops       = 0;
  int64_t fail_ops     = 0;
  bool outcome_unknown = false;

  void Record(DB::Status status, std::atomic<bool> *abort_flag, const char *phase, int worker) {
    if (status == DB::kOutcomeUnknown) {
      abort_flag->store(true, std::memory_order_release);
      outcome_unknown = true;
      ++fail_ops;
      std::fprintf(stderr, "YCSB_ABORT_OUTCOME_UNKNOWN phase=%s worker=%d\n", phase, worker);
    } else if (status == DB::kOK) {
      ++ok_ops;
    } else {
      ++fail_ops;
    }
  }
};

inline ClientThreadResult ClientThread(
  DB *db, CoreWorkload *wl, int64_t num_ops, bool is_loading, bool init_db,
  utils::CountDownLatch *latch, utils::RateLimiter *rlim, int which_client,
  bool skip_sleep_after_load, const std::atomic<bool> *stop_flag, std::atomic<bool> *abort_flag
) {
  struct CountDownOnExit {
    utils::CountDownLatch *latch;
    bool clear_trace;

    ~CountDownOnExit() {
      if (clear_trace) {
        ClearThreadTrace();
      }
      latch->CountDown();
    }
  } count_down{latch, wl->use_trace};

  if (init_db) {
    db->Init();
  }
  BindClientThreadToYcsbCores(which_client);

  pthread_setname_np(pthread_self(), "ycsb_worker");
  ClientThreadResult result;
  if (is_loading) {
    if (wl->use_trace) {
      PrepareTrace(wl->trace_file_list, which_client, 0, true);
    }
    for (int64_t i = 0; i < num_ops; ++i) {
#ifdef YCSB_KV_LOG
      if (stop_requested.load(std::memory_order_relaxed)) {
        return result;
      }
#endif
      if (abort_flag->load(std::memory_order_acquire)) {
        return result;
      }
      result.Record(wl->DoInsert(*db), abort_flag, "load", which_client);
      if (result.fail_ops) {
        return result;
      }
    }
    if (!skip_sleep_after_load) {
      thread_safe_print::ThreadSafePrintLine(
        "wait for background compaction", kSleepAfterLoad, "s"
      );
      std::this_thread::sleep_for(std::chrono::seconds(kSleepAfterLoad));
    }
    return result;
  }

  auto run_segment = [&](utils::RateLimiter *limiter, size_t segment) {
    if (wl->use_trace) {
      PrepareTrace(wl->trace_file_list, which_client, segment);
    }
    for (int64_t i = 0; i < num_ops; ++i) {
      if (stop_flag && stop_flag->load(std::memory_order_relaxed)) {
        return false;
      }
      if (limiter) {
        limiter->Consume(1);
      }
#ifdef YCSB_KV_LOG
      if (stop_requested.load(std::memory_order_relaxed)) return false;
#endif
      if (abort_flag->load(std::memory_order_acquire)) return false;
      const auto status = wl->DoTransaction(*db);
      result.Record(status, abort_flag, "run", which_client);
      if (result.outcome_unknown) return false;
    }
    return true;
  };
  if (!run_segment(rlim, 0)) {
    return result;
  }

  for (size_t segment = 0; wl->use_trace && segment + 1 < wl->trace_file_list.size(); ++segment) {
    if (stop_flag && stop_flag->load(std::memory_order_relaxed)) {
      break;
    }
    {
      auto expected = static_cast<int>(segment);
      if (
        g_change_hot_sport.compare_exchange_strong(
          expected, expected + 1, std::memory_order_acq_rel, std::memory_order_acquire
        )
      ) {
        thread_safe_print::ThreadSafePrintLine("change_hotspot", expected);
      }
    }
    if (!run_segment(nullptr, segment + 1)) {
      break;
    }
  }
  return result;
}

}  // namespace ycsbc

#endif  // YCSB_C_CLIENT_H_
