#include "thread_pool.h"
#include "sys/prctl.h"
#include "thread_safe_printx.h"
#include <cassert>
#include <chrono>
#include <cstdint>
#include <string>
#include <sys/syscall.h>
#include <vector>
#include "../../BIND_NUMA.h"

namespace threadpool {

ThreadPool::ThreadPool(uint32_t workerCount, const std::vector<int> *cores, const std::string &name)
    : workerCount_(workerCount) {
  if (workerCount == 0) {
    return;
  }

  // thread_safe_print::ThreadSafePrintLine("workerCount: ", workerCount);
  if (cores != nullptr) {
    assert(cores->size() >= workerCount);
  }
  bool new_cores       = false;
  std::vector<int> *cn = nullptr;
  if (cores == nullptr) {
    new_cores = true;
    cn        = new std::vector<int>();
    cn->reserve(workerCount);
    for (int i = 0; i < workerCount; ++i) {
      cn->push_back(-1);
    }
  }

  int i = 0;
  while (workerCount-- > 0) {
    int core = (*(new_cores ? cn : cores))[i];
    workers_.emplace_back([this, core, name]() {
      WorkerMain_(core, name);
    });
    i++;
  }
  std::this_thread::sleep_for(std::chrono::seconds(1));

  if (new_cores) {
    delete cn;
  }
  // thread_safe_print::ThreadSafePrintLine("1threadpool init ok");
}

ThreadPool::~ThreadPool() {
  int n = static_cast<int>(workerCount_);
  while (n-- > 0) {
    auto *work         = new Work();  // NOLINT
    work->func_        = {[](void *arg) {
    }};
    work->arg_         = nullptr;
    work->is_terminal_ = true;

    PostWork(work);
  }
  for (auto &w : workers_) {
    w.join();
  }
}

void ThreadPool::PostWork(Work *work) {
  if (workerCount_ == 0) {
    (*work)();
    delete work;
    return;
  }
  workQueue_.push(work);
  {
    std::lock_guard<std::mutex> lock(workSignalMutex_);
    workQueueSize_.fetch_add(1, std::memory_order_release);
  }
  workSignal_.notify_one();
}

void ThreadPool::WorkerMain_(int core, const std::string &name) {
  prctl(PR_SET_NAME, (name + std::to_string(core)).c_str(), 0, 0, 0);
  if (core >= 0) {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(core, &mask);
    if (sched_setaffinity(0, sizeof(mask), &mask) != 0) {
      thread_safe_print::ThreadSafePrintLineToStdErr("Could not set affinity: ", strerror(errno));
    }
  } else {
    BIND_TO_NUMA_1();
  }
  Work *work_ptr = nullptr;
  while (true) {
    while (workQueue_.pop(work_ptr)) {
      running_.fetch_add(1, std::memory_order_acq_rel);
      workQueueSize_.fetch_sub(1, std::memory_order_release);
      if (work_ptr->is_terminal_) {
        running_.fetch_sub(1, std::memory_order_acq_rel);
        delete work_ptr;
        return;
      }
      (*work_ptr)();
      running_.fetch_sub(1, std::memory_order_acq_rel);
      delete work_ptr;
    }
    std::unique_lock<std::mutex> lock(workSignalMutex_);
    workSignal_.wait(lock, [this]() {
      return workQueueSize_.load(std::memory_order_acquire) > 0;
    });
  }
}

}  // namespace threadpool