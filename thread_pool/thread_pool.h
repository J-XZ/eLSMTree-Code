#pragma once

#include "boost/lockfree/queue.hpp"
#include "condition_variable"
#include "thread"
#include "vector"
#include <cstdint>
#include <mutex>

namespace threadpool {

class Work {
 public:
  Work(void (*func)(void *), void *arg) : func_(func), arg_(arg) {}

  Work(Work &&) = default;

 private:
  friend class ThreadPool;

  Work() = default;

  inline void operator()() const {
    if (func_ != nullptr) {
      func_(arg_);
    }
  }

  void (*func_)(void *arg) = nullptr;
  void *arg_{};
  bool is_terminal_ = false;
};

class ThreadPool {
 public:
  explicit ThreadPool(uint32_t workerCount, const std::vector<int> *cores, const std::string &name);
  ~ThreadPool();

  void PostWork(Work *);

  inline void PostWork(void (*func)(void *), void *arg) { PostWork(new Work(func, arg)); }

  auto GetWorkerCnt() const { return workerCount_; }

  // Queued plus executing. AddReplica must not close NVMe/XzDK objects
  // while a subCom worker still holds them.
  int64_t Busy() const {
    return workQueueSize_.load(std::memory_order_acquire) +
           running_.load(std::memory_order_acquire);
  }

 private:
  std::vector<std::thread> workers_;
  uint32_t workerCount_{0};
  mutable std::mutex workSignalMutex_;
  std::condition_variable workSignal_;
  boost::lockfree::queue<Work *> workQueue_{0};
  std::atomic<int64_t> workQueueSize_{0};
  std::atomic<int64_t> running_{0};

  void WorkerMain_(int core, const std::string &name);
};

}  // namespace threadpool