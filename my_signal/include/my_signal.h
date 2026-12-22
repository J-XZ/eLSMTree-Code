#pragma once

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <emmintrin.h>
#include <memory>
#include <mutex>
#include <vector>
#include "db/test_defines.h"

namespace my_signal {

class MySignal {
 public:
  class ClearFn {
   public:
    ~ClearFn();

    void (*fn)(void *arg);
    void *arg;
  };

  MySignal()  = default;

  ~MySignal() = default;

  void Wait();

  // Like Wait(), but returns false on timeout without consuming waited_.
  // Compaction prefetch uses this after storage failover so a posted
  // ReadBlocks that never gets a CQ cannot pin L0 stop forever.
  bool WaitForMs(int timeout_ms);

  void Notify();

  // Wake a waiter without a completion. Idempotent; later Notify is a no-op.
  // Also FailNotify's every sub, so a parent Wait blocked on a sub still
  // unblocks when the parent is failed.
  void FailNotify();

  // Drop wait/clear callbacks without running them (dead-slot RDMA buffers).
  void AbandonCompletions();

  [[nodiscard]] bool Failed() const { return failed_.load(std::memory_order_relaxed); }

  void RegisgerClearFn(void (*fn)(void *arg), void *arg);

  MySignal *RegisterSubSignal();
  MySignal *RegisterSubSignalLocked();
  void RegisterCleanupFn(void (*fn)(void *arg), void *arg);

  void RegisterWaitFn(void (*fn)(void *arg), void *arg);

  // void RegisterBufferUntilWaitOK(void *buffer) {
  //   RegisterWaitFn(
  //     [](void *data) {
  //       char *d = static_cast<char *>(data);
  //       delete[] d;
  //     },
  //     buffer
  //   );
  // }

  std::vector<std::unique_ptr<MySignal>> *GetSubSignalList() { return &sub_signal_list_; }

  template <class T>
  T &HoldDataUntilWaitOK(T &&data) {
    struct Holder {
      T data;
    };

    auto *holder = new Holder{};
    holder->data = std::move(data);  // NOLINT
    data.clear();
    _mm_mfence();
    RegisterWaitFn(
      [](void *arg) {
        auto holder = static_cast<Holder *>(arg);
        delete holder;
      },
      (void *)holder  // NOLINT
    );
    return holder->data;
  }

  TEST_NVMEOF_RW_BK_W(std::chrono::high_resolution_clock::time_point tp;)
  TEST_NVMEOF_RW_BK_W(std::chrono::high_resolution_clock::time_point tp1;)
  TEST_OP_W_BK_W(std::chrono::high_resolution_clock::time_point tpx;)

 private:
  std::mutex m_;
  bool ready_  = false;
  bool waited_ = false;
  std::atomic<bool> failed_{false};
  std::condition_variable cv_;

  std::vector<std::unique_ptr<ClearFn>> clear_fn_list_;
  std::vector<std::unique_ptr<ClearFn>> wait_fn_list_;
  std::vector<std::unique_ptr<MySignal>> sub_signal_list_;
  std::vector<std::unique_ptr<ClearFn>> cleanup_fn_list_;
};

class MySignalGuard {
 public:
  ~MySignalGuard();

  inline MySignal *GetSignal() { return &s_; }

 private:
  MySignal s_;
};
}  // namespace my_signal