#pragma once

#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>

#include "spdk/blobfs.h"
#include "spdk/env.h"

namespace spdk_env {

inline void FsCallFn(void* arg1, void* arg2) {
  auto fn = reinterpret_cast<fs_request_fn>(arg1);
  fn(arg2);
}

void SendRequestToCore(int core, fs_request_fn fn, void* arg_for_fn);

inline bool OnReactorCore(int core) {
  return core >= 0 &&
         spdk_env_get_current_core() == static_cast<uint32_t>(core);
}

inline void DispatchOnCore(int core, fs_request_fn fn, void* arg) {
  if (OnReactorCore(core)) {
    fn(arg);
  } else {
    SendRequestToCore(core, fn, arg);
  }
}

class FileSyncResult {
 public:
  FileSyncResult() = default;

  explicit FileSyncResult(int core) {
    if (OnReactorCore(core)) {
      std::fprintf(stderr, "cannot wait for completion on reactor core %d\n",
                   core);
      std::abort();
    }
  }

  void Complete(int status) {
    std::lock_guard lock(mutex_);
    status_ = status;
    ready_ = true;
    cv_.notify_one();
  }

  int Wait() {
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [this] { return ready_; });
    return status_;
  }

  static void CompleteFromCallback(void* arg, int status) {
    static_cast<FileSyncResult*>(arg)->Complete(status);
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool ready_ = false;
  int status_ = 0;
};

template <typename Fn>
void RunOnCoreSync(int core, Fn&& fn) {
  if (OnReactorCore(core)) {
    fn();
    return;
  }
  FileSyncResult done;
  auto run = [&] {
    fn();
    done.Complete(0);
  };
  SendRequestToCore(
      core, [](void* arg) { (*static_cast<decltype(run)*>(arg))(); }, &run);
  done.Wait();
}

template <typename Fn>
int RunOnCoreAsyncResult(int core, Fn&& start) {
  FileSyncResult done(core);
  auto run = [&] { start(done); };
  SendRequestToCore(
      core, [](void* arg) { (*static_cast<decltype(run)*>(arg))(); }, &run);
  return done.Wait();
}

}  // namespace spdk_env
