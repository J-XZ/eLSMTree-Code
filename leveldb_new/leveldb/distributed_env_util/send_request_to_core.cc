#include "distributed_env_util/send_request_to_core.h"
#include "leveldb/env.h"
#include "spdk/event.h"
#include <chrono>
#include <cstdio>
#include <cstdlib>

namespace spdk_env {

// #define SC

void SendRequestToCore(int core, fs_request_fn fn, void* arg_for_fn) {
#ifdef SC
  auto start_time1 = std::chrono::high_resolution_clock::now();
#endif

  auto* event = spdk_event_allocate(core, FsCallFn, reinterpret_cast<void*>(fn),
                                    arg_for_fn);

  {
#ifdef SC
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time1);
    if (duration > std::chrono::milliseconds(HOW_TOO_SLOW)) {
      thread_safe_print::ThreadSafePrintLine("k1: ", duration.count());
    }
#endif
  }

  if (event == nullptr) {
    std::fprintf(stderr, "spdk_event_allocate failed core=%d\n", core);
    std::abort();
  }
  spdk_event_call(event);

  {
#ifdef SC
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time1);
    if (duration > std::chrono::milliseconds(HOW_TOO_SLOW)) {
      thread_safe_print::ThreadSafePrintLine("k2: ", duration.count());
    }
#endif
  }
}

}  // namespace spdk_env