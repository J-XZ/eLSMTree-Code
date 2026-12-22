#ifndef BIND_NUMA
#define BIND_NUMA

#include <pthread.h>
#include <sched.h>

// NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers google-objc-function-naming
// readability-identifier-naming)

inline void BIND_TO_NUMA_1() {
// #define REAL_BIND
#ifdef REAL_BIND
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  for (int i = 32; i <= 63; i++) {
    CPU_SET(i, &cpuset);
  }
  for (int i = 96; i <= 127; i++) {
    CPU_SET(i, &cpuset);
  }
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#endif
}

// NOLINTEND(cppcoreguidelines-avoid-magic-numbers google-objc-function-naming
// readability-identifier-naming)

#endif