#ifndef STORAGE_LEVELDB_DB_SUBCOMPACT_IO_TUNE_H_
#define STORAGE_LEVELDB_DB_SUBCOMPACT_IO_TUNE_H_

// Per-job local DoSubCompaction prefetch tune. Set TLS on the worker thread
// before constructing XzDK iterators. Not serialized on SubCompactionMeta.

#include <cstdint>

namespace leveldb {

struct SubcompactIoTune {
  int head_read_batch;
  int prefetch_windows;
  int ctor_prefetch_windows;
  bool prefetch_siblings;
};

// 1-sub prefetch best (1c1s 1M, job 947).
inline constexpr SubcompactIoTune kTune1Sub = {32, 6, 6, true};

// Multi-sub prefetch parameters, active when n_local>=3.
inline constexpr SubcompactIoTune kTune4Sub = {32, 3, 1, true};

inline SubcompactIoTune TuneForLocalSubCount(int n_local) {
  if (n_local >= 3) {
    return kTune4Sub;
  }
  return kTune1Sub;
}

inline thread_local SubcompactIoTune t_subcompact_io_tune = kTune1Sub;

inline void SetSubcompactIoTune(int n_local) {
  t_subcompact_io_tune = TuneForLocalSubCount(n_local);
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_SUBCOMPACT_IO_TUNE_H_
