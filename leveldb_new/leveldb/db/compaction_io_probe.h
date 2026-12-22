#ifndef STORAGE_LEVELDB_DB_COMPACTION_IO_PROBE_H_
#define STORAGE_LEVELDB_DB_COMPACTION_IO_PROBE_H_

// ONE-OFF: per-compaction duration + I/O bytes.
//
// Default OFF. Enable for the process with ELSMTREE_COMPACTION_IO_PROBE=1
// (read once). Unset, empty, or 0 keeps it off. ELSMTREE_COMPACTION_IO_LOG
// only selects the job-log path; it does not enable or disable the probe.
// Off: Rec/Guard/ScopeXz are inert, Acc* return on TLS, no log file.
//
// Timing: Guard ctor CLOCK_MONOTONIC t0 at CompactionWorkerBody entry;
// dtor freezes t1 before sampling counters or writing the log. dur_us is
// t1-t0 of the worker body only (not log fwrite, not async Version install).
//
// Data-block bytes:
//   r_pay/r_io  planned input fragments (payload / 512B LBA). reuse_* not I/O.
//   w_pay/w_io  output BlockHandle payload / 4KiB.
//   xz_r/xz_w   issued LBA bytes at SendRequest / AccXzWrite (job log).
//               Prefetch may leave some planned r_io unsent. flush_blocks
//               is not data I/O.
//   xz_*_cmd    control RDMA payload at issue (ReadBlocksArg+ReadTask[] /
//               WriteBlocksArg+WriteTask), not mempool bucket size.
//
// Job-level elsm_c_io keeps xz_* and idx_* separate. blobfs Create/truncate
// is storage-local and is not counted. Job-level cmd/rpc/infl_peak stay on
// TLS until ScopeXz dtor.
//
// Delete this file and its call sites after the measurement.

#include "distributed_env_util/const_value.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_arg_struct.h"
#include "table/two_level_iterator.h"
#include "thread_safe_printx.h"

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <time.h>
#include <vector>

namespace leveldb {
namespace compaction_io_probe {

inline bool Enabled() {
  static const bool on = [] {
    const char* e = std::getenv("ELSMTREE_COMPACTION_IO_PROBE");
    if (e == nullptr || e[0] == '\0' || (e[0] == '0' && e[1] == '\0')) {
      return false;
    }
    return true;
  }();
  return on;
}

inline uint64_t NowNs() {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull +
         static_cast<uint64_t>(ts.tv_nsec);
}

inline uint64_t LbaIo(uint64_t payload) {
  constexpr uint64_t lba = spdk_env::kBytesPreLogicBlock;
  return ((payload + lba - 1) / lba) * lba;
}

inline uint64_t BlkIo(uint64_t payload) {
  constexpr uint64_t u = spdk_env::kBytesPreDataBlock;
  return ((payload + u - 1) / u) * u;
}

inline void AccSizes(uint64_t* pay, uint64_t* io,
                     const std::vector<uint64_t>& sizes) {
  for (uint64_t s : sizes) {
    *pay += s;
    *io += LbaIo(s);
  }
}

inline void AccSizesBlk(uint64_t* pay, uint64_t* io,
                        const std::vector<uint64_t>& sizes) {
  for (uint64_t s : sizes) {
    *pay += s;
    *io += BlkIo(s);
  }
}

inline void AccMeta(uint64_t* pay, uint64_t* io, const DataBlockMeta& m) {
  AccSizes(pay, io, m.size);
}

inline void AccMeta(uint64_t* pay, uint64_t* io, const DataBlockMetaLight& m) {
  AccSizes(pay, io, m.size);
}

inline void AccMetaPtr(uint64_t* pay, uint64_t* io, const DataBlockMeta* m) {
  if (m != nullptr) {
    AccMeta(pay, io, *m);
  }
}

inline uint32_t BytesU32(uint64_t bytes) {
  return bytes > 0xffffffffull ? 0xffffffffu : static_cast<uint32_t>(bytes);
}

// Subcompaction worker threads issue XzDK; the job worker thread issues
// blobfs SST I/O. TLS so Get/flush/scan on other threads are not mixed in.
inline thread_local int t_xz_io = 0;
inline thread_local int t_blobfs_io = 0;
// DoSubCompactionGroup RPC workers: inbound remote subs must not mix into
// this process's owner-job counters / time series.
inline thread_local int t_probe_silence = 0;

struct RemoteExecSilence {
  RemoteExecSilence() { ++t_probe_silence; }
  ~RemoteExecSilence() { --t_probe_silence; }
  RemoteExecSilence(const RemoteExecSilence&) = delete;
  RemoteExecSilence& operator=(const RemoteExecSilence&) = delete;
};

inline thread_local uint64_t t_rwait_us = 0;
inline thread_local uint64_t t_rwait_n = 0;
inline thread_local uint64_t t_rhit = 0;
inline thread_local uint64_t t_xz_r_cmd = 0;
inline thread_local uint64_t t_xz_w_cmd = 0;
inline thread_local uint64_t t_rrpc = 0;
inline thread_local uint64_t t_wrpc = 0;
inline thread_local uint64_t t_rtask = 0;
inline thread_local uint64_t t_inflight = 0;
inline thread_local uint64_t t_infl_peak = 0;

inline std::atomic<uint64_t> g_xz_r{0};
inline std::atomic<uint64_t> g_xz_w{0};
inline std::atomic<uint64_t> g_xz_r_cmd{0};
inline std::atomic<uint64_t> g_xz_w_cmd{0};
inline std::atomic<uint64_t> g_idx_r{0};
inline std::atomic<uint64_t> g_idx_w{0};
inline std::atomic<uint64_t> g_rwait_us{0};
inline std::atomic<uint64_t> g_rwait_n{0};
inline std::atomic<uint64_t> g_rhit{0};
inline std::atomic<uint64_t> g_merge_cpu_us{0};
inline std::atomic<uint64_t> g_wdrain_us{0};
inline std::atomic<uint64_t> g_rrpc{0};
inline std::atomic<uint64_t> g_wrpc{0};
inline std::atomic<uint64_t> g_rtask{0};
inline std::atomic<uint64_t> g_infl_peak{0};

struct ScopeXz {
  const bool active;
  ScopeXz() : active(t_probe_silence <= 0 && Enabled()) {
    if (!active) {
      return;
    }
    ++t_xz_io;
    t_rwait_us = 0;
    t_rwait_n = 0;
    t_rhit = 0;
    t_xz_r_cmd = 0;
    t_xz_w_cmd = 0;
    t_rrpc = 0;
    t_wrpc = 0;
    t_rtask = 0;
    t_inflight = 0;
    t_infl_peak = 0;
  }
  ~ScopeXz() {
    if (!active) {
      return;
    }
    if (t_rwait_n != 0) {
      g_rwait_us.fetch_add(t_rwait_us, std::memory_order_relaxed);
      g_rwait_n.fetch_add(t_rwait_n, std::memory_order_relaxed);
      g_rhit.fetch_add(t_rhit, std::memory_order_relaxed);
    }
    if (t_xz_r_cmd != 0) {
      g_xz_r_cmd.fetch_add(t_xz_r_cmd, std::memory_order_relaxed);
    }
    if (t_xz_w_cmd != 0) {
      g_xz_w_cmd.fetch_add(t_xz_w_cmd, std::memory_order_relaxed);
    }
    if (t_rrpc != 0) {
      g_rrpc.fetch_add(t_rrpc, std::memory_order_relaxed);
    }
    if (t_wrpc != 0) {
      g_wrpc.fetch_add(t_wrpc, std::memory_order_relaxed);
    }
    if (t_rtask != 0) {
      g_rtask.fetch_add(t_rtask, std::memory_order_relaxed);
    }
    if (t_infl_peak != 0) {
      uint64_t peak = g_infl_peak.load(std::memory_order_relaxed);
      while (t_infl_peak > peak &&
             !g_infl_peak.compare_exchange_weak(peak, t_infl_peak,
                                                std::memory_order_relaxed)) {
      }
    }
    --t_xz_io;
  }
  ScopeXz(const ScopeXz&) = delete;
  ScopeXz& operator=(const ScopeXz&) = delete;
};

inline void AccXzRead(uint64_t data, uint64_t cmd) {
  if (t_probe_silence > 0 || t_xz_io <= 0) {
    return;
  }
  if (data != 0) {
    g_xz_r.fetch_add(data, std::memory_order_relaxed);
  }
  t_xz_r_cmd += cmd;
}

inline void AccXzWrite(uint64_t data, uint64_t cmd) {
  if (t_probe_silence > 0 || t_xz_io <= 0) {
    return;
  }
  if (data != 0) {
    g_xz_w.fetch_add(data, std::memory_order_relaxed);
  }
  t_xz_w_cmd += cmd;
}

inline void AccIdxRead(uint64_t bytes) {
  if (t_probe_silence > 0 || t_blobfs_io <= 0 || bytes == 0) {
    return;
  }
  g_idx_r.fetch_add(bytes, std::memory_order_relaxed);
}

inline void AccIdxWrite(uint64_t bytes) {
  if (t_probe_silence > 0 || t_blobfs_io <= 0 || bytes == 0) {
    return;
  }
  g_idx_w.fetch_add(bytes, std::memory_order_relaxed);
}

inline void AccWrpc() {
  if (t_probe_silence > 0 || t_xz_io <= 0) {
    return;
  }
  t_wrpc += 1;
}

inline void AccPrefetchWait(uint64_t us) {
  if (t_probe_silence > 0 || t_xz_io <= 0) {
    return;
  }
  t_rwait_us += us;
  t_rwait_n += 1;
  if (us < 30) {
    t_rhit += 1;
  }
}

inline void AccInflightSub(uint64_t bytes) {
  if (t_probe_silence > 0 || t_xz_io <= 0 || bytes == 0) {
    return;
  }
  t_inflight = t_inflight > bytes ? t_inflight - bytes : 0;
}

inline void AccMergeCpu(uint64_t us) {
  if (t_probe_silence > 0 || t_xz_io <= 0 || us == 0) {
    return;
  }
  g_merge_cpu_us.fetch_add(us, std::memory_order_relaxed);
}

inline void AccWdrain(uint64_t us) {
  if (t_probe_silence > 0 || t_xz_io <= 0 || us == 0) {
    return;
  }
  g_wdrain_us.fetch_add(us, std::memory_order_relaxed);
}

inline void AccXzReadIssuedCmd(char* cmd) {
  if (t_probe_silence > 0 || t_xz_io <= 0 || cmd == nullptr) {
    return;
  }
  spdk_env::ReadBlocksArg hdr;
  hdr.FromBuffer(cmd);
  const uint64_t n = hdr.block_cnt;
  const uint64_t cmd_bytes =
      sizeof(spdk_env::ReadBlocksArg) + sizeof(spdk_env::ReadTask) * n;
  uint64_t data = 0;
  const auto* tasks = reinterpret_cast<const spdk_env::ReadTask*>(
      cmd + sizeof(spdk_env::ReadBlocksArg));
  for (uint64_t i = 0; i < n; ++i) {
    data += tasks[i].lba_cnt * spdk_env::kBytesPreLogicBlock;
  }
  if (data != 0) {
    g_xz_r.fetch_add(data, std::memory_order_relaxed);
    t_inflight += data;
    if (t_inflight > t_infl_peak) {
      t_infl_peak = t_inflight;
    }
  }
  t_xz_r_cmd += cmd_bytes;
  t_rrpc += 1;
  t_rtask += n;
}

inline void AccInflightSubIssuedCmd(char* cmd) {
  if (t_probe_silence > 0 || t_xz_io <= 0 || cmd == nullptr) {
    return;
  }
  spdk_env::ReadBlocksArg hdr;
  hdr.FromBuffer(cmd);
  const uint64_t n = hdr.block_cnt;
  uint64_t data = 0;
  const auto* tasks = reinterpret_cast<const spdk_env::ReadTask*>(
      cmd + sizeof(spdk_env::ReadBlocksArg));
  for (uint64_t i = 0; i < n; ++i) {
    data += tasks[i].lba_cnt * spdk_env::kBytesPreLogicBlock;
  }
  AccInflightSub(data);
}

struct Rec {
  bool on = false;
  uint64_t seq = 0;
  uint64_t job_id = 0;
  int level = -1;
  int in0 = 0;
  int in1 = 0;
  uint32_t shard = 0;
  int subs = 0;
  int reuse_n = 0;
  uint64_t t0_ns = 0;
  uint64_t dur_us = 0;
  uint64_t r_pay = 0;
  uint64_t r_io = 0;
  uint64_t w_pay = 0;
  uint64_t w_io = 0;
  uint64_t reuse_pay = 0;
  uint64_t reuse_io = 0;
  uint64_t idx_r = 0;
  uint64_t idx_w = 0;
  uint64_t xz_r = 0;
  uint64_t xz_w = 0;
  uint64_t xz_r_cmd = 0;
  uint64_t xz_w_cmd = 0;
  uint64_t idx_us = 0;
  uint64_t plan_us = 0;
  uint64_t sub_us = 0;
  uint64_t sst_us = 0;
  uint64_t rwait_us = 0;
  uint64_t rwait_n = 0;
  uint64_t rhit = 0;
  uint64_t merge_cpu_us = 0;
  uint64_t wdrain_us = 0;
  uint64_t rrpc = 0;
  uint64_t wrpc = 0;
  uint64_t rtask = 0;
  uint64_t infl_peak = 0;
  int ok = 0;
};

inline FILE* LogFile() {
  static FILE* f = nullptr;
  static std::once_flag once;
  std::call_once(once, [] {
    const char* path = std::getenv("ELSMTREE_COMPACTION_IO_LOG");
    if (path == nullptr || path[0] == '\0') {
      path = "/tmp/elsm_compaction_io.log";
    }
    f = std::fopen(path, "w");
    if (f == nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_c_io open_failed path=", path, " errno=", errno);
      return;
    }
    std::setvbuf(f, nullptr, _IOFBF, 64 * 1024);
    std::fputs(
        "# elsm_c_io seq job_id level shard in0 in1 subs reuse_n dur_us "
        "r_pay r_io w_pay w_io reuse_pay reuse_io idx_r idx_w "
        "xz_r xz_w xz_r_cmd xz_w_cmd idx_us plan_us sub_us sst_us "
        "rwait_us rwait_n rhit merge_cpu_us wdrain_us rrpc wrpc rtask "
        "infl_peak ok\n",
        f);
    std::fflush(f);
    thread_safe_print::ThreadSafePrintLineToStdErr("elsm_c_io log=", path);
  });
  return f;
}

inline void Emit(const Rec& rec) {
  if (!rec.on) {
    return;
  }
  FILE* f = LogFile();
  if (f == nullptr) {
    return;
  }
  char buf[1536];
  const int n = std::snprintf(
      buf, sizeof(buf),
      "elsm_c_io seq=%llu job_id=%llu level=%d shard=%u in0=%d in1=%d "
      "subs=%d reuse_n=%d dur_us=%llu r_pay=%llu r_io=%llu w_pay=%llu "
      "w_io=%llu reuse_pay=%llu reuse_io=%llu idx_r=%llu idx_w=%llu "
      "xz_r=%llu xz_w=%llu xz_r_cmd=%llu xz_w_cmd=%llu idx_us=%llu "
      "plan_us=%llu sub_us=%llu sst_us=%llu rwait_us=%llu rwait_n=%llu "
      "rhit=%llu merge_cpu_us=%llu wdrain_us=%llu rrpc=%llu wrpc=%llu "
      "rtask=%llu infl_peak=%llu ok=%d\n",
      static_cast<unsigned long long>(rec.seq),
      static_cast<unsigned long long>(rec.job_id), rec.level, rec.shard,
      rec.in0, rec.in1, rec.subs, rec.reuse_n,
      static_cast<unsigned long long>(rec.dur_us),
      static_cast<unsigned long long>(rec.r_pay),
      static_cast<unsigned long long>(rec.r_io),
      static_cast<unsigned long long>(rec.w_pay),
      static_cast<unsigned long long>(rec.w_io),
      static_cast<unsigned long long>(rec.reuse_pay),
      static_cast<unsigned long long>(rec.reuse_io),
      static_cast<unsigned long long>(rec.idx_r),
      static_cast<unsigned long long>(rec.idx_w),
      static_cast<unsigned long long>(rec.xz_r),
      static_cast<unsigned long long>(rec.xz_w),
      static_cast<unsigned long long>(rec.xz_r_cmd),
      static_cast<unsigned long long>(rec.xz_w_cmd),
      static_cast<unsigned long long>(rec.idx_us),
      static_cast<unsigned long long>(rec.plan_us),
      static_cast<unsigned long long>(rec.sub_us),
      static_cast<unsigned long long>(rec.sst_us),
      static_cast<unsigned long long>(rec.rwait_us),
      static_cast<unsigned long long>(rec.rwait_n),
      static_cast<unsigned long long>(rec.rhit),
      static_cast<unsigned long long>(rec.merge_cpu_us),
      static_cast<unsigned long long>(rec.wdrain_us),
      static_cast<unsigned long long>(rec.rrpc),
      static_cast<unsigned long long>(rec.wrpc),
      static_cast<unsigned long long>(rec.rtask),
      static_cast<unsigned long long>(rec.infl_peak), rec.ok);
  if (n <= 0) {
    return;
  }
  static std::mutex mu;
  std::lock_guard<std::mutex> g(mu);
  std::fwrite(buf, 1, static_cast<size_t>(n), f);
  std::fflush(f);
}

inline void ResetIoCounters() {
  g_xz_r.store(0, std::memory_order_relaxed);
  g_xz_w.store(0, std::memory_order_relaxed);
  g_xz_r_cmd.store(0, std::memory_order_relaxed);
  g_xz_w_cmd.store(0, std::memory_order_relaxed);
  g_idx_r.store(0, std::memory_order_relaxed);
  g_idx_w.store(0, std::memory_order_relaxed);
  g_rwait_us.store(0, std::memory_order_relaxed);
  g_rwait_n.store(0, std::memory_order_relaxed);
  g_rhit.store(0, std::memory_order_relaxed);
  g_merge_cpu_us.store(0, std::memory_order_relaxed);
  g_wdrain_us.store(0, std::memory_order_relaxed);
  g_rrpc.store(0, std::memory_order_relaxed);
  g_wrpc.store(0, std::memory_order_relaxed);
  g_rtask.store(0, std::memory_order_relaxed);
  g_infl_peak.store(0, std::memory_order_relaxed);
}

struct BlobfsIoOnThread {
  explicit BlobfsIoOnThread(bool on) : on_(on) {
    if (on_) {
      ++t_blobfs_io;
    }
  }
  ~BlobfsIoOnThread() {
    if (on_) {
      --t_blobfs_io;
    }
  }
  BlobfsIoOnThread(const BlobfsIoOnThread&) = delete;
  BlobfsIoOnThread& operator=(const BlobfsIoOnThread&) = delete;

 private:
  bool on_;
};

struct Guard {
  Rec* rec;
  explicit Guard(Rec* rec) : rec(rec) {
    if (rec == nullptr || !rec->on) {
      this->rec = nullptr;
      return;
    }
    static std::atomic<uint64_t> seq{0};
    rec->seq = seq.fetch_add(1, std::memory_order_relaxed) + 1;
    rec->t0_ns = NowNs();
    ResetIoCounters();
    ++t_blobfs_io;
  }
  void FreezeJobLog() {
    rec->dur_us = (NowNs() - rec->t0_ns) / 1000ull;
    rec->xz_r = g_xz_r.load(std::memory_order_relaxed);
    rec->xz_w = g_xz_w.load(std::memory_order_relaxed);
    rec->xz_r_cmd = g_xz_r_cmd.load(std::memory_order_relaxed);
    rec->xz_w_cmd = g_xz_w_cmd.load(std::memory_order_relaxed);
    rec->idx_r = g_idx_r.load(std::memory_order_relaxed);
    rec->idx_w = g_idx_w.load(std::memory_order_relaxed);
    rec->rwait_us = g_rwait_us.load(std::memory_order_relaxed);
    rec->rwait_n = g_rwait_n.load(std::memory_order_relaxed);
    rec->rhit = g_rhit.load(std::memory_order_relaxed);
    rec->merge_cpu_us = g_merge_cpu_us.load(std::memory_order_relaxed);
    rec->wdrain_us = g_wdrain_us.load(std::memory_order_relaxed);
    rec->rrpc = g_rrpc.load(std::memory_order_relaxed);
    rec->wrpc = g_wrpc.load(std::memory_order_relaxed);
    rec->rtask = g_rtask.load(std::memory_order_relaxed);
    rec->infl_peak = g_infl_peak.load(std::memory_order_relaxed);
  }
  ~Guard() {
    if (rec != nullptr) {
      FreezeJobLog();
      --t_blobfs_io;
      Emit(*rec);
    }
  }
  Guard(const Guard&) = delete;
  Guard& operator=(const Guard&) = delete;
};

}  // namespace compaction_io_probe
}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_COMPACTION_IO_PROBE_H_
