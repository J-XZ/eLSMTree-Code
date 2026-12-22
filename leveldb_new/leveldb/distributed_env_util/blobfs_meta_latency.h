#pragma once

#include "elsmtree_ha_probe.h"

#ifdef ELSMTREE_BLOB_META

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <utility>

namespace spdk_env {

enum class BlobMetaOp : int {
  kReadMeta,
  kCreate,
  kDelete,
  kReadMetaHit,
  kReadMetaMiss,
  kPublishMulti,
  kCopyReadMeta,
  kCopyCreate,
  kCopyDelete,
  kCopyReadMetaHit,
  kCopyReadMetaMiss,
  kCount,
};

struct BlobMetaOpStat {
  static constexpr int kSubBuckets = 64;
  static constexpr int kGroups = 32;
  static constexpr std::size_t kTotalBuckets = kSubBuckets * kGroups + 1;

  static_assert(std::atomic<uint64_t>::is_always_lock_free);
  std::atomic<uint64_t> n{0};
  std::atomic<uint64_t> sum_ns{0};
  std::atomic<uint64_t> buckets[kTotalBuckets]{};

  static std::size_t BucketForNs(uint64_t ns) {
    if (ns < 64) return static_cast<std::size_t>(ns);
    const int msb = 63 - __builtin_clzll(ns);
    const int group = msb - 5;
    if (group >= kGroups) return kTotalBuckets - 1;
    return static_cast<std::size_t>(group) * kSubBuckets +
           static_cast<std::size_t>((ns >> (group - 1)) & 63ULL);
  }

  static double BucketMidNs(std::size_t idx) {
    if (idx < 64) return static_cast<double>(idx);
    if (idx >= kTotalBuckets - 1) {
      return static_cast<double>(64ULL << (kGroups - 1));
    }
    const std::size_t group = idx / kSubBuckets;
    const std::size_t sub = idx % kSubBuckets;
    const uint64_t step = 1ULL << (group - 1);
    const uint64_t lo = (64ULL + sub) * step;
    return static_cast<double>(lo) + 0.5 * static_cast<double>(step);
  }
};

class BlobMetaLatency {
 public:
  static BlobMetaLatency& Get() {
    static BlobMetaLatency inst;
    return inst;
  }

  ~BlobMetaLatency() { StopDumper(); }

  void Record(BlobMetaOp op, uint64_t ns, uint64_t batch_count = 1) {
    const int i = static_cast<int>(op);
    if (i < 0 || i >= static_cast<int>(BlobMetaOp::kCount) ||
        batch_count == 0) {
      return;
    }
    const uint64_t per_file_ns = ns / batch_count;
    auto& st = by_op_[i];
    st.n.fetch_add(batch_count, std::memory_order_relaxed);
    st.sum_ns.fetch_add(ns, std::memory_order_release);
    st.buckets[BlobMetaOpStat::BucketForNs(per_file_ns)].fetch_add(
        batch_count, std::memory_order_release);
  }

  void RecordForCopy(BlobMetaOp op, uint64_t which_copy, uint64_t ns,
                     uint64_t batch_count = 1) {
    Record(op, ns, batch_count);
    if (which_copy == 0) return;
    switch (op) {
      case BlobMetaOp::kReadMeta:
        return Record(BlobMetaOp::kCopyReadMeta, ns, batch_count);
      case BlobMetaOp::kCreate:
        return Record(BlobMetaOp::kCopyCreate, ns, batch_count);
      case BlobMetaOp::kDelete:
        return Record(BlobMetaOp::kCopyDelete, ns, batch_count);
      case BlobMetaOp::kReadMetaHit:
        return Record(BlobMetaOp::kCopyReadMetaHit, ns, batch_count);
      case BlobMetaOp::kReadMetaMiss:
        return Record(BlobMetaOp::kCopyReadMetaMiss, ns, batch_count);
      default:
        return;
    }
  }

  void RecordReadForCopy(uint64_t which_copy, uint64_t ns, bool hit) {
    RecordForCopy(BlobMetaOp::kReadMeta, which_copy, ns);
    RecordForCopy(hit ? BlobMetaOp::kReadMetaHit : BlobMetaOp::kReadMetaMiss,
                  which_copy, ns);
  }

  void Dump(const char* why) {
    static constexpr const char* kNames[] = {
        "ReadFileMeta",        "CreateFile",          "DeleteFile",
        "ReadFileMetaHit",     "ReadFileMetaMiss",    "PublishFileMulti",
        "CopyReadFileMeta",    "CopyCreateFile",      "CopyDeleteFile",
        "CopyReadFileMetaHit", "CopyReadFileMetaMiss"};
    constexpr int kOpCount = static_cast<int>(BlobMetaOp::kCount);
    static_assert(sizeof(kNames) / sizeof(kNames[0]) == kOpCount);
    const auto ts_ns = static_cast<long long>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    Snapshot snapshots[kOpCount];
    for (int i = 0; i < kOpCount; ++i) {
      if (!ReadSnapshot(by_op_[i], snapshots[i])) {
        std::fprintf(stderr,
                     "BLOB_META_SNAPSHOT_BUSY why=%s ts_ns=%lld op=%s\n", why,
                     ts_ns, kNames[i]);
        return;
      }
    }

    Snapshot all{};
    for (int i = 0; i < kOpCount; ++i) {
      const auto& snap = snapshots[i];
      if (snap.n == 0) continue;
      if (i <= static_cast<int>(BlobMetaOp::kDelete)) {
        all.n += snap.n;
        all.sum_ns += snap.sum_ns;
        for (std::size_t idx = 0; idx < BlobMetaOpStat::kTotalBuckets; ++idx) {
          all.buckets[idx] += snap.buckets[idx];
        }
      }
      PrintOne(why, ts_ns, kNames[i], snap);
      PrintHistogram(why, ts_ns, kNames[i], snap);
    }
    PrintOne(why, ts_ns, "ALL", all);
    std::fflush(stderr);
  }

  void StartDumper() {
    bool expected = false;
    if (!started_.compare_exchange_strong(expected, true)) {
      return;
    }
    Dump("start");
    thr_ = std::thread([this] {
      while (!stopped_.load(std::memory_order_acquire)) {
        for (int i = 0; i < 50 && !stopped_.load(std::memory_order_acquire);
             ++i) {
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (!stopped_.load(std::memory_order_acquire)) {
          Dump("periodic");
        }
      }
    });
  }

  void StopDumper() {
    if (!started_.load(std::memory_order_acquire)) {
      return;
    }
    if (stopped_.exchange(true, std::memory_order_acq_rel)) return;
    if (thr_.joinable()) {
      thr_.join();
    }
    Dump("stop");
  }

 private:
  struct Snapshot {
    uint64_t n;
    uint64_t sum_ns;
    uint64_t buckets[BlobMetaOpStat::kTotalBuckets];
  };

  static bool ReadSnapshot(const BlobMetaOpStat& stat, Snapshot& snap) {
    for (int attempt = 0; attempt < 8; ++attempt) {
      snap.n = stat.n.load(std::memory_order_relaxed);
      uint64_t bucket_count = 0;
      for (std::size_t idx = 0; idx < BlobMetaOpStat::kTotalBuckets; ++idx) {
        snap.buckets[idx] = stat.buckets[idx].load(std::memory_order_acquire);
        bucket_count += snap.buckets[idx];
      }
      snap.sum_ns = stat.sum_ns.load(std::memory_order_acquire);
      if (bucket_count == snap.n &&
          stat.n.load(std::memory_order_relaxed) == snap.n) {
        return true;
      }
    }
    return false;
  }

  static void PrintOne(const char* why, long long ts_ns, const char* op,
                       const Snapshot& snap) {
    const double avg_us = snap.n == 0
                              ? 0.0
                              : (static_cast<double>(snap.sum_ns) / 1000.0) /
                                    static_cast<double>(snap.n);
    const auto target =
        static_cast<uint64_t>(std::ceil(0.90 * static_cast<double>(snap.n)));
    uint64_t cumulative = 0;
    double p90_us = 0.0;
    for (std::size_t idx = 0; idx < BlobMetaOpStat::kTotalBuckets; ++idx) {
      cumulative += snap.buckets[idx];
      if (cumulative >= target) {
        p90_us = BlobMetaOpStat::BucketMidNs(idx) / 1000.0;
        break;
      }
    }
    std::fprintf(stderr,
                 "BLOB_META_LAT why=%s ts_ns=%lld op=%s n=%llu avg_us=%.3f "
                 "p90_us=%.3f\n",
                 why, ts_ns, op, static_cast<unsigned long long>(snap.n),
                 avg_us, p90_us);
  }

  static void PrintHistogram(const char* why, long long ts_ns, const char* op,
                             const Snapshot& snap) {
    flockfile(stderr);
    std::fprintf(
        stderr,
        "BLOB_META_HIST why=%s ts_ns=%lld op=%s n=%llu sum_ns=%llu buckets=",
        why, ts_ns, op, static_cast<unsigned long long>(snap.n),
        static_cast<unsigned long long>(snap.sum_ns));
    const char* separator = "";
    for (std::size_t idx = 0; idx < BlobMetaOpStat::kTotalBuckets; ++idx) {
      if (snap.buckets[idx] == 0) continue;
      std::fprintf(stderr, "%s%zu:%llu", separator, idx,
                   static_cast<unsigned long long>(snap.buckets[idx]));
      separator = ",";
    }
    std::fputc('\n', stderr);
    funlockfile(stderr);
  }

  BlobMetaOpStat by_op_[static_cast<int>(BlobMetaOp::kCount)];
  std::atomic<bool> started_{false};
  std::atomic<bool> stopped_{false};
  std::thread thr_;
};

inline thread_local int blob_meta_read_suppress_depth = 0;

inline bool BlobMetaReadSuppressed() {
  return blob_meta_read_suppress_depth != 0;
}

class BlobMetaReadSuppressGuard {
 public:
  BlobMetaReadSuppressGuard() { ++blob_meta_read_suppress_depth; }
  ~BlobMetaReadSuppressGuard() { --blob_meta_read_suppress_depth; }

  BlobMetaReadSuppressGuard(const BlobMetaReadSuppressGuard&) = delete;
  BlobMetaReadSuppressGuard& operator=(const BlobMetaReadSuppressGuard&) =
      delete;
};

inline uint64_t BlobMetaElapsedNs(
    std::chrono::steady_clock::time_point start,
    std::chrono::steady_clock::time_point finish) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(finish - start)
      .count();
}

template <class RecordLatency>
class BlobMetaLatencyScope {
 public:
  explicit BlobMetaLatencyScope(RecordLatency record, bool enabled = true)
      : record_(std::move(record)),
        enabled_(enabled),
        start_(enabled ? std::chrono::steady_clock::now()
                       : std::chrono::steady_clock::time_point{}) {}

  ~BlobMetaLatencyScope() {
    if (enabled_) {
      record_(BlobMetaElapsedNs(start_, std::chrono::steady_clock::now()));
    }
  }

  BlobMetaLatencyScope(const BlobMetaLatencyScope&) = delete;
  BlobMetaLatencyScope& operator=(const BlobMetaLatencyScope&) = delete;

 private:
  RecordLatency record_;
  bool enabled_;
  std::chrono::steady_clock::time_point start_;
};

}  // namespace spdk_env

#define BLOB_META_LAT_START_DUMPER() \
  ::spdk_env::BlobMetaLatency::Get().StartDumper()
#define BLOB_META_LAT_STOP_DUMPER() \
  ::spdk_env::BlobMetaLatency::Get().StopDumper()

#else

namespace spdk_env {

inline constexpr bool BlobMetaReadSuppressed() { return false; }
struct BlobMetaReadSuppressGuard {};

}  // namespace spdk_env

#define BLOB_META_LAT_START_DUMPER() ((void)0)
#define BLOB_META_LAT_STOP_DUMPER() ((void)0)

#endif /* ELSMTREE_BLOB_META */
