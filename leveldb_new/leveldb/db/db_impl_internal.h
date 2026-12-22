// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_DB_DB_IMPL_INTERNAL_H_
#define STORAGE_LEVELDB_DB_DB_IMPL_INTERNAL_H_

#include "db/db_impl.h"
#include "elsmtree_ha_probe.h"
#include "leveldb/write_batch.h"
#include "util/mutexlock.h"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>
#include <string_view>

namespace leveldb {

namespace db_impl_detail {

struct FailCtrlrTarget {
  std::string ip;
  int port = 0;
  std::string ctrlr;
};

std::string StorageBdevToControllerName(std::string_view bdev_name);
std::vector<FailCtrlrTarget> BuildFailCtrlrTargetsForDeadSlot(
    int dead_slot,
    const std::vector<std::vector<std::string>>&
        storage_node_names_for_each_copy,
    const std::map<std::string, std::string>& storage_node_ip_map, int port);

enum class WriterAttemptState : uint8_t {
  kIdle,
  kWalInFlight,
  kAbandonedWal,
  kApplying,
  kRetryReady,
};

constexpr int kAddReplicaSubcompactionQuiesceTimeoutSec = 60;

template <typename Read>
Status ReadWithStorageFailoverRetry(Read&& read,
                                    const std::atomic<uint64_t>& epoch,
                                    const std::atomic<bool>& frozen,
                                    const std::atomic<bool>& shutting_down,
                                    port::Mutex& mutex,
                                    port::CondVar& failover_cv) {
  using Clock = std::chrono::steady_clock;
  constexpr auto kFreezeGrace = std::chrono::milliseconds(200);
  constexpr auto kRecoveryTimeout = std::chrono::seconds(30);
  constexpr int kMaxAttempts = 4;
  Clock::time_point recovery_deadline;

  for (int attempt = 1;; ++attempt) {
    if (shutting_down.load(std::memory_order_acquire)) {
      return Status::IOError("DB is shutting down");
    }
    const uint64_t epoch_before = epoch.load(std::memory_order_acquire);
    bool saw_freeze = false;
    Status s = read(epoch_before, saw_freeze);
    if (s.ok() || s.IsNotFound() || s.IsStaleShardEpoch() ||
        s.IsUnavailableView() || attempt == kMaxAttempts)
      return s;

    MutexLock lock(&mutex);
    auto transition_seen = [&] {
      return saw_freeze || frozen.load(std::memory_order_acquire) ||
             epoch.load(std::memory_order_acquire) != epoch_before;
    };
    const auto grace_deadline = Clock::now() + kFreezeGrace;
    while (!transition_seen() &&
           !shutting_down.load(std::memory_order_acquire) &&
           Clock::now() < grace_deadline) {
      failover_cv.WaitUntil(grace_deadline);
    }
    if (shutting_down.load(std::memory_order_acquire)) {
      return Status::IOError("DB is shutting down");
    }
    if (!transition_seen()) return s;

    if (recovery_deadline == Clock::time_point{}) {
      recovery_deadline = Clock::now() + kRecoveryTimeout;
    }
    while (frozen.load(std::memory_order_acquire) &&
           !shutting_down.load(std::memory_order_acquire)) {
      const auto now = Clock::now();
      if (now >= recovery_deadline) return s;
      // Some peers clear frozen without notifying this condition variable.
      failover_cv.WaitUntil(std::min(now + kFreezeGrace, recovery_deadline));
    }
  }
}

inline bool CanReserveWriteSequenceRange(uint64_t assigned, uint64_t count) {
  return assigned <= kMaxSequenceNumber &&
         count <= kMaxSequenceNumber - assigned;
}

inline bool ShouldFailClosedCompaction(bool storage_changed, const Status& s) {
  return !s.ok() && !(storage_changed && (s.IsIOError() || s.IsCorruption()));
}

}  // namespace db_impl_detail

struct CompactMemTableCallbackArg {
  std::shared_ptr<DBImpl::WriterContext> context;
  MemTable* origin_imm = nullptr;
  uint64_t pending_output = 0;
  bool should_handle = false;
  bool worker_ref = false;
  bool has_output = false;
  uint64_t client_log_number = 0;
  uint64_t sealed_for_shard_epoch = 0;
  uint64_t successor_first_wal = 0;
  uint64_t mem_seq = 0;
  uint64_t replica_config_epoch = 0;
  uint64_t flush_epoch = 0;
  uint64_t flush_token = 0;
};

struct DBImpl::Writer {
  Status status;
  Status admission_status;
  WriteBatch* batch{};
  SequenceNumber sequence_start = 0;
  uint32_t sequence_count = 0;
  bool sequence_reserved = false;
  bool sync{};
  bool done{};
  std::atomic<db_impl_detail::WriterAttemptState> attempt_state{
      db_impl_detail::WriterAttemptState::kIdle};
};

struct DBImpl::DispatchedWriter : Writer {
  explicit DispatchedWriter(std::unique_ptr<WriteBatch> updates)
      : owned_batch(std::move(updates)) {
    batch = owned_batch.get();
  }

  std::unique_ptr<WriteBatch> owned_batch;
  DBImpl::ShardWriteCompletion completion;
  std::unique_ptr<DispatchedWriter> next_completed;
};

extern int g_leveldb_bg_core;
extern thread_local thread_safe_print::ThreadLocalLogBuilder tb;

namespace db_impl_detail {

extern GrpcClientCache grpc_client_cache;
extern std::atomic<bool> g_fa_first_unfreeze_write;
extern std::atomic<bool> g_fa_first_commit;
#ifdef ELSMTREE_HA_FA_TS
extern std::atomic<bool> g_fa_first_visible;
#endif
extern std::atomic<bool> g_fa_imm_wait;
extern std::atomic<bool> g_fa_wal;
extern std::atomic<bool> g_fa_makeroom_l0;
extern std::atomic<bool> g_fa_msc_unfreeze;
extern std::atomic<bool> g_fa_bg_unfreeze;
extern std::atomic<bool> g_fa_copy_sync_run;

inline std::string GetCurrentTimeString() {
  auto now = std::chrono::system_clock::now();
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                now.time_since_epoch()) %
            1000;
  std::time_t now_c = std::chrono::system_clock::to_time_t(now);
  std::stringstream ss;
  ss << std::put_time(std::localtime(&now_c), "%F %T") << '.'
     << std::setfill('0') << std::setw(3) << ms.count();
  return ss.str();
}

inline bool SameShard(const ShardRoutingDelta& a, const ShardRoutingDelta& b) {
  return a.shard_epoch() == b.shard_epoch() &&
         a.min_key_include() == b.min_key_include() &&
         a.max_key_not_include() == b.max_key_not_include();
}

inline bool NContains(const std::string& min_key_include,
                      const std::string& max_key_not_include,
                      const Slice& key) {
  return ((min_key_include.empty() ||
           BytewiseComparator()->Compare(min_key_include, key) <= 0) &&
          (max_key_not_include.empty() ||
           BytewiseComparator()->Compare(key, max_key_not_include) < 0));
}

inline uint64_t AuthSteadyUs() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

inline void EmitAuthJobTiming(DBImpl* db_impl, const Compaction* c,
                              uint32_t owner) {
  if (db_impl == nullptr || !db_impl->enable_compaction_trace_) {
    return;
  }
  if (c == nullptr || c->reservation_job_id_ == 0) {
    return;
  }
  const uint64_t now = AuthSteadyUs();
  uint64_t wall = 0;
  if (c->auth_wall_start_us_ != 0 && now >= c->auth_wall_start_us_) {
    wall = now - c->auth_wall_start_us_;
  }
  uint64_t commit_us = 0;
  if (c->auth_commit_start_us_ != 0 && now >= c->auth_commit_start_us_) {
    commit_us = now - c->auth_commit_start_us_;
  }
  thread_safe_print::ThreadSafePrintLineToStdErr(
      "elsm_auth job_id=", c->reservation_job_id_, " owner=", owner,
      " reserve_us=", c->auth_reserve_us_, " commit_us=", commit_us,
      " wall_us=", wall);
}

void NoteFgInsertBlocked(const char* via, const char* wait_tag, int db_type);
void NoteFgInsertResumed(int l0, int has_imm, int db_type);
void ArmFgStallProbes();
void ArmPostUnfreezeWriteProbes();

}  // namespace db_impl_detail
}  // namespace leveldb

#endif
