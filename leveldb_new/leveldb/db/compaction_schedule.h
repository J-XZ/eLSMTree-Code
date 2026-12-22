#ifndef STORAGE_LEVELDB_DB_COMPACTION_SCHEDULE_H_
#define STORAGE_LEVELDB_DB_COMPACTION_SCHEDULE_H_

#include "distributed_env_util/const_value.h"
#include "leveldb/status.h"

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

namespace leveldb {

enum class BgWorkKind { kFlush, kCompaction, kEdit };

struct LevelDebt {
  uint64_t extra_bytes = 0;
  int extra_files = 0;
};

struct NodeTaskSlice {
  int node_index = 0;
  int task_begin = 0;
  int task_count = 0;
};

struct AdmissionState {
  int flush_queued = 0;
  int flush_running = 0;
  int compaction_queued = 0;
  int compaction_running = 0;
  int edit_queued = 0;
  int edit_running = 0;
};

struct FlushTokenState {
  uint64_t queued = 0;
  uint64_t running = 0;

  bool Queue(uint64_t token) {
    if (token == 0 || queued != 0 || running != 0) {
      return false;
    }
    queued = token;
    return true;
  }

  bool Start(uint64_t token) {
    if (token == 0 || queued != token || running != 0) {
      return false;
    }
    queued = 0;
    running = token;
    return true;
  }

  bool Finish(uint64_t token) {
    if (token == 0 || running != token) {
      return false;
    }
    running = 0;
    return true;
  }

  bool CancelQueued(uint64_t token) {
    if (token == 0 || queued != token) {
      return false;
    }
    queued = 0;
    return true;
  }

  void Invalidate() {
    queued = 0;
    running = 0;
  }
};

inline uint64_t LevelMaxBytes(int level) {
  uint64_t result = static_cast<uint64_t>(config::kBaseLevelByteSize);
  while (level > 1) {
    result *= static_cast<uint64_t>(config::kLevelSizeMultiplier);
    --level;
  }
  return result;
}

inline LevelDebt ComputeLevelDebt(int level, int file_count,
                                  uint64_t level_bytes) {
  LevelDebt debt;
  if (level <= 0) {
    debt.extra_files = std::max(0, file_count - config::L0CompactionTrigger());
    if (file_count > 0 && debt.extra_files > 0) {
      debt.extra_bytes = level_bytes * static_cast<uint64_t>(debt.extra_files) /
                         static_cast<uint64_t>(file_count);
    }
    return debt;
  }
  if (level < config::DrainLevelsBelow()) {
    debt.extra_bytes = level_bytes;
    debt.extra_files = file_count;
    return debt;
  }
  const uint64_t cap = LevelMaxBytes(level);
  debt.extra_bytes = level_bytes > cap ? level_bytes - cap : 0;
  return debt;
}

inline std::vector<NodeTaskSlice> AssignSubcompactionTasks(
    int task_count, int node_count, uint64_t start_offset) {
  std::vector<NodeTaskSlice> slices;
  if (task_count <= 0 || node_count <= 0) {
    return slices;
  }
  const int quotient = task_count / node_count;
  const int remainder = task_count % node_count;
  int task_i = 0;
  slices.reserve(static_cast<size_t>(std::min(task_count, node_count)));
  for (int i = 0; i < node_count; ++i) {
    const int ntasks = quotient + (i < remainder ? 1 : 0);
    if (ntasks == 0) {
      continue;
    }
    const int node =
        static_cast<int>((start_offset + static_cast<uint64_t>(i)) %
                         static_cast<uint64_t>(node_count));
    slices.push_back({node, task_i, ntasks});
    task_i += ntasks;
  }
  return slices;
}

inline int AdmissionFlushInFlight(const AdmissionState& state) {
  return state.flush_queued + state.flush_running;
}

inline int AdmissionCompactionInFlight(const AdmissionState& state) {
  return state.compaction_queued + state.compaction_running;
}

inline int AdmissionEditInFlight(const AdmissionState& state) {
  return state.edit_queued + state.edit_running;
}

inline bool AdmissionAllows(
    const AdmissionState& state, BgWorkKind kind,
    int flush_capacity = config::kMaxQueuedOrRunningFlush) {
  switch (kind) {
    case BgWorkKind::kFlush:
      return AdmissionFlushInFlight(state) < std::max(1, flush_capacity);
    case BgWorkKind::kEdit:
      return AdmissionEditInFlight(state) <
             config::kMaxQueuedOrRunningEditApply;
    case BgWorkKind::kCompaction:
      break;
  }
  return AdmissionCompactionInFlight(state) <
         config::kMaxQueuedOrRunningCompaction;
}

// Pending version installs retire in-flight flush/compaction slots (and unblock
// ReportFlush), so they must stay schedulable when the other caps are full.
// They get a dedicated drain-only token kind: the token may not start a flush
// or pick a compaction, so it cannot leak work past the kFlush/kCompaction
// caps, and one in-flight drainer is enough because a drain pops everything.
// Tokens are strict at execution time as well: a kFlush slot must never end up
// running a compaction, or a long job would hold the only flush slot and stall
// every writer on a full imm_.
inline bool SelectAdmittedBgWork(
    const AdmissionState& state, bool want_flush, bool want_edit,
    bool want_compact, BgWorkKind* kind,
    int flush_capacity = config::kMaxQueuedOrRunningFlush) {
  if (want_edit && AdmissionAllows(state, BgWorkKind::kEdit)) {
    *kind = BgWorkKind::kEdit;
    return true;
  }
  if (want_flush &&
      AdmissionAllows(state, BgWorkKind::kFlush, flush_capacity)) {
    *kind = BgWorkKind::kFlush;
    return true;
  }
  if (want_compact && AdmissionAllows(state, BgWorkKind::kCompaction)) {
    *kind = BgWorkKind::kCompaction;
    return true;
  }
  return false;
}

inline int* AdmissionQueuedCounter(AdmissionState* state, BgWorkKind kind) {
  switch (kind) {
    case BgWorkKind::kFlush:
      return &state->flush_queued;
    case BgWorkKind::kEdit:
      return &state->edit_queued;
    case BgWorkKind::kCompaction:
      break;
  }
  return &state->compaction_queued;
}

inline int* AdmissionRunningCounter(AdmissionState* state, BgWorkKind kind) {
  switch (kind) {
    case BgWorkKind::kFlush:
      return &state->flush_running;
    case BgWorkKind::kEdit:
      return &state->edit_running;
    case BgWorkKind::kCompaction:
      break;
  }
  return &state->compaction_running;
}

inline void AdmissionNoteQueued(AdmissionState* state, BgWorkKind kind) {
  ++(*AdmissionQueuedCounter(state, kind));
}

inline void AdmissionNoteCancelled(AdmissionState* state, BgWorkKind kind) {
  int* queued = AdmissionQueuedCounter(state, kind);
  if (*queued > 0) {
    --(*queued);
  }
}

inline void AdmissionNoteStarted(AdmissionState* state, BgWorkKind kind) {
  int* queued = AdmissionQueuedCounter(state, kind);
  int* running = AdmissionRunningCounter(state, kind);
  if (*queued > 0) {
    --(*queued);
  }
  ++(*running);
}

inline void AdmissionNoteFinished(AdmissionState* state, BgWorkKind kind) {
  int* running = AdmissionRunningCounter(state, kind);
  if (*running > 0) {
    --(*running);
  }
}

// Apply must not join dead-slot flush/edit/compaction. Freeze only
// finishes running kFlush, so a queued token still occupies the cap and
// MaybeSchedule never admits a new CompactMemTable of the same imm_.
inline void AdmissionReset(AdmissionState* state) { *state = AdmissionState{}; }

inline Status CheckActiveComputeNodeCnt(int active_cnt, int topology_cnt) {
  if (topology_cnt < 1) {
    return Status::InvalidArgument("compute topology size must be >= 1");
  }
  if (active_cnt < 1 || active_cnt > topology_cnt) {
    return Status::InvalidArgument(
        "active compute node count must satisfy 1 <= n <= topology, got " +
        std::to_string(active_cnt) +
        " topology=" + std::to_string(topology_cnt));
  }
  return Status::OK();
}

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_DB_COMPACTION_SCHEDULE_H_
