#pragma once

#include "distributed_env_util/calculate_byte_static.h"
#include <cstdint>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace spdk_env {

using WriterBoot = std::pair<uint32_t, uint64_t>;

struct ReconcileFile {
  std::string name;
  std::string storage;
  std::vector<uint64_t> clusters;
  uint64_t size = 0;
  WriterBoot writer{};
};

struct ReconcileResult {
  bool fail_closed = false;
  bool orphan_gc_paused = false;
  std::string reason;
  std::vector<ReconcileFile> zk_set;
  std::vector<std::string> blobfs_delete;
  std::set<WriterBoot> online_reclaim;
};

enum class ReconcileRepair { kKeep, kUpdate, kConflict };

ReconcileRepair DecideBlobfsRepair(const ReconcileFile& current,
                                   const ReconcileFile& physical);

ReconcileResult ReconcileBlobfsB(const std::vector<ReconcileFile>& zk,
                                 const std::vector<ReconcileFile>& blobfs,
                                 const std::set<WriterBoot>& drained,
                                 bool allow_quiesced_gc, bool pause_orphan_gc);

void ReconcileSnapshotOrphanFilter(const std::set<std::string>& referenced,
                                   bool has_undecodable, ReconcileResult* plan);

inline uint64_t AlignBlobfsReserveMoreBytes(uint64_t more_size) {
  uint64_t aligned = (more_size / kBytesPerMB) * kBytesPerMB;
  if (more_size % kBytesPerMB != 0) {
    aligned += kBytesPerMB;
  }
  return aligned;
}

}  // namespace spdk_env
