#pragma once

#include "distributed_env_util/calculate_byte_static.h"
#include "elsmtree_ha_probe.h"
#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <string>

namespace spdk_env {

extern const std::string kZkRootNode;
extern const std::string kBlobfsFilesZkNode;
extern const std::string kLargeBinaryFilesZkNode;
extern const std::string kBlobfsProxyRootZkNode;
extern const std::string kBlobfsProxyMembersZkNode;
extern const std::string kBlobfsProxyOwnersZkNode;
extern const std::string kBlobfsProxyLastMountZkNode;
extern const std::string kBlobfsProxyPoolReadyZkNode;
extern const std::string kBlobfsProxySlotReplaceZkNode;
extern const std::string kBlobfsProxyLayoutZkNode;
extern const std::string kBlobfsProxyBlockAllocOwnerZkNode;
extern const std::string kBlobfsProxyBlockAllocEpochZkNode;
extern const std::string kBlobfsProxyBlockAllocReadyZkNode;
extern const std::string kBlockAllocStateRootZkNode;
inline constexpr char kBlockAllocNotActiveStatus[] = "block alloc not active";
inline constexpr char kBlockAllocRecoveringStatus[] = "block alloc recovering";
inline constexpr char kBlockAllocStaleReqStatus[] = "block alloc stale req id";
inline constexpr char kBlockAllocRebuildingStatus[] =
    "block alloc slot rebuilding";
extern const std::string kElsmMembersZkNode;
extern const std::string kLargeBinaryFileName;

constexpr uint64_t kMinFileSizeInMB = 1;
constexpr uint64_t kCompactionSstInitialFileBytes = kBytesPerMB;

constexpr int kBlobfsProxyConnectDeadlineMs = 1000;
constexpr int kBlobfsProxyFileRpcBudgetSec = 300;
constexpr int kBlobfsProxyFileOpDeadlineMs = 60000;
constexpr int kBlobfsProxyCopyRegisterDeadlineMs = 8000;
inline constexpr char kBlobfsCreateNoSpaceStatus[] =
    "insufficient BlobFS space";
inline constexpr char kBlobfsProxyNotOwnerStatus[] = "blobfs proxy not owner";
inline constexpr char kBlobfsProxyLoadingStatus[] = "blobfs proxy loading";

inline bool FileRpcStatusIsNodeExists(const std::string& status) {
  return status.find("node exists") != std::string::npos;
}

inline uint64_t BlobfsInitialFileSizeBytes(uint64_t size_mb) {
  const uint64_t mb = size_mb > kMinFileSizeInMB ? size_mb : kMinFileSizeInMB;
  return mb * kBytesPerMB;
}
constexpr uint64_t kMaxSizeOfPreLargeBinaryFile = 1024L * 1024 * 1024;
constexpr uint64_t kLbaPreCluster = 2048;
constexpr uint64_t kBytesPreLogicBlock = 512;
constexpr uint64_t kBytesPreCluster = kLbaPreCluster * kBytesPreLogicBlock;
constexpr uint64_t kBlockCntEachTimeAllocate = 6000;
// Start a background-to-the-lock refill when the local cache falls below
// this.  Must be < kBlockCntEachTimeAllocate and well below the deallocate
// return threshold (2 * kBlockCntEachTimeAllocate).
constexpr uint64_t kRefillLowWatermark = 1024;

constexpr uint64_t kBytesPreDataBlock = 4ULL * kBytesPerKB;

constexpr uint64_t kDataBlocksPreCluster =
    kBytesPreCluster / kBytesPreDataBlock;
}  // namespace spdk_env

// Grouping of constants.  We may want to make some of these
// parameters set via options.
namespace leveldb::config {

inline constexpr double kL0BloomDefaultFpr = 0.01;

constexpr int kL0CompactionTrigger = 3;
constexpr int kMergingHeapThreshold = 8;
constexpr int kL0IntraCompactionFanin = 32;
constexpr int kL0IntraCompactionTrigger = 32;
constexpr int kL0IntraMaxInputFiles = 128;

namespace detail {
inline int ReadClampedInt(const char* name, int fallback, int min, int max) {
  const char* value = std::getenv(name);
  if (value == nullptr) {
    return fallback;
  }
  char* end;
  const long parsed = std::strtol(value, &end, 10);
  if (end == value || *end != '\0') {
    return fallback;
  }
  return static_cast<int>(std::clamp<long>(parsed, min, max));
}
}  // namespace detail

inline bool L0IntraCompactionEnabled() {
  static const bool enabled = [] {
    const char* value = std::getenv("ELSMTREE_DISABLE_L0_INTRA_COMPACTION");
    return value == nullptr || value[0] != '1' || value[1] != '\0';
  }();
  return enabled;
}

inline bool MergingHeapEnabled() {
  static const bool enabled = [] {
    const char* value = std::getenv("ELSMTREE_DISABLE_MERGING_HEAP");
    return value == nullptr || value[0] != '1' || value[1] != '\0';
  }();
  return enabled;
}

constexpr int L0IntraCompactionFanin() { return kL0IntraCompactionFanin; }

constexpr int L0IntraCompactionTrigger() { return kL0IntraCompactionTrigger; }

inline int DrainLevelsBelow() {
  static const int value =
      detail::ReadClampedInt("ELSMTREE_DRAIN_LEVELS_BELOW", 0, 0, 6);
  return value;
}

inline int L0CompactionTrigger() {
  return DrainLevelsBelow() > 0 ? 1 : kL0CompactionTrigger;
}

constexpr int L0IntraMaxInputFiles() { return kL0IntraMaxInputFiles; }

constexpr double kBaseLevelByteSize = 125 * spdk_env::kBytesPerKB;

constexpr uint64_t kMemTableMaxSize = 3 * spdk_env::kBytesPerMB;
constexpr uint64_t kMaxFileSizeIncludeDataBlocks = 2 * spdk_env::kBytesPerMB;

constexpr uint64_t kBlockCacheSize = 0 * spdk_env::kBytesPerMB;

constexpr uint64_t kMaxOpenFiles = 65535;
constexpr uint64_t kBlockRestartInterval = 16;

constexpr uint64_t kInitWalFileSizeMb = 8;
constexpr uint64_t kInitManifestFileSizeMb = 12;

constexpr int kMaxConcurrentSubCompactionTasksPerNode = 4;

constexpr int kNvmfFlushReactorCount = 2;

constexpr int kMaxQueuedOrRunningFlush = 1;

constexpr int kMaxQueuedOrRunningCompaction = 4;

constexpr uint32_t kPlannerOwnerCount = 3;

inline bool MemtableReplicaEnabled(int client_cnt) { return client_cnt >= 1; }
// One drain-only token is enough: applying pending edits pops the whole queue.
constexpr int kMaxQueuedOrRunningEditApply = 1;
// Soft limit on number of level-0 files.  We slow down writes at this point.
constexpr int kL0SlowdownWritesTrigger = 64;
// Maximum number of level-0 files.  We stop writes at this point.
constexpr int kL0StopWritesTrigger = 128;

// L0: 9MB
// L1: 12MB
// L2: 120MB
// L3: 1200MB

constexpr int kLevelSizeMultiplier = 10;

constexpr int kJoinBarrierPollMs = 100;

constexpr int kEnvRpcServerThreadCnt = 10;
constexpr int kDbRpcServerThreadCnt = 15;

constexpr int kNumLevels = 7;

constexpr int kTableBuilderDmaBufferSize = 2 * spdk_env::kBytesPerMB;

constexpr int kMaxMemCompactLevel = 2;

}  // namespace leveldb::config
