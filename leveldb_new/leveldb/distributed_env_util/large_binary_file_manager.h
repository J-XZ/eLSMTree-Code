#pragma once

#include "distributed_env_util/calculate_byte_static.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/rpc_setup.h"
#include "distributed_env_util/zookeeper_client.h"
#include "leveldb/status.h"
#include <algorithm>
#include <bitset>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace spdk_env {

class DistributedEnvClient;

class LargeBinaryFileManager {
 public:
  struct Cluster {
    uint64_t start_lba = 0;
    const std::string* storage_node_name = nullptr;
  };

  static void AddCluster(const std::string* storage_name, uint64_t lba_offset,
                         std::vector<Cluster>& clusters);
  static void Init(
      std::vector<Cluster>& all_clusters_, uint64_t& block_cnt_,
      const std::map<std::string, uint64_t>& each_node_cluster_cnt);
};

struct BlockBitmapView {
  std::vector<LargeBinaryFileManager::Cluster> all_clusters;
  uint64_t block_cnt = 0;
  bool inited = false;
};

BlockBitmapView TryLoadBlockBitmapFromZk(
    uint64_t which_copy, ZookeeperClient* zk_client,
    const std::set<std::string>& intern_storage_names,
    const std::atomic<bool>* stopping = nullptr);
BlockBitmapView LoadBlockBitmapFromZk(
    uint64_t which_copy, ZookeeperClient* zk_client,
    const std::set<std::string>& intern_storage_names);

void RecordBlockGrantExtents(std::map<uint64_t, BlockReturnExtent>& ledger,
                             const std::vector<uint64_t>& sorted_blocks,
                             const BlockGrant& grant);
void ForgetBlockGrantRange(std::map<uint64_t, BlockReturnExtent>& ledger,
                           uint64_t start, uint64_t count);

class LargeBinaryFileAllocatorClient {
 public:
  using FetchBatchFn =
      std::function<std::vector<uint64_t>(uint64_t which_copy)>;

  LargeBinaryFileAllocatorClient(
      uint64_t which_copy, spdk_env::ZookeeperClient* zk_client_,
      const std::vector<std::string>& storage_node_names,
      DistributedEnvClient* env_client);

  // Test-only: skip ZK/cluster metadata. fetch() is invoked without m_ held.
  struct ForTest {};
  LargeBinaryFileAllocatorClient(ForTest, FetchBatchFn fetch,
                                 uint64_t low_watermark = kRefillLowWatermark);
  LargeBinaryFileAllocatorClient(LargeBinaryFileAllocatorClient&&) = default;
  ~LargeBinaryFileAllocatorClient();

  uint64_t AllocatorGeneration() const {
    std::lock_guard<std::mutex> lock(*m_);
    return allocator_generation_;
  }

  uint64_t PoolIncarnation() const {
    std::lock_guard<std::mutex> lock(*m_);
    return pool_incarnation_;
  }

  uint64_t BlockCount() const {
    std::lock_guard<std::mutex> lock(*m_);
    return block_cnt_;
  }

  uint64_t AllocateBlockSync(uint64_t which_copy);

  std::vector<uint64_t> AllocateGroupBlockSync(
      uint64_t which_copy, uint64_t block_cnt,
      uint64_t* out_generation = nullptr);

  leveldb::Status ReportBlockUsed(const std::vector<uint64_t>& blocks,
                                  uint64_t which_copy);

  leveldb::Status ReleaseGcVersionBlocks(uint64_t slot,
                                         uint64_t pool_incarnation,
                                         uint64_t vt_seq,
                                         const std::vector<uint64_t>& blocks,
                                         uint32_t batch_index = 0,
                                         bool is_final_batch = true);

  void RetireCommittedBlocks(std::vector<uint64_t>& blocks,
                             uint64_t generation);
  std::vector<BlockReturnExtent> GetReturnExtents(std::vector<uint64_t> blocks,
                                                  uint64_t generation);
  void QueueReturnExtents(std::vector<BlockReturnExtent> extents);
  void StopReturningBlocks();

  void GetBlockMeta(uint64_t block, std::string** storage_node_name,
                    uint64_t* lba_offset);

  // Re-read /c{which_copy} after AddReplica recreates that slot's large
  // binary files. Drops cached free blocks that belonged to the dead disk.
  void ReloadFromZk(uint64_t which_copy, ZookeeperClient* zk_client);

  void TestingSeedBlocks(std::vector<uint64_t> blocks);
  size_t TestingCachedBlockCount();
  std::vector<uint64_t> TestingCopyCachedBlocks();
  bool TestingMutexUnowned();
  void TestingSetQueryGenerationFn(std::function<uint64_t(uint64_t)> fn);
  void DropLocalFreeBlocks();
  bool VerifyContinuousWithServer(uint64_t which_copy,
                                  uint64_t* out_generation = nullptr);
  void InitializeGeneration(uint64_t which_copy);

 private:
  friend class DistributedEnvClient;
  friend struct BlockAllocatorGenerationTestPeer;
  void SetGenerationLocked(uint64_t generation);

  std::vector<uint64_t> FetchBatch(uint64_t which_copy, uint64_t* generation,
                                   uint64_t* incarnation,
                                   BlockGrant* grant = nullptr);
  void MergeFreeBlocksLocked(const std::vector<uint64_t>& blocks);
  void ReturnWorker(uint64_t slot);
  leveldb::Status SendReturnExtents(
      uint64_t slot, const std::vector<BlockReturnExtent>& extents,
      bool recycle, BlockGrant* grant);
  leveldb::Status SendCommittedRetirement(uint64_t slot, uint64_t generation,
                                          const std::vector<uint64_t>& blocks,
                                          bool recycle, BlockGrant* grant);
  void RefillAndMerge(uint64_t which_copy);
  bool MaybeArmRefillLocked();

  std::unique_ptr<std::mutex> m_;
  std::unique_ptr<std::condition_variable> cv_;
  std::vector<uint64_t> local_free_blocks_;
  uint64_t allocator_generation_ = 1;
  uint64_t pool_incarnation_ = 1;
  std::map<uint64_t, BlockReturnExtent> local_grants_;
  std::vector<BlockReturnExtent> pending_returns_;
  std::map<uint64_t, std::vector<uint64_t>> pending_retirements_;
  bool stop_returns_ = false;
  std::thread return_worker_;
  bool refill_in_flight_ = false;
  bool refill_failed_ = false;
  uint64_t refill_low_watermark_ = kRefillLowWatermark;
  FetchBatchFn fetch_batch_;
  std::function<uint64_t(uint64_t)> query_gen_fn_;
  std::function<leveldb::Status(const std::vector<BlockReturnExtent>&, bool,
                                BlockGrant*)>
      testing_return_;

  DistributedEnvClient* env_client_;

  std::set<std::string> storage_nodes_;
  std::vector<LargeBinaryFileManager::Cluster> all_clusters_;
  uint64_t block_cnt_ = 0;
  bool inited_ = false;
};

class LargeBinaryFileAllocatorServer {
  static const uint64_t kBlockCntPreSegment = kBytesPerGB / kBytesPreDataBlock;

 public:
  class BitMapSegment {
   public:
    BitMapSegment()
        : m(new std::mutex()),
          bitmap(new std::bitset<kBlockCntPreSegment>{0}) {}

    std::unique_ptr<std::bitset<kBlockCntPreSegment>> bitmap;
    std::unique_ptr<std::mutex> m;
    uint64_t block_cnt = 0;
  };

  explicit LargeBinaryFileAllocatorServer(uint64_t block_cnt);
  LargeBinaryFileAllocatorServer() = default;

  std::vector<uint64_t> FindFreeBlocks(uint64_t count) const;
  void ExportAllocatedRle(std::vector<uint64_t>* out_rle) const;
  bool LoadAllocatedRle(const std::vector<uint64_t>& rle);
  void ThreadsafeSetBlocksUsed(const std::vector<uint64_t>& blocks, bool used) {
    std::unique_lock<std::mutex> lock;
    uint64_t last_segment = segment_cnt;

    for (auto block : blocks) {
      const uint64_t which_segment = block / kBlockCntPreSegment;
      auto which_block_in_segment = block % kBlockCntPreSegment;

      if (last_segment != which_segment) {
        if (lock.owns_lock()) lock.unlock();
        lock = std::unique_lock(*segmented_bitmap[which_segment].m);
        last_segment = which_segment;
      }

      segmented_bitmap[which_segment].bitmap->set(which_block_in_segment, used);
    }
  }

  bool BlocksAreUsed(const std::vector<uint64_t>& blocks) const {
    return std::all_of(blocks.begin(), blocks.end(), [&](uint64_t block) {
      return segmented_bitmap[block / kBlockCntPreSegment].bitmap->test(
          block % kBlockCntPreSegment);
    });
  }

  std::vector<BitMapSegment> segmented_bitmap;
  uint64_t block_cnt{};
  uint64_t segment_cnt{};
};

}  // namespace spdk_env
