#pragma once

#include "distributed_env_util/zookeeper_client.h"
#include "xzxz.pb.h"

namespace spdk_env {

struct BlockAllocZkBackend {
  using Status = leveldb::Status;
  virtual ~BlockAllocZkBackend() = default;
  virtual Status EnsureParentPaths(const std::vector<std::string>& paths) = 0;
  virtual Status GetNodeDataWithStat(const std::string&, std::string*,
                                     int32_t*) = 0;
  virtual Status GetChildren(const std::string&, std::vector<std::string>*) = 0;
  virtual Status CreateNodeWithStat(const std::string&, const std::string&,
                                    int32_t*) = 0;
  virtual Status SetNodeDataWithVersion(const std::string&, const std::string&,
                                        int, int32_t*) = 0;
  virtual Status MultiSync(const std::vector<ZkMultiOp>&) = 0;
  virtual Status FencedMultiSyncWithVersion(const std::string&, int,
                                            std::vector<ZkMultiOp>) = 0;
};

class RealBlockAllocZkBackend final : public BlockAllocZkBackend {
 public:
  explicit RealBlockAllocZkBackend(ZookeeperClient* client) : client_(client) {}
  Status EnsureParentPaths(const std::vector<std::string>& paths) override;
  Status GetNodeDataWithStat(const std::string&, std::string*,
                             int32_t*) override;
  Status GetChildren(const std::string&, std::vector<std::string>*) override;
  Status CreateNodeWithStat(const std::string&, const std::string&,
                            int32_t*) override;
  Status SetNodeDataWithVersion(const std::string&, const std::string&, int,
                                int32_t*) override;
  Status MultiSync(const std::vector<ZkMultiOp>&) override;
  Status FencedMultiSyncWithVersion(const std::string&, int,
                                    std::vector<ZkMultiOp>) override;

 private:
  ZookeeperClient* client_;
};

leveldb::Status AcquireOwnerEpoch(BlockAllocZkBackend& backend,
                                  const std::string& payload, uint64_t* epoch,
                                  int32_t* version);

class BlockAllocStore {
 public:
  using Status = leveldb::Status;
  static constexpr size_t kMaxChunkBytes = 192 * 1024;
  size_t wal_count_threshold = 256;
  size_t wal_bytes_threshold = 8 * 1024 * 1024;

  explicit BlockAllocStore(std::shared_ptr<BlockAllocZkBackend> backend)
      : zk(std::move(backend)) {}
  std::shared_ptr<BlockAllocZkBackend> zk;
  Status PersistSlotMeta(uint64_t slot, const BlockAllocMetaPb& meta,
                         int version);
  Status AppendWal(uint64_t slot, const BlockAllocMetaPb& meta,
                   const std::string& record, int version);
  Status WriteCheckpoint(uint64_t slot, uint64_t inc, uint64_t seq,
                         const std::string& snapshot, int version);
  Status LoadSlotState(uint64_t slot, BlockAllocMetaPb* meta,
                       std::string* snapshot,
                       std::vector<std::string>* records);

 private:
  Status Stage(const std::string& prefix, uint64_t seq,
               const std::string& bytes, bool checkpoint, int version,
               std::string* header);
  Status Read(const std::string& prefix, const BlockAllocManifestPb& manifest,
              std::string* bytes);
  Status Put(const std::string& path, const std::string& data, int version);
};

}  // namespace spdk_env
