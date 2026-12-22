#pragma once

#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "leveldb/table_builder.h"
#include "my_signal.h"
#include <cstdint>
#include <memory>
#include <vector>

namespace leveldb {

class TableBuilderAsyncWithDataBlockPool : public TableBuilder {
 public:
  TableBuilderAsyncWithDataBlockPool(
      const Options& options, WritableFile* file,
      std::vector<std::unique_ptr<WritableFile>>* copy_files = nullptr);
  ~TableBuilderAsyncWithDataBlockPool() override = default;
  void Add(const Slice& key, const Slice& value) override;
  void Flush() override;
  void WriteBlockToFile(BlockBuilder* block, BlockHandle* handle,
                        std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
                        std::vector<BlockHandle>* copy_handle_list) override;

  void WriteBlockToTmpDmaBuffer(
      BlockBuilder* block, BlockHandle* handle, char* dma_buffer,
      uint64_t& dma_buffer_used,
      std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
      std::vector<BlockHandle>* copy_handle_list,
      std::vector<char*>* copy_nodes_dma_buffer_list,
      std::vector<uint64_t>& copy_nodes_dma_buffer_list_used) override;

  void AddDataBlock(const std::vector<uint64_t>& offset,
                    const std::vector<uint64_t>& size,
                    const std::string& min_internal_key,
                    const std::string& max_internal_key) override;

  void WriteDataBlockFromDmaBufferToDataBlockPoolAndMoveOwnershipOfDmaBuffer(
      BlockBuilder* block, std::vector<BlockHandle>& handle_list,
      std::vector<std::vector<BlockHandle>>& pending_handle_list_in_copy);
  void WriteRawBlockFromDmaBufferToDataBlockPool(
      const Slice& block_contents, CompressionType type,
      std::vector<BlockHandle>& handle_list,
      std::vector<std::vector<BlockHandle>>& handle_list_in_copy);

  int DataBlockCnt() override { return data_block_cnt; }
  Status Finish(bool wait) override;
  Status RollbackFlush(int slot, Status removed);
  inline void WaitFinish() override { signal_for_data_block_write->Wait(); }

  std::unique_ptr<my_signal::MySignal> signal_for_data_block_write;
  int data_block_cnt = 0;

  uint64_t before_data_block_size = 0;

#ifdef GET_FLUSH_DATA_SIZE
  uint64_t four_kb_datablock_cnt = 0;
#endif

 private:
  struct FlushAllocation {
    int slot;
    uint64_t generation;
    std::vector<uint64_t> blocks;
  };
  std::vector<FlushAllocation> flush_allocations_;
  int primary_slot_ = -1;
  std::vector<int> copy_slots_;
};

}  // namespace leveldb
