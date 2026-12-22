// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/table_builder.h"
#include "leveldb/table_builder_async.h"
#include "my_signal.h"
#include "rte_memcpy.h"
#include "table/block_builder.h"
#include "table/filter_block.h"
#include "table/format.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace leveldb {
namespace {
constexpr uint64_t kReuseIndexDmaBytes = 64 * 1024;

bool WriteFailed(my_signal::MySignal& signal) {
  return signal.Failed() ||
         std::ranges::any_of(*signal.GetSubSignalList(),
                             [](const auto& sub) { return WriteFailed(*sub); });
}

char* ReuseIndexDmaBuffer(Env* env) {
  thread_local char* buf = nullptr;
  if (buf == nullptr && env != nullptr) {
    buf = env->AllocateDmaBuffer(kReuseIndexDmaBytes);
  }
  return buf;
}
}  // namespace
void TableBuilderAsyncWithDataBlockPool::
    WriteRawBlockFromDmaBufferToDataBlockPool(
        const Slice& block_contents, CompressionType /*type*/,
        std::vector<BlockHandle>& handle_list,
        std::vector<std::vector<BlockHandle>>& handle_list_in_copy) {
  const size_t copy_node_cnt = copy_slots_.size();
  auto raw_block_size = block_contents.size();

  auto new_block_cnt = raw_block_size / spdk_env::kBytesPreDataBlock;
  if (raw_block_size % spdk_env::kBytesPreDataBlock != 0) {
    new_block_cnt++;
  }

  handle_list.resize(new_block_cnt);
  std::vector<uint64_t> blocks_in_data_block_pool;
  std::vector<std::vector<uint64_t>> copy_blocks_in_data_block_pool(
      copy_node_cnt);
  for (size_t i = 0; i <= copy_node_cnt; ++i) {
    auto& fresh =
        i ? copy_blocks_in_data_block_pool[i - 1] : blocks_in_data_block_pool;
    const int slot = i ? copy_slots_[i - 1] : primary_slot_;
    try {
      env->AllocateDataBlock(new_block_cnt, fresh, slot);
    } catch (const std::runtime_error& error) {
      rep_->status = Status::IOError("allocate SST data blocks", error.what());
      return;
    }
    if (!flush_allocations_.empty()) {
      auto& blocks = flush_allocations_[i].blocks;
      blocks.insert(blocks.end(), fresh.begin(), fresh.end());
    }
    if (fresh.size() != new_block_cnt) {
      rep_->status = Status::IOError("incomplete SST data block allocation");
      return;
    }
  }

  handle_list_in_copy.resize(copy_node_cnt);
  for (auto& handle_list_in_copy : handle_list_in_copy) {
    handle_list_in_copy.resize(new_block_cnt);
  }

  std::vector<uint64_t> size_list;
  size_list.reserve(new_block_cnt);
  auto total_size = raw_block_size;
  int which_handle = 0;
  while (total_size > 0) {
    size_list.push_back(std::min(total_size, spdk_env::kBytesPreDataBlock));
    if (total_size < spdk_env::kBytesPreDataBlock) {
      total_size = 0;
    } else {
      total_size -= spdk_env::kBytesPreDataBlock;
    }
    handle_list[which_handle].set_size(size_list.back());
    handle_list[which_handle].set_offset(
        blocks_in_data_block_pool[which_handle]);

    for (int j = 0; j < copy_node_cnt; ++j) {
      handle_list_in_copy[j][which_handle].set_size(size_list.back());
      handle_list_in_copy[j][which_handle].set_offset(
          copy_blocks_in_data_block_pool[j][which_handle]);
    }

    which_handle++;
  }

  env->WriteToDataBlockFromDmaBufferAsync(
      blocks_in_data_block_pool, block_contents.data(), size_list,
      signal_for_data_block_write->RegisterSubSignal(), primary_slot_);

  for (int j = 0; j < copy_node_cnt; ++j) {
    env->WriteToDataBlockFromDmaBufferAsync(
        copy_blocks_in_data_block_pool[j], block_contents.data(), size_list,
        signal_for_data_block_write->RegisterSubSignal(), copy_slots_[j]);
  }

  signal_for_data_block_write->RegisterWaitFn(
      [](void* arg) { spdk_dma_free(arg); }, (void*)block_contents.data());
}

void TableBuilderAsyncWithDataBlockPool::WriteBlockToTmpDmaBuffer(
    BlockBuilder* block, BlockHandle* handle, char* dma_buffer,
    uint64_t& dma_buffer_used,
    std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
    std::vector<BlockHandle>* copy_handle_list,
    std::vector<char*>* copy_nodes_dma_buffer_list,
    std::vector<uint64_t>& copy_nodes_dma_buffer_list_used) {
  Rep* r = rep_;
  Slice raw = block->Finish();

  std::vector<Slice> copy_block_contents;
  if (copy_blocks != nullptr) {
    copy_block_contents.reserve(copy_blocks->size());
    for (auto& copy_block : *copy_blocks) {
      copy_block_contents.emplace_back(copy_block->Finish());
    }
  }

  Slice block_contents;
  CompressionType type = r->options.compression;
  assert(type == kNoCompression);
  block_contents = raw;

  WriteRawBlockToTmpDmaBuffer(block_contents, type, handle, dma_buffer,
                              dma_buffer_used, copy_block_contents,
                              copy_handle_list, copy_nodes_dma_buffer_list,
                              copy_nodes_dma_buffer_list_used);
  block->Reset();
}

void TableBuilderAsyncWithDataBlockPool::WriteBlockToFile(
    BlockBuilder* block, BlockHandle* handle,
    std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
    std::vector<BlockHandle>* copy_handle_list) {
  // File format contains a sequence of blocks where each block has:
  //    block_data: uint8[n]
  //    type: uint8
  //    crc: uint32
  assert(ok());
  Rep* r = rep_;
  Slice raw = block->Finish();

  std::vector<Slice> copy_block_contents;
  if (copy_blocks != nullptr) {
    copy_block_contents.reserve(copy_blocks->size());
    for (auto& copy_block : *copy_blocks) {
      copy_block_contents.emplace_back(copy_block->Finish());
    }
  }

  Slice block_contents;
  CompressionType type = r->options.compression;
  // TODO(postrelease): Support more compression options: zlib?
  switch (type) {
    case kNoCompression:
      block_contents = raw;
      break;

    case kSnappyCompression: {
      std::string* compressed = &r->compressed_output;
      if (port::Snappy_Compress(raw.data(), raw.size(), compressed) &&
          compressed->size() < raw.size() - (raw.size() / 8u)) {
        block_contents = *compressed;
      } else {
        // Snappy not supported, or compressed less than 12.5%, so just
        // store uncompressed form
        block_contents = raw;
        type = kNoCompression;
      }
      break;
    }

    case kZstdCompression: {
      std::string* compressed = &r->compressed_output;
      if (port::Zstd_Compress(r->options.zstd_compression_level, raw.data(),
                              raw.size(), compressed) &&
          compressed->size() < raw.size() - (raw.size() / 8u)) {
        block_contents = *compressed;
      } else {
        // Zstd not supported, or compressed less than 12.5%, so just
        // store uncompressed form
        block_contents = raw;
        type = kNoCompression;
      }
      break;
    }
  }
  WriteRawBlock(block_contents, type, handle, copy_block_contents,
                copy_handle_list);
  r->compressed_output.clear();
  block->Reset();
}

void TableBuilderAsyncWithDataBlockPool::
    WriteDataBlockFromDmaBufferToDataBlockPoolAndMoveOwnershipOfDmaBuffer(
        BlockBuilder* block, std::vector<BlockHandle>& handle_list,
        std::vector<std::vector<BlockHandle>>& handle_list_in_copy) {
  // File format contains a sequence of blocks where each block has:
  //    block_data: uint8[n]
  //    type: uint8
  //    crc: uint32
  assert(ok());
  Rep* r = rep_;
  Slice raw = block->Finish();

  Slice block_contents;
  CompressionType type = r->options.compression;
  assert(type == kNoCompression);
  block_contents = raw;

  WriteRawBlockFromDmaBufferToDataBlockPool(block_contents, type, handle_list,
                                            handle_list_in_copy);

  r->compressed_output.clear();

  auto* buffer = block->ReleaseDmaBufferOwnership();
  if (!ok() && buffer) spdk_dma_free(buffer);
  block->Reset();
}

void TableBuilderAsyncWithDataBlockPool::Flush() {
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok()) return;
  if (r->data_block->empty()) {
    return;
  }
  assert(!r->pending_index_entry);

  // bool have_data_block = false;

  // have_data_block = true;
  WriteDataBlockFromDmaBufferToDataBlockPoolAndMoveOwnershipOfDmaBuffer(
      r->data_block.get(), r->pending_handle_list,
      r->pending_handle_list_in_copy);

  // WriteBlock(&r->data_block, &r->pending_handle);
  if (ok() /* && have_data_block*/) {
    r->pending_index_entry = true;
    // r->status = r->file->Flush();
  }
}

void TableBuilderAsyncWithDataBlockPool::AddDataBlock(
    const std::vector<uint64_t>& offset, const std::vector<uint64_t>& size,
    const std::string& min_internal_key, const std::string& max_internal_key) {
  Rep* r = rep_;
  if (!ok()) {
    return;
  }
  if (offset.size() != size.size()) {
    r->status = Status::Corruption("AddDataBlock offset/size mismatch");
    return;
  }
  data_block_cnt++;
  std::string handle_encoding;

  PutVarint32(&handle_encoding, offset.size());
  for (int i = 0; i < offset.size(); ++i) {
    PutVarint64(&handle_encoding, offset[i]);
    PutVarint32(&handle_encoding, size[i]);
  }
  PutLengthPrefixedSlice(&handle_encoding, min_internal_key);
  r->index_block->Add(max_internal_key, Slice(handle_encoding));
}

void TableBuilderAsyncWithDataBlockPool::Add(const Slice& key,
                                             const Slice& value) {
  const size_t copy_node_cnt = copy_slots_.size();
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok()) return;
  if (r->num_entries > 0) {
    assert(r->options.comparator->Compare(key, Slice(r->last_key)) > 0);
  }

  if (r->pending_index_entry) {
    assert(r->data_block->empty());
    // r->options.comparator->FindShortestSeparator(&r->last_key, key);
    std::string handle_encoding;

    PutVarint32(&handle_encoding, r->pending_handle_list.size());

#ifdef GET_FLUSH_DATA_SIZE
    four_kb_datablock_cnt += r->pending_handle_list.size();
#endif

    for (auto& handle : r->pending_handle_list) {
      PutVarint64(&handle_encoding, handle.offset());
      PutVarint32(&handle_encoding, handle.size());
    }
    PutLengthPrefixedSlice(&handle_encoding, r->last_data_block_min_key);

    r->index_block->Add(r->last_key, Slice(handle_encoding));

    if (r->index_block_in_copys.empty()) {
      r->index_block_in_copys.reserve(copy_node_cnt);
      for (int i = 0; i < copy_node_cnt; ++i) {
        r->index_block_in_copys.emplace_back(
            new BlockBuilder(&r->index_block_options));
      }
    }

    for (int i = 0; i < r->pending_handle_list_in_copy.size(); ++i) {
      std::string handle_encoding;
      PutVarint32(&handle_encoding, r->pending_handle_list_in_copy[i].size());
      for (auto& handle : r->pending_handle_list_in_copy[i]) {
        PutVarint64(&handle_encoding, handle.offset());
        PutVarint32(&handle_encoding, handle.size());
      }
      PutLengthPrefixedSlice(&handle_encoding, r->last_data_block_min_key);
      r->index_block_in_copys[i]->Add(r->last_key, Slice(handle_encoding));
    }

    r->pending_index_entry = false;
  }

  if (r->filter_block != nullptr) {
    r->filter_block->AddKey(key);
  }

  {
    r->num_entries++;

    r->last_key.assign(key.data(), key.size());
    if (r->data_block->empty()) {
      r->last_data_block_min_key.assign(key.data(), key.size());
    }
    r->data_block->Add(key, value);
  }

  const size_t estimated_block_size = r->data_block->CurrentSizeEstimate();

  auto delta = estimated_block_size - before_data_block_size;

  if (estimated_block_size + delta >= r->options.block_size) {
    before_data_block_size = 0;
    Flush();
  } else {
    before_data_block_size = estimated_block_size;
  }
}

Status TableBuilderAsyncWithDataBlockPool::Finish(bool wait) {
  const size_t copy_node_cnt = copy_slots_.size();
  Rep* r = rep_;
  Flush();
  assert(!r->closed);
  r->closed = true;
  if (!ok()) {
    if (wait) WaitFinish();
    return r->status;
  }

  BlockHandle filter_block_handle, metaindex_block_handle, index_block_handle;

  // Write filter block
  if (ok() && r->filter_block != nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr("not support filter");
    exit(-1);  // NOLINT
  }

  bool have_copy_files = r->copy_files != nullptr && !r->copy_files->empty();
  char* dma_buffer = ReuseIndexDmaBuffer(env);
  const uint64_t dma_cap = dma_buffer != nullptr ? kReuseIndexDmaBytes : 0;
  bool dma_owned = false;
  if (dma_buffer == nullptr) {
    dma_buffer = env->AllocateDmaBuffer(config::kTableBuilderDmaBufferSize);
    dma_owned = true;
  }
  if (!dma_owned && dma_buffer != nullptr && r->index_block != nullptr &&
      static_cast<uint64_t>(r->index_block->CurrentSizeEstimate()) + 4096 >
          dma_cap) {
    dma_buffer = env->AllocateDmaBuffer(config::kTableBuilderDmaBufferSize);
    dma_owned = true;
  }
  uint64_t dma_buffer_used = 0;
  std::vector<char*> dma_buffer_for_copy_files{};
  std::vector<uint64_t> dma_buffer_for_copy_files_used{};
  if (have_copy_files) {
    dma_buffer_for_copy_files.reserve(r->copy_files->size());
    dma_buffer_for_copy_files_used.reserve(r->copy_files->size());
    for (int i = 0; i < r->copy_files->size(); ++i) {
      dma_buffer_for_copy_files.push_back(
          env->AllocateDmaBuffer(config::kTableBuilderDmaBufferSize));
      dma_buffer_for_copy_files_used.push_back(0);
    }
  }

  std::vector<BlockHandle> copy_metaindex_block_handle_list;
  // Write metaindex block
  if (ok()) {
    BlockBuilder meta_index_block(&r->options);
    if (r->filter_block != nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr("not support filter");
      exit(-1);  // NOLINT
      // Add mapping from "filter.Name" to location of filter data
      // std::string key = "filter.";
      // key.append(r->options.filter_policy->Name());
      // std::string handle_encoding;
      // filter_block_handle.EncodeTo(&handle_encoding);
      // meta_index_block.Add(key, handle_encoding);
    }

    // WriteBlockToFile(&meta_index_block, &metaindex_block_handle, nullptr,
    //  &copy_metaindex_block_handle_list);
    WriteBlockToTmpDmaBuffer(
        &meta_index_block, &metaindex_block_handle, dma_buffer, dma_buffer_used,
        nullptr, &copy_metaindex_block_handle_list, &dma_buffer_for_copy_files,
        dma_buffer_for_copy_files_used);
  }

  std::vector<BlockHandle> copy_index_block_handle_list;
  // Write index block
  if (ok()) {
    if (r->pending_index_entry) {
      std::string handle_encoding;

      PutVarint32(&handle_encoding, r->pending_handle_list.size());

#ifdef GET_FLUSH_DATA_SIZE
      four_kb_datablock_cnt += r->pending_handle_list.size();
#endif

      for (auto& handle : r->pending_handle_list) {
        PutVarint64(&handle_encoding, handle.offset());
        PutVarint32(&handle_encoding, handle.size());
      }
      PutLengthPrefixedSlice(&handle_encoding, r->last_data_block_min_key);
      r->index_block->Add(r->last_key, Slice(handle_encoding));
      r->pending_index_entry = false;

      if (r->index_block_in_copys.empty()) {
        r->index_block_in_copys.reserve(copy_node_cnt);
        for (int i = 0; i < copy_node_cnt; ++i) {
          r->index_block_in_copys.emplace_back(
              new BlockBuilder(&r->index_block_options));
        }
      }
      for (int i = 0; i < r->pending_handle_list_in_copy.size(); ++i) {
        std::string handle_encoding;
        PutVarint32(&handle_encoding, r->pending_handle_list_in_copy[i].size());
        for (auto& handle : r->pending_handle_list_in_copy[i]) {
          PutVarint64(&handle_encoding, handle.offset());
          PutVarint32(&handle_encoding, handle.size());
        }
        PutLengthPrefixedSlice(&handle_encoding, r->last_data_block_min_key);
        r->index_block_in_copys[i]->Add(r->last_key, Slice(handle_encoding));
      }
    }
    // WriteBlockToFile(r->index_block.get(), &index_block_handle,
    //  &r->index_block_in_copys, &copy_index_block_handle_list);
    WriteBlockToTmpDmaBuffer(
        r->index_block.get(), &index_block_handle, dma_buffer, dma_buffer_used,
        &r->index_block_in_copys, &copy_index_block_handle_list,
        &dma_buffer_for_copy_files, dma_buffer_for_copy_files_used);
  }

  my_signal::MySignal finish_sg;
  finish_sg.Notify();

  struct Arg {
    Env* env;
    char* owned_dma = nullptr;
    std::vector<char*>* dma_buffer_for_copy_files;
  };
  finish_sg.RegisterWaitFn(
      [](void* arg) {
        auto* args = reinterpret_cast<Arg*>(arg);
        if (args->owned_dma != nullptr) {
          args->env->FreeDmaBuffer(args->owned_dma);
        }
        for (auto* dma_buffer : *(args->dma_buffer_for_copy_files)) {
          args->env->FreeDmaBuffer(dma_buffer);
        }
        delete args;
      },
      new Arg{env, dma_owned ? dma_buffer : nullptr,
              &dma_buffer_for_copy_files});

  // Write footer
  if (ok()) {
    Footer footer;
    footer.set_metaindex_handle(metaindex_block_handle);
    footer.set_index_handle(index_block_handle);
    std::string footer_encoding;
    footer.EncodeTo(&footer_encoding);

    rte_memcpy(dma_buffer + dma_buffer_used, footer_encoding.data(),
               footer_encoding.size());
    dma_buffer_used += footer_encoding.size();

    r->status = r->file->AppendFromDmaBufferAsync(
        {dma_buffer, dma_buffer_used}, finish_sg.RegisterSubSignal());

    if (r->status.ok() && r->copy_files != nullptr) {
      int i = 0;
      for (auto& copy_file : *(r->copy_files)) {
        Footer footer_c;
        footer_c.set_metaindex_handle(copy_metaindex_block_handle_list[i]);
        footer_c.set_index_handle(copy_index_block_handle_list[i]);
        std::string footer_c_encoding;
        footer_c.EncodeTo(&footer_c_encoding);
        rte_memcpy(
            dma_buffer_for_copy_files[i] + dma_buffer_for_copy_files_used[i],
            footer_c_encoding.data(), footer_c_encoding.size());
        dma_buffer_for_copy_files_used[i] += footer_c_encoding.size();

        r->status = copy_file->AppendFromDmaBufferAsync(
            {dma_buffer_for_copy_files[i], dma_buffer_for_copy_files_used[i]},
            finish_sg.RegisterSubSignal());
        if (!r->status.ok()) break;
        i++;
      }
    }

    if (r->status.ok()) {
      r->offset = dma_buffer_used;
    }
  }

  if (wait) {
    signal_for_data_block_write->Wait();
  }

  finish_sg.Wait();

  if (r->status.ok() && (WriteFailed(finish_sg) ||
                         (wait && WriteFailed(*signal_for_data_block_write)))) {
    r->status = Status::IOError("SST write failed");
  }

  return r->status;
}

Status TableBuilderAsyncWithDataBlockPool::RollbackFlush(int slot,
                                                         Status removed) {
  if (!removed.ok() && !removed.IsNotFound()) return removed;
  for (auto& allocation : flush_allocations_) {
    if (allocation.slot != slot || allocation.blocks.empty()) continue;
    const auto count = allocation.blocks.size();
    auto extents = env->GetBlockReturnExtents(
        std::exchange(allocation.blocks, {}), slot, allocation.generation);
    uint64_t granted = 0;
    for (const auto& extent : extents) granted += extent.count;
    if (granted != count ||
        env->GetAllocatorGeneration(slot) != allocation.generation)
      return Status::Aborted("flush allocation grant changed",
                             std::to_string(slot));
    env->ReturnDataBlockExtents(std::move(extents), slot);
  }
  return Status::OK();
}

TableBuilderAsyncWithDataBlockPool::TableBuilderAsyncWithDataBlockPool(
    const Options& options, WritableFile* file,
    std::vector<std::unique_ptr<WritableFile>>* copy_files)
    : signal_for_data_block_write(new my_signal::MySignal{}) {
  rep_ = new TableBuilder::Rep(options, file, copy_files, true);
  env = options.spdk_env;
  if (auto* blob = file->GetBlobMeta()) primary_slot_ = blob->GetWhichCopy();
  if (copy_files != nullptr) {
    copy_slots_.reserve(copy_files->size());
    if (primary_slot_ >= 0) {
      flush_allocations_.reserve(1 + copy_files->size());
      flush_allocations_.push_back(
          {primary_slot_, env->GetAllocatorGeneration(primary_slot_), {}});
    }
    for (const auto& copy : *copy_files) {
      const int slot = copy->GetBlobMeta()->GetWhichCopy();
      copy_slots_.push_back(slot);
      if (!flush_allocations_.empty())
        flush_allocations_.push_back(
            {slot, env->GetAllocatorGeneration(slot), {}});
    }
  }
  //
  signal_for_data_block_write->Notify();
}

}  // namespace leveldb
