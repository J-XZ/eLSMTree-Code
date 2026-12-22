// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "leveldb/table.h"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <gsl/gsl>
#include <memory>
#include <vector>

#include "leveldb/cache.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "leveldb/table_builder.h"
#include "leveldb/table_builder_async.h"
#include "distributed_env_util/const_value.h"
#include "port/port.h"
#include "spdk/env.h"
#include "thread_safe_printx.h"
#include "table/block.h"
#include "table/filter_block.h"
#include "table/format.h"
#include "table/two_level_iterator.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace leveldb {

struct Table::Rep {
  ~Rep() {
    delete filter;
    delete[] filter_data;
    delete index_block;
  }

  Options options;
  Status status;
  RandomAccessFile* file;
  int storage_slot;
  uint64_t cache_id;
  FilterBlockReader* filter;
  const char* filter_data;

  BlockHandle metaindex_handle;  // Handle to metaindex_block: saved from footer
  Block* index_block;
};

namespace {

constexpr uint64_t kSingleReadOpenMaxBytes = 256 * 1024;

Status ReadIndexFromBuffer(const Slice& input, const BlockHandle& handle,
                           bool verify_checksums, BlockContents* result) {
  if (handle.offset() > input.size() ||
      input.size() - handle.offset() < kBlockTrailerSize ||
      handle.size() > input.size() - handle.offset() - kBlockTrailerSize) {
    return Status::Corruption("index block outside sstable");
  }
  const char* data = input.data() + handle.offset();
  const size_t size = handle.size();
  if (verify_checksums && crc32c::Unmask(DecodeFixed32(data + size + 1)) !=
                              crc32c::Value(data, size + 1)) {
    return Status::Corruption("block checksum mismatch");
  }

  size_t length = size;
  std::unique_ptr<char[]> buffer;
  switch (data[size]) {
    case kNoCompression:
      buffer.reset(new char[length]);
      std::memcpy(buffer.get(), data, length);
      break;
    case kSnappyCompression:
      if (!port::Snappy_GetUncompressedLength(data, size, &length)) {
        return Status::Corruption("corrupted snappy compressed block length");
      }
      buffer.reset(new char[length]);
      if (!port::Snappy_Uncompress(data, size, buffer.get())) {
        return Status::Corruption("corrupted snappy compressed block contents");
      }
      break;
    case kZstdCompression:
      if (!port::Zstd_GetUncompressedLength(data, size, &length)) {
        return Status::Corruption("corrupted zstd compressed block length");
      }
      buffer.reset(new char[length]);
      if (!port::Zstd_Uncompress(data, size, buffer.get())) {
        return Status::Corruption("corrupted zstd compressed block contents");
      }
      break;
    default:
      return Status::Corruption("bad block type");
  }
  *result = {Slice(buffer.release(), length), true, true};
  return Status::OK();
}

}  // namespace

Status Table::Open(const Options& options, RandomAccessFile* file,
                   uint64_t size, Table** table) {
  *table = nullptr;
  if (size < Footer::kEncodedLength) {
    std::string err_msg = "file is too short to be an sstable";
    err_msg += " size: " + std::to_string(size);
    return Status::Corruption(err_msg);
  }

  const bool read_whole = size <= kSingleReadOpenMaxBytes;
  const uint64_t footer_offset = size - Footer::kEncodedLength;
  Footer footer;
  BlockContents index_block_contents;
  {
    char* dma_buffer = nullptr;
    auto release_dma = gsl::finally([&] {
      if (dma_buffer != nullptr) options.spdk_env->FreeDmaBuffer(dma_buffer);
    });
    Slice input;
    const size_t read_size = read_whole ? size : Footer::kEncodedLength;
    Status s = file->ReadToRdmaBuffer(read_whole ? 0 : footer_offset, read_size,
                                      &input, &dma_buffer);
    if (!s.ok()) return s;
    if (read_whole && input.size() != size) {
      return Status::Corruption("truncated sstable read");
    }
    Slice footer_input =
        read_whole ? Slice(input.data() + footer_offset, Footer::kEncodedLength)
                   : input;
    s = footer.DecodeFrom(&footer_input);
    if (!s.ok()) return s;
    if (read_whole) {
      s = ReadIndexFromBuffer(input, footer.index_handle(),
                              options.paranoid_checks, &index_block_contents);
      if (!s.ok()) return s;
    }
  }
  if (!read_whole) {
    ReadOptions opt;
    opt.verify_checksums = options.paranoid_checks;
    Status s =
        ReadBlock(file, opt, footer.index_handle(), &index_block_contents);
    if (!s.ok()) return s;
  }

  Rep* rep = new Table::Rep;
  rep->options = options;
  rep->file = file;
  rep->storage_slot = file->GetWhichCopy();
  rep->metaindex_handle = footer.metaindex_handle();
  rep->index_block = new Block(index_block_contents);
  rep->cache_id =
      (options.block_cache != nullptr ? options.block_cache->NewId() : 0);
  rep->filter_data = nullptr;
  rep->filter = nullptr;
  *table = new Table(rep);
  (*table)->ReadMeta(footer);
  return Status::OK();
}

void Table::ReadMeta(const Footer& footer) {
  if (rep_->options.filter_policy == nullptr) {
    return;  // Do not need any metadata
  }

  // TODO(sanjay): Skip this if footer.metaindex_handle() size indicates
  // it is an empty block.
  ReadOptions opt;
  if (rep_->options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  BlockContents contents;
  if (!ReadBlock(rep_->file, opt, footer.metaindex_handle(), &contents).ok()) {
    // Do not propagate errors since meta info is not needed for operation
    return;
  }
  Block* meta = new Block(contents);

  Iterator* iter = meta->NewIterator(BytewiseComparator());
  std::string key = "filter.";
  key.append(rep_->options.filter_policy->Name());
  iter->Seek(key);
  if (iter->Valid() && iter->key() == Slice(key)) {
    ReadFilter(iter->value());
  }
  delete iter;
  delete meta;
}

void Table::ReadFilter(const Slice& filter_handle_value) {
  Slice v = filter_handle_value;
  BlockHandle filter_handle;
  if (!filter_handle.DecodeFrom(&v).ok()) {
    return;
  }

  // We might want to unify with ReadBlock() if we start
  // requiring checksum verification in Table::Open.
  ReadOptions opt;
  if (rep_->options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  BlockContents block;
  if (!ReadBlock(rep_->file, opt, filter_handle, &block).ok()) {
    return;
  }
  if (block.heap_allocated) {
    rep_->filter_data = block.data.data();  // Will need to delete later
  }
  rep_->filter = new FilterBlockReader(rep_->options.filter_policy, block.data);
}

Table::~Table() { delete rep_; }

static void DeleteBlock(void* arg, void* ignored) {
  delete reinterpret_cast<Block*>(arg);
}

static void DeleteBlockAndFreeDmaBuffer(void* arg, void* ignored) {
  auto* block = reinterpret_cast<Block*>(arg);
  const char* dma_buffer = block->data_;
  spdk_dma_free((void*)dma_buffer);
  delete block;
}

static void DeleteCachedBlock(const Slice& key, void* value) {
  Block* block = reinterpret_cast<Block*>(value);
  delete block;
}

static void DeleteCachedBlockAndFreeDmaBuffer(const Slice& key, void* value) {
  Block* block = reinterpret_cast<Block*>(value);
  const char* dma_buffer = block->data_;
  spdk_dma_free((void*)dma_buffer);
  delete block;
}

static void ReleaseBlock(void* arg, void* h) {
  Cache* cache = reinterpret_cast<Cache*>(arg);
  Cache::Handle* handle = reinterpret_cast<Cache::Handle*>(h);
  cache->Release(handle);
}

// Convert an index iterator value (i.e., an encoded BlockHandle)
// into an iterator over the contents of the corresponding block.
Iterator* Table::BlockReader(void* arg, const ReadOptions& options,
                             const Slice& index_value) {
  auto* table = reinterpret_cast<Table*>(arg);
  Cache* block_cache = table->rep_->options.block_cache;
  Block* block = nullptr;
  Cache::Handle* cache_handle = nullptr;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.

  if (s.ok()) {
    BlockContents contents;
    if (block_cache != nullptr) {
      char cache_key_buffer[16];
      EncodeFixed64(cache_key_buffer, table->rep_->cache_id);
      EncodeFixed64(cache_key_buffer + 8, handle.offset());
      Slice key(cache_key_buffer, sizeof(cache_key_buffer));
      cache_handle = block_cache->Lookup(key);
      if (cache_handle != nullptr) {
        block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
      } else {
        s = ReadBlock(table->rep_->file, options, handle, &contents);
        if (s.ok()) {
          block = new Block(contents);
          if (contents.cachable && options.fill_cache) {
            cache_handle = block_cache->Insert(key, block, block->size(),
                                               &DeleteCachedBlock);
          }
        }
      }
    } else {
      s = ReadBlock(table->rep_->file, options, handle, &contents);
      if (s.ok()) {
        block = new Block(contents);
      }
    }
  }

  Iterator* iter;
  if (block != nullptr) {
    iter = block->NewIterator(table->rep_->options.comparator);
    if (cache_handle == nullptr) {
      iter->RegisterCleanup(&DeleteBlock, block, nullptr);
    } else {
      iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
    }
  } else {
    iter = NewErrorIterator(s);
  }
  return iter;
}

struct BlockReaderFromDataBlockPoolArg {
  Table* table;
  Env* env;
};

// #define GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME

Iterator* Table::BlockReaderFromDataBlockPool(void* arg,
                                              const ReadOptions& options,
                                              const Slice& index_value) {
  Status s;

#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

  auto* args = reinterpret_cast<BlockReaderFromDataBlockPoolArg*>(arg);
  auto* env = args->env;

  auto* table = args->table;
  Cache* block_cache = table->rep_->options.block_cache;
  Block* block = nullptr;
  Cache::Handle* cache_handle = nullptr;

  Slice input = index_value;

  std::vector<BlockHandle> handle_list;
  uint32_t block_cnt = 0;
  GetVarint32(&input, &block_cnt);
  handle_list.resize(block_cnt);
  for (uint32_t i = 0; i < block_cnt; i++) {
    uint64_t offset = 0;
    uint32_t size = 0;
    GetVarint64(&input, &offset);
    GetVarint32(&input, &size);
    handle_list[i].set_offset(offset);
    handle_list[i].set_size(size);
  }

  BlockContents contents;

  if (block_cache != nullptr) {
    {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
      thread_safe_print::ThreadSafePrintLine("block_cache is not nullptr");
#endif
    }
    char cache_key_buffer[16];
    EncodeFixed64(cache_key_buffer, table->rep_->cache_id);
    EncodeFixed64(cache_key_buffer + 8, handle_list[0].offset());
    Slice key(cache_key_buffer, sizeof(cache_key_buffer));
    cache_handle = block_cache->Lookup(key);

    if (cache_handle != nullptr) {
      block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
    } else {
      s = AllocateDmaBufferAndReadBlockFromDataBlockPool(
          handle_list, &contents, env, table->rep_->storage_slot);
      if (s.ok()) {
        block = new Block(contents);
        if (contents.cachable && options.fill_cache) {
          cache_handle = block_cache->Insert(
              key, block, block->size(), &DeleteCachedBlockAndFreeDmaBuffer);
        }
      }
    }
  } else {
    {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          end_time - start_time);
      thread_safe_print::ThreadSafePrintLine("i31: ", duration.count());
      start_time = std::chrono::high_resolution_clock::now();
#endif
    }

    s = AllocateDmaBufferAndReadBlockFromDataBlockPool(
        handle_list, &contents, env, table->rep_->storage_slot);

    {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          end_time - start_time);
      thread_safe_print::ThreadSafePrintLine("i32: ", duration.count());
      start_time = std::chrono::high_resolution_clock::now();
#endif
    }
    if (s.ok()) {
      block = new Block(contents);
      {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine("i33: ", duration.count());
        start_time = std::chrono::high_resolution_clock::now();
#endif
      }
    }
  }

  Iterator* iter;
  if (block != nullptr) {
    iter = block->NewIterator(table->rep_->options.comparator);

    if (cache_handle == nullptr) {
      iter->RegisterCleanup(&DeleteBlockAndFreeDmaBuffer, block, nullptr);
      {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine("i34: ", duration.count());
        start_time = std::chrono::high_resolution_clock::now();
#endif
      }
    } else {
      iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
      {
#ifdef GET_BLOCK_READER_FROM_DATA_BLOCK_POOL_TIME
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine("i35: ", duration.count());
        start_time = std::chrono::high_resolution_clock::now();
#endif
      }
    }
  } else {
    iter = NewErrorIterator(s);
  }

  return iter;
}

Iterator* Table::NewIterator(const ReadOptions& options, DBImpl* owner,
                             Env* env) const {
  Env* block_env = env != nullptr ? env : rep_->options.spdk_env;
  auto* arg = new BlockReaderFromDataBlockPoolArg{
      .table = const_cast<Table*>(this), .env = block_env};

  auto* iit = rep_->index_block->NewIterator(rep_->options.comparator);
  auto* it = NewTwoLevelIterator(iit, &Table::BlockReaderFromDataBlockPool, arg,
                                 options, owner, block_env, rep_->storage_slot,
                                 rep_->options.comparator, owner != nullptr);

  it->RegisterCleanup(
      [](void* arg1, void* /*arg2*/) {
        auto* args = reinterpret_cast<BlockReaderFromDataBlockPoolArg*>(arg1);
        delete args;
      },
      arg, nullptr);
  return it;
}

Iterator* Table::NewIteratorOfIndexBlock() const {
  auto* it = rep_->index_block->NewIterator(rep_->options.comparator);
  return it;
}

// #define GET_INTERNAL_GET_TIME

Status Table::InternalGet(const ReadOptions& options, const Slice& k, void* arg,
                          void (*handle_result)(void*, const Slice&,
                                                const Slice&)) {
#ifdef GET_INTERNAL_GET_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

  Status s;
  Iterator* iiter = rep_->index_block->NewIterator(rep_->options.comparator);
  iiter->Seek(k);

  {
#ifdef GET_INTERNAL_GET_TIME
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time);
    thread_safe_print::ThreadSafePrintLine(
        "search_in_table_search_index_block: ", duration.count());
    // start_time = std::chrono::high_resolution_clock::now();
#endif
  }

  if (iiter->Valid()) {
    Slice handle_value = iiter->value();
    FilterBlockReader* filter = rep_->filter;
    BlockHandle handle;
    if (filter != nullptr && handle.DecodeFrom(&handle_value).ok() &&
        !filter->KeyMayMatch(handle.offset(), k)) {
      // Not found
      thread_safe_print::ThreadSafePrintLine(
          "FilterBlockReader filter key not match, skip reading data block");
    } else {
      // Iterator* block_iter = BlockReader(this, options, iiter->value());

      BlockReaderFromDataBlockPoolArg arg1{.table = const_cast<Table*>(this),
                                           .env = rep_->options.spdk_env};
      Iterator* block_iter_from_data_block_pool =
          BlockReaderFromDataBlockPool(&arg1, options, iiter->value());

      {
#ifdef GET_INTERNAL_GET_TIME
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine(
            "search_in_table_read_datablock: ", duration.count());
        // start_time = std::chrono::high_resolution_clock::now();
#endif
      }

      block_iter_from_data_block_pool->Seek(k);

      {
#ifdef GET_INTERNAL_GET_TIME
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine(
            "search_in_table_search_datablock: ", duration.count());
        // start_time = std::chrono::high_resolution_clock::now();
#endif
      }

      if (block_iter_from_data_block_pool->Valid()) {
        (*handle_result)(arg, block_iter_from_data_block_pool->key(),
                         block_iter_from_data_block_pool->value());
      }
      s = block_iter_from_data_block_pool->status();
      delete block_iter_from_data_block_pool;
    }
  } else {
    // thread_safe_print::ThreadSafePrintLine("-");
  }

  if (s.ok()) {
    s = iiter->status();
  }
  delete iiter;

  {
#ifdef GET_INTERNAL_GET_TIME
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time);
    thread_safe_print::ThreadSafePrintLine(
        "search_in_table_free_datablock_iterator: ", duration.count());
#endif
  }
  return s;
}

uint64_t Table::ApproximateOffsetOf(const Slice& key) const {
  Iterator* index_iter =
      rep_->index_block->NewIterator(rep_->options.comparator);
  index_iter->Seek(key);
  uint64_t result;
  if (index_iter->Valid()) {
    BlockHandle handle;
    Slice input = index_iter->value();
    Status s = handle.DecodeFrom(&input);
    if (s.ok()) {
      result = handle.offset();
    } else {
      // Strange: we can't decode the block handle in the index block.
      // We'll just return the offset of the metaindex block, which is
      // close to the whole file size for this case.
      result = rep_->metaindex_handle.offset();
    }
  } else {
    // key is past the last key in the file.  Approximate the offset
    // by returning the offset of the metaindex block (which is
    // right near the end of the file).
    result = rep_->metaindex_handle.offset();
  }
  delete index_iter;
  return result;
}

}  // namespace leveldb
