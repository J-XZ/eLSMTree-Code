// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// TableBuilder provides the interface used to build a Table
// (an immutable and sorted map from keys to values).
//
// Multiple threads can invoke const methods on a TableBuilder without
// external synchronization, but if any of the threads may call a
// non-const method, all threads accessing the same TableBuilder must use
// external synchronization.

#ifndef STORAGE_LEVELDB_INCLUDE_TABLE_BUILDER_H_
#define STORAGE_LEVELDB_INCLUDE_TABLE_BUILDER_H_

#include "table/filter_block.h"
#include "leveldb/env.h"
#include "leveldb/export.h"
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "table/block_builder.h"
#include "table/format.h"
#include "thread_safe_printx.h"
#include <cstdint>
#include <memory>
#include <vector>

namespace leveldb {

class BlockBuilder;
class BlockHandle;
class WritableFile;

class LEVELDB_EXPORT TableBuilder {
 public:
  // Create a builder that will store the contents of the table it is
  // building in *file.  Does not close the file.  It is up to the
  // caller to close the file after calling Finish().
  TableBuilder(
      const Options& options, WritableFile* file,
      std::vector<std::unique_ptr<WritableFile>>* copy_files = nullptr);
  TableBuilder(const TableBuilder&) = delete;
  TableBuilder& operator=(const TableBuilder&) = delete;
  TableBuilder() = default;

  // REQUIRES: Either Finish() or Abandon() has been called.
  virtual ~TableBuilder();

  // Change the options used by this builder.  Note: only some of the
  // option fields can be changed after construction.  If a field is
  // not allowed to change dynamically and its value in the structure
  // passed to the constructor is different from its value in the
  // structure passed to this method, this method will return an error
  // without changing any fields.
  Status ChangeOptions(const Options& options);

  // Add key,value to the table being constructed.
  // REQUIRES: key is after any previously added key according to comparator.
  // REQUIRES: Finish(), Abandon() have not been called
  virtual void Add(const Slice& key, const Slice& value);

  virtual void AddDataBlock(const std::vector<uint64_t>& offset,
                            const std::vector<uint64_t>& size,
                            const std::string& min_internal_key,
                            const std::string& max_internal_key);

  // Advanced operation: flush any buffered key/value pairs to file.
  // Can be used to ensure that two adjacent entries never live in
  // the same data block.  Most clients should not need to use this method.
  // REQUIRES: Finish(), Abandon() have not been called
  virtual void Flush();

  virtual int DataBlockCnt() { return -1; }

  // Return non-ok iff some error has been detected.
  [[nodiscard]] Status status() const;

  // Finish building the table.  Stops using the file passed to the
  // constructor after this function returns.
  // REQUIRES: Finish(), Abandon() have not been called
  virtual Status Finish(bool wait);

  virtual void WaitFinish() {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "TableBuilder::WaitFinish not implemented");
  }
  // Indicate that the contents of this builder should be abandoned.  Stops
  // using the file passed to the constructor after this function returns.
  // If the caller is not going to call Finish(), it must call Abandon()
  // before destroying this builder.
  // REQUIRES: Finish(), Abandon() have not been called
  void Abandon();

  // Number of calls to Add() so far.
  [[nodiscard]] uint64_t NumEntries() const;

  // Size of the file generated so far.  If invoked after a successful
  // Finish() call, returns the size of the final generated file.
  [[nodiscard]] uint64_t FileSize() const;

  //  private:
  [[nodiscard]] bool ok() const { return status().ok(); }

  virtual void WriteBlockToFile(
      BlockBuilder* block, BlockHandle* handle,
      std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
      std::vector<BlockHandle>* copy_handle_list);

  virtual void WriteBlockToTmpDmaBuffer(
      BlockBuilder* block, BlockHandle* handle, char* dma_buffer,
      uint64_t& dma_buffer_used,
      std::vector<std::unique_ptr<BlockBuilder>>* copy_blocks,
      std::vector<BlockHandle>* copy_handle_list,
      std::vector<char*>* copy_nodes_dma_buffer_list,
      std::vector<uint64_t>& copy_nodes_dma_buffer_list_used) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "TableBuilder::WriteBlockToTmpDmaBuffer not implemented");
  }

  void WriteRawBlock(const Slice& data, CompressionType type,
                     BlockHandle* handle, const std::vector<Slice>& copy_data,
                     std::vector<BlockHandle>* copy_handle_list);

  void WriteRawBlockToTmpDmaBuffer(
      const Slice& data, CompressionType type, BlockHandle* handle,
      char* dma_buffer, uint64_t& dma_buffer_used,
      const std::vector<Slice>& copy_data,
      std::vector<BlockHandle>* copy_handle_list,
      std::vector<char*>* dma_buffer_list,
      std::vector<uint64_t>& dma_buffer_for_copy_files_used);

  struct Rep;
  Rep* rep_ = nullptr;
  Env* env = nullptr;
};

struct TableBuilder::Rep {
  Rep(const Options& opt, WritableFile* f,
      std::vector<std::unique_ptr<WritableFile>>* copy_files = nullptr,
      bool is_async = false);

  Options options;
  Options index_block_options;
  WritableFile* file;
  std::vector<std::unique_ptr<WritableFile>>* copy_files;
  uint64_t offset{};
  Status status;
  std::string last_data_block_min_key;

  std::unique_ptr<BlockBuilder> data_block;
  std::unique_ptr<BlockBuilder> index_block;
  std::vector<std::unique_ptr<BlockBuilder>> index_block_in_copys;

  std::string last_key;
  int64_t num_entries{};
  bool closed{};  // Either Finish() or Abandon() has been called.
  FilterBlockBuilder* filter_block;

  // We do not emit the index entry for a block until we have seen the
  // first key for the next data block.  This allows us to use shorter
  // keys in the index block.  For example, consider a block boundary
  // between the keys "the quick brown fox" and "the who".  We can use
  // "the r" as the key for the index block entry since it is >= all
  // entries in the first block and < all entries in subsequent
  // blocks.
  //
  // Invariant: r->pending_index_entry is true only if data_block is empty.
  bool pending_index_entry{};
  BlockHandle pending_handle;  // Handle to add to index block
  std::vector<BlockHandle> pending_handle_list;
  std::vector<std::vector<BlockHandle>> pending_handle_list_in_copy;
  std::string compressed_output;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_TABLE_BUILDER_H_
