// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "leveldb/table_builder.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include "leveldb/filter_policy.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "table/block.h"
#include "table/block_builder.h"
#include "table/filter_block.h"
#include "table/format.h"
#include "rte_memcpy.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

namespace leveldb {
TableBuilder::TableBuilder(
    const Options& options, WritableFile* file,
    std::vector<std::unique_ptr<WritableFile>>* copy_files)
    : rep_(new Rep(options, file, copy_files)) {
  if (rep_->filter_block != nullptr) {
    rep_->filter_block->StartBlock(0);
  }
}

TableBuilder::~TableBuilder() {
  assert(rep_->closed);  // Catch errors where caller forgot to call Finish()
  delete rep_->filter_block;
  delete rep_;
}

Status TableBuilder::ChangeOptions(const Options& options) {
  // Note: if more fields are added to Options, update
  // this function to catch changes that should not be allowed to
  // change in the middle of building a Table.
  if (options.comparator != rep_->options.comparator) {
    return Status::InvalidArgument("changing comparator while building table");
  }

  // Note that any live BlockBuilders point to rep_->options and therefore
  // will automatically pick up the updated options.
  rep_->options = options;
  rep_->index_block_options = options;
  rep_->index_block_options.block_restart_interval = 1;
  return Status::OK();
}

void TableBuilder::AddDataBlock(const std::vector<uint64_t>& offset,
                                const std::vector<uint64_t>& size,
                                const std::string& min_internal_key,
                                const std::string& max_internal_key) {
  thread_safe_print::ThreadSafePrintLineToStdErr("TableBuilder::AddDataBlock");
}

void TableBuilder::Add(const Slice& key, const Slice& value) {
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok()) return;
  if (r->num_entries > 0) {
    assert(r->options.comparator->Compare(key, Slice(r->last_key)) > 0);
  }

  if (r->pending_index_entry) {
    assert(r->data_block->empty());
    r->options.comparator->FindShortestSeparator(&r->last_key, key);
    std::string handle_encoding;
    r->pending_handle.EncodeTo(&handle_encoding);
    r->index_block->Add(r->last_key, Slice(handle_encoding));
    r->pending_index_entry = false;
  }

  if (r->filter_block != nullptr) {
    r->filter_block->AddKey(key);
  }

  r->last_key.assign(key.data(), key.size());
  r->num_entries++;
  r->data_block->Add(key, value);

  const size_t estimated_block_size = r->data_block->CurrentSizeEstimate();
  if (estimated_block_size >= r->options.block_size) {
    Flush();
  }
}

void TableBuilder::Flush() {
  Rep* r = rep_;
  assert(!r->closed);
  if (!ok()) return;
  if (r->data_block->empty()) return;
  assert(!r->pending_index_entry);
  WriteBlockToFile(r->data_block.get(), &r->pending_handle, nullptr, nullptr);
  if (ok()) {
    r->pending_index_entry = true;
    r->status = r->file->Flush();
  }
  if (r->filter_block != nullptr) {
    r->filter_block->StartBlock(r->offset);
  }
}

void TableBuilder::WriteBlockToFile(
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
  std::vector<Slice> copy_data;
  assert(r->options.compression == kNoCompression);
  if (copy_blocks != nullptr) {
    copy_data.reserve(copy_blocks->size());
    for (auto& copy_block : *copy_blocks) {
      copy_data.emplace_back(copy_block->Finish());
    }
  }
  WriteRawBlock(block_contents, type, handle, copy_data, copy_handle_list);
  r->compressed_output.clear();
  block->Reset();
}

void TableBuilder::WriteRawBlockToTmpDmaBuffer(
    const Slice& data, CompressionType type, BlockHandle* handle,
    char* dma_buffer, uint64_t& dma_buffer_used,
    const std::vector<Slice>& copy_data,
    std::vector<BlockHandle>* copy_handle_list,
    std::vector<char*>* dma_buffer_list,
    std::vector<uint64_t>& dma_buffer_for_copy_files_used) {
  Rep* r = rep_;
  handle->set_offset(dma_buffer_used);
  handle->set_size(data.size());

  rte_memcpy(dma_buffer + dma_buffer_used, data.data(), data.size());
  dma_buffer_used += data.size();

  int i = 0;
  if (r->copy_files != nullptr) {
    for (auto& copy_file : *(r->copy_files)) {
      Slice to_write;
      if (copy_data.empty()) {
        to_write = data;
      } else {
        to_write = copy_data[i];
      }

      if (copy_handle_list != nullptr) {
        copy_handle_list->emplace_back();
        copy_handle_list->back().set_offset(dma_buffer_for_copy_files_used[i]);
        copy_handle_list->back().set_size(to_write.size());
      }

      rte_memcpy(dma_buffer_list->at(i) + dma_buffer_for_copy_files_used[i],
                 to_write.data(), to_write.size());
      dma_buffer_for_copy_files_used[i] += to_write.size();
      i++;
    }
  }

  char trailer[kBlockTrailerSize];
  trailer[0] = type;
  uint32_t crc = crc32c::Value(data.data(), data.size());
  crc = crc32c::Extend(crc, trailer, 1);  // Extend crc to cover block type
  EncodeFixed32(trailer + 1, crc32c::Mask(crc));
  rte_memcpy(dma_buffer + dma_buffer_used, trailer, kBlockTrailerSize);
  dma_buffer_used += kBlockTrailerSize;
  i = 0;
  if (r->copy_files != nullptr) {
    for (auto& copy_file : *(r->copy_files)) {
      if (!copy_data.empty()) {
        trailer[0] = type;
        uint32_t crc = crc32c::Value(copy_data[i].data(), copy_data[i].size());
        crc = crc32c::Extend(crc, trailer,
                             1);  // Extend crc to cover block type
        EncodeFixed32(trailer + 1, crc32c::Mask(crc));
      }
      rte_memcpy(dma_buffer_list->at(i) + dma_buffer_for_copy_files_used[i],
                 trailer, kBlockTrailerSize);
      dma_buffer_for_copy_files_used[i] += kBlockTrailerSize;
      i++;
    }
  }
}

void TableBuilder::WriteRawBlock(const Slice& data, CompressionType type,
                                 BlockHandle* handle,
                                 const std::vector<Slice>& copy_data,
                                 std::vector<BlockHandle>* copy_handle_list) {
  Rep* r = rep_;
  handle->set_offset(r->offset);
  handle->set_size(data.size());
  r->status = r->file->Append(data);

  int i = 0;
  if (r->copy_files != nullptr) {
    for (auto& copy_file : *(r->copy_files)) {
      Slice to_write;
      if (copy_data.empty()) {
        to_write = data;
      } else {
        to_write = copy_data[i];
      }

      if (copy_handle_list != nullptr) {
        copy_handle_list->emplace_back();
        copy_handle_list->back().set_offset(copy_file->GetSize());
        copy_handle_list->back().set_size(to_write.size());
      }

      r->status = copy_file->Append(to_write);
      i++;
    }
  }

  if (r->status.ok()) {
    char trailer[kBlockTrailerSize];
    trailer[0] = type;
    uint32_t crc = crc32c::Value(data.data(), data.size());
    crc = crc32c::Extend(crc, trailer, 1);  // Extend crc to cover block type
    EncodeFixed32(trailer + 1, crc32c::Mask(crc));
    r->status = r->file->Append(Slice(trailer, kBlockTrailerSize));
    int i = 0;
    if (r->copy_files != nullptr) {
      for (auto& copy_file : *(r->copy_files)) {
        if (copy_data.empty()) {
          r->status = copy_file->Append(Slice(trailer, kBlockTrailerSize));
        } else {
          char trailer[kBlockTrailerSize];
          trailer[0] = type;
          uint32_t crc =
              crc32c::Value(copy_data[i].data(), copy_data[i].size());
          crc = crc32c::Extend(crc, trailer,
                               1);  // Extend crc to cover block type
          EncodeFixed32(trailer + 1, crc32c::Mask(crc));
          r->status = copy_file->Append(Slice(trailer, kBlockTrailerSize));

          // thread_safe_print::ThreadSafePrintLineToStdErr("copy_file->Append");
          i++;
        }
      }
    }

    if (r->status.ok()) {
      r->offset += data.size() + kBlockTrailerSize;
    }
  }
}

Status TableBuilder::status() const { return rep_->status; }

Status TableBuilder::Finish(bool /*wait*/) {
  Rep* r = rep_;
  Flush();
  assert(!r->closed);
  r->closed = true;

  BlockHandle filter_block_handle, metaindex_block_handle, index_block_handle;

  // Write filter block
  if (ok() && r->filter_block != nullptr) {
    WriteRawBlock(r->filter_block->Finish(), kNoCompression,
                  &filter_block_handle, {}, nullptr);
  }

  // Write metaindex block
  if (ok()) {
    BlockBuilder meta_index_block(&r->options);
    if (r->filter_block != nullptr) {
      // Add mapping from "filter.Name" to location of filter data
      std::string key = "filter.";
      key.append(r->options.filter_policy->Name());
      std::string handle_encoding;
      filter_block_handle.EncodeTo(&handle_encoding);
      meta_index_block.Add(key, handle_encoding);
    }

    // TODO(postrelease): Add stats and other meta blocks
    WriteBlockToFile(&meta_index_block, &metaindex_block_handle, nullptr,
                     nullptr);
  }

  // Write index block
  if (ok()) {
    if (r->pending_index_entry) {
      r->options.comparator->FindShortSuccessor(&r->last_key);
      std::string handle_encoding;
      r->pending_handle.EncodeTo(&handle_encoding);
      r->index_block->Add(r->last_key, Slice(handle_encoding));
      r->pending_index_entry = false;
    }
    WriteBlockToFile(r->index_block.get(), &index_block_handle, nullptr,
                     nullptr);
  }

  // Write footer
  if (ok()) {
    Footer footer;
    footer.set_metaindex_handle(metaindex_block_handle);
    footer.set_index_handle(index_block_handle);
    std::string footer_encoding;
    footer.EncodeTo(&footer_encoding);
    r->status = r->file->Append(footer_encoding);

    if (r->status.ok()) {
      r->offset += footer_encoding.size();
    }
  }
  return r->status;
}

void TableBuilder::Abandon() {
  Rep* r = rep_;
  assert(!r->closed);
  r->closed = true;
}

uint64_t TableBuilder::NumEntries() const { return rep_->num_entries; }

uint64_t TableBuilder::FileSize() const { return rep_->offset; }

TableBuilder::Rep::Rep(const Options& opt, WritableFile* f,
                       std::vector<std::unique_ptr<WritableFile>>* copy_files,
                       bool is_async)
    : options(opt),
      index_block_options(opt),
      file(f),
      copy_files(copy_files),
      data_block(!is_async ? new BlockBuilder(&options)
                           : new BlockBuilderWithDmaBuffer(&options)),
      index_block(new BlockBuilder(&index_block_options)),
      filter_block(opt.filter_policy == nullptr
                       ? nullptr
                       : new FilterBlockBuilder(opt.filter_policy)) {
  index_block_options.block_restart_interval = 1;
}
}  // namespace leveldb
