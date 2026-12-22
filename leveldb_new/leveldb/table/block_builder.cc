// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// BlockBuilder generates blocks where keys are prefix-compressed:
//
// When we store a key, we drop the prefix shared with the previous
// string.  This helps reduce the space requirement significantly.
// Furthermore, once every K keys, we do not apply the prefix
// compression and store the entire key.  We call this a "restart
// point".  The tail end of the block stores the offsets of all of the
// restart points, and can be used to do a binary search when looking
// for a particular key.  Values are stored as-is (without compression)
// immediately following the corresponding key.
//
// An entry for a particular key-value pair has the form:
//     shared_bytes: varint32
//     unshared_bytes: varint32
//     value_length: varint32
//     key_delta: char[unshared_bytes]
//     value: char[value_length]
// shared_bytes == 0 for restart points.
//
// The trailer of the block has the form:
//     restarts: uint32[num_restarts]
//     num_restarts: uint32
// restarts[i] contains the offset within the block of the ith restart point.

#include "table/block_builder.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/options.h"
#include "distributed_env_util/distributed_env_client.h"
#include "rte_memcpy.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include <algorithm>
#include <cassert>
#include <cstdint>

namespace leveldb {

BlockBuilder::BlockBuilder(const Options* options)
    : options_(options), counter_(0), finished_(false) {
  assert(options->block_restart_interval >= 1);
  restarts_.push_back(0);  // First restart point is at offset 0
}

void BlockBuilder::Reset() {
  buffer_.clear();
  restarts_.clear();
  restarts_.push_back(0);  // First restart point is at offset 0
  counter_ = 0;
  finished_ = false;
  last_key_.clear();
}

size_t BlockBuilder::CurrentSizeEstimate() const {
  return (buffer_.size() +                       // Raw data buffer
          restarts_.size() * sizeof(uint32_t) +  // Restart array
          sizeof(uint32_t));                     // Restart array length
}

Slice BlockBuilder::Finish() {
  // Append restart array
  for (unsigned int restart : restarts_) {
    PutFixed32(&buffer_, restart);
  }
  if (restarts_.empty()) {
    thread_safe_print::ThreadSafePrintLineToStdErr("restarts_.empty()");
  }
  PutFixed32(&buffer_, restarts_.size());
  finished_ = true;
  return {buffer_};
}

void BlockBuilder::Add(const Slice& key, const Slice& value) {
  Slice last_key_piece(last_key_);
  assert(!finished_);
  assert(counter_ <= options_->block_restart_interval);
  assert(buffer_.empty()  // No values yet?
         || options_->comparator->Compare(key, last_key_piece) > 0);
  size_t shared = 0;
  if (counter_ < options_->block_restart_interval) {
    // See how much sharing to do with previous string
    const size_t min_length = std::min(last_key_piece.size(), key.size());
    while ((shared < min_length) && (last_key_piece[shared] == key[shared])) {
      shared++;
    }
  } else {
    // Restart compression
    restarts_.push_back(buffer_.size());
    counter_ = 0;
  }
  const size_t non_shared = key.size() - shared;

  // Add "<shared><non_shared><value_size>" to buffer_
  PutVarint32(&buffer_, shared);
  PutVarint32(&buffer_, non_shared);
  PutVarint32(&buffer_, value.size());

  // Add string delta to buffer_ followed by value
  buffer_.append(key.data() + shared, non_shared);
  buffer_.append(value.data(), value.size());

  // Update state
  last_key_.resize(shared);
  last_key_.append(key.data() + shared, non_shared);
  assert(Slice(last_key_) == key);
  counter_++;
}

std::string&& BlockBuilder::MoveMaxInternalKey() {
  return std::move(last_key_);
}

BlockBuilderWithDmaBuffer::BlockBuilderWithDmaBuffer(const Options* options)
    : BlockBuilder(options) {}

void BlockBuilderWithDmaBuffer::Add(const Slice& key, const Slice& value) {
  Slice last_key_piece(last_key_);
  assert(!finished_);
  assert(counter_ <= options_->block_restart_interval);
  assert(current_used_dma_buffer_size_ == 0  // No values yet?
         || options_->comparator->Compare(key, last_key_piece) > 0);

  size_t shared = 0;
  if (counter_ < options_->block_restart_interval) {
    // See how much sharing to do with previous string
    const size_t min_length = std::min(last_key_piece.size(), key.size());
    while ((shared < min_length) && (last_key_piece[shared] == key[shared])) {
      shared++;
    }
  } else {
    // Restart compression
    restarts_.push_back(current_used_dma_buffer_size_);
    counter_ = 0;
  }
  const size_t non_shared = key.size() - shared;

  char* current_buffer_ptr = nullptr;
  char* before_ptr = nullptr;

  AddVarint32_(shared);
  AddVarint32_(non_shared);
  AddVarint32_(value.size());

  AddData_(key.data() + shared, non_shared);
  AddData_(value.data(), value.size());

  // Update state
  last_key_.resize(shared);
  last_key_.append(key.data() + shared, non_shared);
  assert(Slice(last_key_) == key);
  counter_++;
}

void BlockBuilderWithDmaBuffer::SetExternalBuffer(char* buf, uint64_t cap) {
  assert(dma_buffer_ == nullptr);
  assert(current_used_dma_buffer_size_ == 0);
  assert(current_dma_buffer_size_ == 0);
  dma_buffer_ = buf;
  current_dma_buffer_size_ = cap;
  current_used_dma_buffer_size_ = 0;
  external_ = true;
}

void BlockBuilderWithDmaBuffer::ReserveBuffer_(uint64_t new_size) {
  if (external_) {
    if (new_size > current_dma_buffer_size_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "BlockBuilderWithDmaBuffer::ReserveBuffer_(): "
          "external buffer too small, need ",
          new_size, " cap ", current_dma_buffer_size_);
    }
    return;
  }
  auto current_size = current_dma_buffer_size_;
  if (current_size == 0) {
    new_size = std::max(new_size, options_->block_size + 1024);  // NOLINT
  }

  auto new_size_tmp =
      new_size / spdk_env::kBytesPreLogicBlock * spdk_env::kBytesPreLogicBlock;
  if (new_size_tmp < new_size) {
    new_size = new_size_tmp + spdk_env::kBytesPreLogicBlock;
  }

  if (new_size > current_dma_buffer_size_) {
    new_size = std::max(new_size, current_dma_buffer_size_ * 2);

    char* new_buffer = nullptr;
    spdk_env::BdevBindToOneThread::AllocateRdmaBufferSync(new_size, &new_buffer,
                                                          nullptr);

    if (new_buffer == nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "BlockBuilderWithDmaBuffer::ReserveBuffer_(): "
          "spdk_dma_malloc() failed");
      return;
    }

    if (dma_buffer_ != nullptr) {
      rte_memcpy(new_buffer, dma_buffer_, current_used_dma_buffer_size_);
      spdk_dma_free(dma_buffer_);
    }

    // thread_safe_print::ThreadSafePrintLineToAllert("set dma_buffer_");

    dma_buffer_ = new_buffer;
    current_dma_buffer_size_ = new_size;
  }
}

void BlockBuilderWithDmaBuffer::AddSize_(uint64_t delta_size) {
  // thread_safe_print::ThreadSafePrintLine(
  // "BlockBuilderWithDmaBuffer::AddSize_(): delta_size = ", delta_size,
  // " current_used_dma_buffer_size_ = ", current_used_dma_buffer_size_);
  ReserveBuffer_(current_used_dma_buffer_size_ + delta_size);
}

void BlockBuilderWithDmaBuffer::AddVarint32_(uint32_t value) {
  char* current_buffer_ptr = nullptr;
  char* before_ptr = nullptr;
  AddSize_(5);  // NOLINT
  current_buffer_ptr = dma_buffer_ + current_used_dma_buffer_size_;
  before_ptr = current_buffer_ptr;
  current_buffer_ptr = EncodeVarint32(current_buffer_ptr, value);
  auto added_size = current_buffer_ptr - before_ptr;
  // thread_safe_print::ThreadSafePrintLine(
  // "BlockBuilderWithDmaBuffer::AddVarint32_(): added_size = ", added_size);
  current_used_dma_buffer_size_ += added_size;
}

void BlockBuilderWithDmaBuffer::AddFixed32_(uint32_t value) {
  char* current_buffer_ptr = nullptr;
  AddSize_(4);
  current_buffer_ptr = dma_buffer_ + current_used_dma_buffer_size_;
  EncodeFixed32(current_buffer_ptr, value);
  current_used_dma_buffer_size_ += 4;
}

void BlockBuilderWithDmaBuffer::AddData_(const char* data, uint64_t size) {
  char* current_buffer_ptr = nullptr;
  AddSize_(size);
  current_buffer_ptr = dma_buffer_ + current_used_dma_buffer_size_;
  rte_memcpy(current_buffer_ptr, data, size);
  // memcpy(current_buffer_ptr, data, size);
  current_used_dma_buffer_size_ += size;
}

Slice BlockBuilderWithDmaBuffer::Finish() {
  for (unsigned int restart : restarts_) {
    AddFixed32_(restart);
  }
  if (restarts_.empty()) {
    thread_safe_print::ThreadSafePrintLineToStdErr("restarts_.empty()");
  }
  AddFixed32_(restarts_.size());
  finished_ = true;
  return {dma_buffer_, current_used_dma_buffer_size_};
}
BlockBuilderWithDmaBuffer::~BlockBuilderWithDmaBuffer() { Reset(); };
bool BlockBuilderWithDmaBuffer::empty() const {
  return current_used_dma_buffer_size_ == 0;
}
size_t BlockBuilderWithDmaBuffer::CurrentSizeEstimate() const {
  return current_used_dma_buffer_size_ +
         restarts_.size() * sizeof(uint32_t) +  // Restart array
         sizeof(uint32_t);
}
bool BlockBuilder::empty() const { return buffer_.empty(); }

char* BlockBuilderWithDmaBuffer::ReleaseDmaBufferOwnership() {
  if (external_) {
    dma_buffer_ = nullptr;
    current_used_dma_buffer_size_ = 0;
    current_dma_buffer_size_ = 0;
    external_ = false;
    return nullptr;
  }
  char* ret = dma_buffer_;
  dma_buffer_ = nullptr;
  current_used_dma_buffer_size_ = 0;
  current_dma_buffer_size_ = 0;
  return ret;
}

void BlockBuilderWithDmaBuffer::Reset() {
  BlockBuilder::Reset();
  if (external_) {
    dma_buffer_ = nullptr;
    current_dma_buffer_size_ = 0;
    current_used_dma_buffer_size_ = 0;
    external_ = false;
    return;
  }

  assert(dma_buffer_ == nullptr);
  assert(current_dma_buffer_size_ == 0);
  assert(current_used_dma_buffer_size_ == 0);
}
char* BlockBuilder::ReleaseDmaBufferOwnership() {
  thread_safe_print::ThreadSafePrintLineToStdErr(
      "BlockBuilder::ReleaseDmaBufferOwnership() not implemented");
  return nullptr;
}
}  // namespace leveldb
