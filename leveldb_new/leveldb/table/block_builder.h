// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_TABLE_BLOCK_BUILDER_H_
#define STORAGE_LEVELDB_TABLE_BLOCK_BUILDER_H_

#include <cassert>
#include <cstdint>
#include <vector>

#include "leveldb/slice.h"
#include "distributed_env_util/const_value.h"
#include "spdk/env.h"
#include "thread_safe_printx.h"

namespace leveldb {

struct Options;
class BlockBuilderWithDmaBuffer;
class BlockBuilder {
 public:
  virtual ~BlockBuilder() = default;
  explicit BlockBuilder(const Options* options);
  BlockBuilder(const BlockBuilder&) = delete;
  BlockBuilder& operator=(const BlockBuilder&) = delete;

  // Reset the contents as if the BlockBuilder was just constructed.
  virtual void Reset();
  virtual char* ReleaseDmaBufferOwnership();

  // REQUIRES: Finish() has not been called since the last call to Reset().
  // REQUIRES: key is larger than any previously added key
  virtual void Add(const Slice& key, const Slice& value);

  std::string&& MoveMaxInternalKey();

  // Finish building the block and return a slice that refers to the
  // block contents.  The returned slice will remain valid for the
  // lifetime of this builder or until Reset() is called.
  virtual Slice Finish();

  // Returns an estimate of the current (uncompressed) size of the block
  // we are building.
  [[nodiscard]] virtual size_t CurrentSizeEstimate() const;

  // Return true iff no entries have been added since the last Reset()
  [[nodiscard]] virtual bool empty() const;  // NOLINT

 private:
  friend class BlockBuilderWithDmaBuffer;

  const Options* options_;

  std::string buffer_;              // Destination buffer
  std::vector<uint32_t> restarts_;  // Restart points
  int counter_;                     // Number of entries emitted since restart
  bool finished_;                   // Has Finish() been called?

  std::string last_key_;
};

class BlockBuilderWithDmaBuffer : public BlockBuilder {
 public:
  ~BlockBuilderWithDmaBuffer() override;
  explicit BlockBuilderWithDmaBuffer(const Options* options);
  BlockBuilderWithDmaBuffer(const BlockBuilderWithDmaBuffer&) = delete;
  BlockBuilderWithDmaBuffer& operator=(const BlockBuilderWithDmaBuffer&) =
      delete;
  void Reset() override;
  char* ReleaseDmaBufferOwnership() override;
  void Add(const Slice& key, const Slice& value) override;
  Slice Finish() override;
  [[nodiscard]] size_t CurrentSizeEstimate() const override;
  [[nodiscard]] bool empty() const override;

  // Point the builder at an already-registered RDMA buffer. The caller
  // retains ownership; Reset() / destructor must not free it.
  void SetExternalBuffer(char* buf, uint64_t cap);
  [[nodiscard]] bool uses_external_buffer() const { return external_; }

 private:
  void AddSize_(uint64_t delta_size);
  void AddVarint32_(uint32_t value);
  void AddFixed32_(uint32_t value);
  void AddData_(const char* data, uint64_t size);
  void ReserveBuffer_(uint64_t new_size);

  uint64_t current_dma_buffer_size_ = 0;
  char* dma_buffer_ = nullptr;

  uint64_t current_used_dma_buffer_size_ = 0;
  bool external_ = false;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_TABLE_BLOCK_BUILDER_H_
