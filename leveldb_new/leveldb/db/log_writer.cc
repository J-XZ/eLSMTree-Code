// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/log_writer.h"
#include "db/log_format.h"
#include "distributed_env_util/distributed_env_client.h"
#include "leveldb/env.h"
#include "my_signal.h"
#include "rte_memcpy.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include <cstdint>
#include <cstring>

namespace leveldb::log {

static void InitTypeCrc(uint32_t* type_crc) {
  for (int i = 0; i <= kMaxRecordType; i++) {
    char t = static_cast<char>(i);
    type_crc[i] = crc32c::Value(&t, 1);
  }
}

Writer::Writer(WritableFile* dest) : dest_(dest), block_offset_(0) {
  InitTypeCrc(type_crc_);
}

Writer::Writer(WritableFile* dest, uint64_t dest_length)
    : dest_(dest), block_offset_(dest_length % kBlockSize) {
  InitTypeCrc(type_crc_);
}

static const std::string kHeader = "\x00\x00\x00\x00\x00\x00";  // NOLINT

Writer::~Writer() {
  // The compaction ledger (and other posix-backed logs) never use the DMA
  // path, so data_wait_write_size_ is 0 here. Calling GetThisSignal() anyway
  // hits WritableFile's unimplemented default and floods the YCSB log on
  // every RotateEmpty. Only the SPDK WAL writer has leftover DMA bytes.
  if (data_wait_write_size_ == 0) {
    if (dma_buffer_ != nullptr) {
      spdk_env::DistributedEnvClient::FreeDmaBuffer(dma_buffer_);
      dma_buffer_ = nullptr;
    }
    return;
  }
  auto* sg = GetThisSignal();
  if (sg == nullptr) {
    dest_->Append(Slice(dma_buffer_, data_wait_write_size_));
    dest_->Flush();
    spdk_env::DistributedEnvClient::FreeDmaBuffer(dma_buffer_);
    dma_buffer_ = nullptr;
    data_wait_write_size_ = 0;
    return;
  }
  auto* sub_sg = sg->RegisterSubSignal();
  sub_sg->RegisterWaitFn(
      [](void* arg) {
        char* buffer = reinterpret_cast<char*>(arg);
        spdk_env::DistributedEnvClient::FreeDmaBuffer(buffer);
      },
      dma_buffer_);
  dest_->AppendFromDmaBufferAsync({dma_buffer_, data_wait_write_size_}, sub_sg);
  dma_buffer_ = nullptr;
  data_wait_write_size_ = 0;
}

Status Writer::RegisterSubSgAndHoldStringAndAddRecord(const std::string& data,
                                                      my_signal::MySignal* sg) {
  if (data.empty()) {
    return Status::OK();
  }

  if (dma_buffer_ == nullptr) {
    dma_buffer_ = spdk_env::DistributedEnvClient::AllocateDmaBuffer(kBlockSize);
  }

  uint64_t left = data.size();
  bool begin = true;
  auto* ptr = const_cast<char*>(data.data());
  do {
    uint64_t leftover = kBlockSize - data_wait_write_size_;
    if (leftover < kHeaderSize) {
      if (leftover > 0) {
        rte_memcpy(dma_buffer_ + data_wait_write_size_, kHeader.data(),
                   leftover);
        data_wait_write_size_ += leftover;
      }
      assert(data_wait_write_size_ == kBlockSize);

      auto* sub_sg = sg->RegisterSubSignal();
      sub_sg->RegisterWaitFn(
          [](void* arg) {
            char* buffer = reinterpret_cast<char*>(arg);
            spdk_env::DistributedEnvClient::FreeDmaBuffer(buffer);
          },
          dma_buffer_);
      auto status =
          dest_->AppendFromDmaBufferAsync({dma_buffer_, kBlockSize}, sub_sg);
      dma_buffer_ = nullptr;
      data_wait_write_size_ = 0;
      if (!status.ok()) return status;
      dma_buffer_ =
          spdk_env::DistributedEnvClient::AllocateDmaBuffer(kBlockSize);
    }
    uint64_t avail = kBlockSize - data_wait_write_size_ - kHeaderSize;
    uint64_t fragment_length = (left < avail) ? left : avail;
    RecordType type = kFirstType;
    bool end = (left == fragment_length);
    if (begin && end) {
      type = kFullType;
    } else if (begin) {
      type = kFirstType;
    } else if (end) {
      type = kLastType;
    } else {
      type = kMiddleType;
    }
    char* head_buffer = dma_buffer_ + data_wait_write_size_;
    head_buffer[4] = static_cast<char>(fragment_length & 0xff);
    head_buffer[5] = static_cast<char>(fragment_length >> 8);
    head_buffer[6] = static_cast<char>(type);
    uint32_t crc = crc32c::Extend(type_crc_[type], ptr, fragment_length);
    crc = crc32c::Mask(crc);
    EncodeFixed32(head_buffer, crc);

    data_wait_write_size_ += 7;

    rte_memcpy(dma_buffer_ + data_wait_write_size_, ptr, fragment_length);

    data_wait_write_size_ += fragment_length;

    ptr += fragment_length;
    left -= fragment_length;
    begin = false;
  } while (left > 0);
  return Status::OK();
}

Status Writer::AddRecord(const Slice& slice) {
  const char* ptr = slice.data();
  size_t left = slice.size();

  // Fragment the record if necessary and emit it.  Note that if slice
  // is empty, we still want to iterate once to emit a single
  // zero-length record
  Status s;
  bool begin = true;
  do {  // NOLINT
    const int leftover = kBlockSize - block_offset_;
    assert(leftover >= 0);
    if (leftover < kHeaderSize) {
      // Switch to a new block
      if (leftover > 0) {
        // Fill the trailer (literal below relies on kHeaderSize being 7)
        static_assert(kHeaderSize == 7, "header size error");  // NOLINT
        s = dest_->Append(Slice("\x00\x00\x00\x00\x00\x00", leftover));
        if (!s.ok()) return s;
      }
      block_offset_ = 0;
    }

    // Invariant: we never leave < kHeaderSize bytes in a block.
    assert(kBlockSize - block_offset_ - kHeaderSize >= 0);

    const size_t avail = kBlockSize - block_offset_ - kHeaderSize;
    const size_t fragment_length = (left < avail) ? left : avail;

    RecordType type;
    const bool end = (left == fragment_length);
    if (begin && end) {
      type = kFullType;
    } else if (begin) {
      type = kFirstType;
    } else if (end) {
      type = kLastType;
    } else {
      type = kMiddleType;
    }

    s = EmitPhysicalRecord(type, ptr, fragment_length);
    ptr += fragment_length;
    left -= fragment_length;
    begin = false;
  } while (s.ok() && left > 0);
  return s;
}

Status Writer::EmitPhysicalRecord(RecordType t, const char* ptr,
                                  size_t length) {
  assert(length <= 0xffff);  // Must fit in two bytes
  assert(block_offset_ + kHeaderSize + length <= kBlockSize);

  // Format the header
  char* buf = new char[kHeaderSize + length];
  buf[4] = static_cast<char>(length & 0xff);
  buf[5] = static_cast<char>(length >> 8);
  buf[6] = static_cast<char>(t);

  // Compute the crc of the record type and the payload.
  uint32_t crc = crc32c::Extend(type_crc_[t], ptr, length);
  crc = crc32c::Mask(crc);  // Adjust for storage
  EncodeFixed32(buf, crc);

  memcpy(buf + kHeaderSize, ptr, length);
  Status s = dest_->Append(Slice(buf, kHeaderSize + length));

  if (s.ok()) {
    s = dest_->Flush();
  }

  delete[] buf;

  block_offset_ += kHeaderSize + length;
  return s;
}

my_signal::MySignal* Writer::RegisterSubSignal() {
  return dest_->RegisterSubSignal();
}

my_signal::MySignal* Writer::GetThisSignal() { return dest_->GetThisSignal(); }

}  // namespace leveldb::log
