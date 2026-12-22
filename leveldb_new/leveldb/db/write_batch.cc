// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// WriteBatch::rep_ :=
//    sequence: fixed64
//    count: fixed32
//    data: record[count]
// record :=
//    kTypeValue varstring varstring         |
//    kTypeDeletion varstring
// varstring :=
//    len: varint32
//    data: uint8[len]

#include "leveldb/write_batch.h"

#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/write_batch_internal.h"
#include "leveldb/db.h"
#include "util/coding.h"

namespace leveldb {

// WriteBatch header has an 8-byte sequence number followed by a 4-byte count.
static const size_t kHeader = 12;

WriteBatch::WriteBatch() { Clear(); }

WriteBatch::~WriteBatch() = default;

WriteBatch::Handler::~Handler() = default;

void WriteBatch::Clear() {
  rep_.clear();
  rep_.resize(kHeader);
}

size_t WriteBatch::ApproximateSize() const { return rep_.size(); }

Status WriteBatch::Iterate(Handler* handler) const {
  Slice input(rep_);
  if (input.size() < kHeader) {
    return Status::Corruption("malformed WriteBatch (too small)");
  }

  input.remove_prefix(kHeader);
  Slice key, value;
  int found = 0;
  while (!input.empty()) {
    found++;
    char tag = input[0];
    input.remove_prefix(1);
    switch (tag) {
      case kTypeValue:
        if (GetLengthPrefixedSlice(&input, &key) &&
            GetLengthPrefixedSlice(&input, &value)) {
          handler->Put(key, value);
        } else {
          return Status::Corruption("bad WriteBatch Put");
        }
        break;
      case kTypeDeletion:
        if (GetLengthPrefixedSlice(&input, &key)) {
          handler->Delete(key);
        } else {
          return Status::Corruption("bad WriteBatch Delete");
        }
        break;
      default:
        return Status::Corruption("unknown WriteBatch tag");
    }
  }
  if (found != WriteBatchInternal::Count(this)) {
    return Status::Corruption("WriteBatch has wrong count");
  } else {
    return Status::OK();
  }
}

int WriteBatchInternal::Count(const WriteBatch* b) {
  return DecodeFixed32(b->rep_.data() + 8);
}

void WriteBatchInternal::SetCount(WriteBatch* b, int n) {
  EncodeFixed32(&b->rep_[8], n);
}

SequenceNumber WriteBatchInternal::Sequence(const WriteBatch* b) {
  return SequenceNumber(DecodeFixed64(b->rep_.data()));
}

void WriteBatchInternal::SetSequence(WriteBatch* b, SequenceNumber seq) {
  EncodeFixed64(&b->rep_[0], seq);
}

void WriteBatch::Put(const Slice& key, const Slice& value) {
  WriteBatchInternal::SetCount(this, WriteBatchInternal::Count(this) + 1);
  rep_.push_back(static_cast<char>(kTypeValue));
  PutLengthPrefixedSlice(&rep_, key);
  PutLengthPrefixedSlice(&rep_, value);
}

void WriteBatch::Delete(const Slice& key) {
  WriteBatchInternal::SetCount(this, WriteBatchInternal::Count(this) + 1);
  rep_.push_back(static_cast<char>(kTypeDeletion));
  PutLengthPrefixedSlice(&rep_, key);
}

void WriteBatch::Append(const WriteBatch& source) {
  WriteBatchInternal::Append(this, &source);
}

namespace {
class MemTableInserter : public WriteBatch::Handler {
 public:
  SequenceNumber sequence_;
  MemTable* mem_;

  void Put(const Slice& key, const Slice& value) override {
    mem_->Add(sequence_, kTypeValue, key, value);
    sequence_++;
  }
  void Delete(const Slice& key) override {
    mem_->Add(sequence_, kTypeDeletion, key, Slice());
    sequence_++;
  }
};
}  // namespace

Status WriteBatchInternal::InsertInto(const WriteBatch* b, MemTable* memtable) {
  MemTableInserter inserter;
  inserter.sequence_ = WriteBatchInternal::Sequence(b);
  inserter.mem_ = memtable;
  return b->Iterate(&inserter);
}

namespace {

Status ScanConcatenatedBatches(const Slice& blob, MemTable* memtable,
                               uint64_t* max_sequence) {
  Slice in(blob);
  WriteBatch batch;
  while (!in.empty()) {
    if (in.size() < kHeader) {
      return Status::Corruption("truncated replica WriteBatch header");
    }
    const uint64_t seq = DecodeFixed64(in.data());
    const uint32_t count = DecodeFixed32(in.data() + 8);
    if (count > 0) {
      if (seq > kMaxSequenceNumber ||
          static_cast<uint64_t>(count - 1) > kMaxSequenceNumber - seq) {
        return Status::Corruption("invalid replica WriteBatch sequence");
      }
      if (max_sequence != nullptr) {
        *max_sequence = std::max(*max_sequence, seq + count - 1);
      }
    }
    Slice scan(in);
    scan.remove_prefix(kHeader);
    for (uint32_t i = 0; i < count; i++) {
      if (scan.empty()) {
        return Status::Corruption("truncated replica WriteBatch");
      }
      const char tag = scan[0];
      scan.remove_prefix(1);
      Slice key, value;
      bool ok = false;
      if (tag == kTypeValue) {
        ok = GetLengthPrefixedSlice(&scan, &key) &&
             GetLengthPrefixedSlice(&scan, &value);
      } else if (tag == kTypeDeletion) {
        ok = GetLengthPrefixedSlice(&scan, &key);
      }
      if (!ok) {
        return Status::Corruption("bad replica WriteBatch record");
      }
    }
    const size_t n = in.size() - scan.size();
    if (memtable != nullptr) {
      WriteBatchInternal::SetContents(&batch, Slice(in.data(), n));
      const Status s = WriteBatchInternal::InsertInto(&batch, memtable);
      if (!s.ok()) return s;
    }
    in.remove_prefix(n);
  }
  return Status::OK();
}

}  // namespace

Status WriteBatchInternal::ValidateConcatenated(const Slice& blob) {
  if (blob.empty())
    return Status::Corruption("empty replica WriteBatch flight");
  return ScanConcatenatedBatches(blob, nullptr, nullptr);
}

Status WriteBatchInternal::MaxSequenceConcatenated(const Slice& blob,
                                                   uint64_t* max_sequence) {
  return ScanConcatenatedBatches(blob, nullptr, max_sequence);
}

Status WriteBatchInternal::InsertConcatenated(const Slice& blob,
                                              MemTable* memtable,
                                              uint64_t* max_sequence) {
  return ScanConcatenatedBatches(blob, memtable, max_sequence);
}

void WriteBatchInternal::SetContents(WriteBatch* b, const Slice& contents) {
  assert(contents.size() >= kHeader);
  b->rep_.assign(contents.data(), contents.size());
}

void WriteBatchInternal::Append(WriteBatch* dst, const WriteBatch* src) {
  SetCount(dst, Count(dst) + Count(src));
  assert(src->rep_.size() >= kHeader);
  dst->rep_.append(src->rep_.data() + kHeader, src->rep_.size() - kHeader);
}

}  // namespace leveldb
