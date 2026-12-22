// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "table/two_level_iterator.h"
#include "db/db_impl.h"

#include "leveldb/iterator.h"
#include "leveldb/table.h"
#include "table/block.h"
#include "table/format.h"

namespace leveldb {

TwoLevelIterator::TwoLevelIterator(Iterator* index_iter,
                                   BlockFunction block_function, void* arg,
                                   const ReadOptions& options, DBImpl* owner,
                                   Env* env, int storage_slot,
                                   const Comparator* comparator)
    : block_function_(block_function),
      arg_(arg),
      options_(options),
      owner_(owner),
      env_(env),
      storage_slot_(storage_slot),
      comparator_(comparator),
      index_iter_(index_iter),
      data_iter_(nullptr) {}

TwoLevelIterator::~TwoLevelIterator() = default;

void TwoLevelIterator::Seek(const Slice& target) {
  index_iter_.Seek(target);
  InitDataBlock();
  if (data_iter_.iter() != nullptr) data_iter_.Seek(target);
  SkipEmptyDataBlocksForward();
}

void TwoLevelIterator::SeekToFirst() {
  if (!is_table_iterator) {
    index_iter_.SeekToFirst();
    InitDataBlock();
    if (data_iter_.iter() != nullptr) data_iter_.SeekToFirst();
    SkipEmptyDataBlocksForward();
  } else {
    if (ScanIt != nullptr) {
      SaveError(ScanIt->status());
      ScanIt.reset();
    }
    blocks.clear();
    SetDataIterator(nullptr);
    index_iter_.SeekToFirst();

    auto* it = index_iter_.iter();
    while (it->Valid()) {
      Slice v = it->value();
      uint32_t block_cnt = 0;
      GetVarint32(&v, &block_cnt);
      blocks.emplace_back();
      for (int i = 0; i < block_cnt; ++i) {
        uint64_t offset = 0;
        uint32_t size = 0;
        GetVarint64(&v, &offset);
        GetVarint32(&v, &size);
        blocks.back().offset.push_back(offset);
        blocks.back().size.push_back(size);
      }
      it->Next();
    }

    auto prefetch = std::make_unique<DataBlockIteratorWithXzDk>(
        &blocks, &owner_->xzdk, env_, owner_, storage_slot_);
    if (!prefetch->Ok()) {
      const auto st = prefetch->status();
      SaveError(st.ok() ? Status::IOError("xzdk prefetch init failed") : st);
      return;
    }

    ScanIt = std::make_unique<TwoLevelIterator>(
        prefetch.release(),
        [](void* arg, const ReadOptions&, const Slice& args) -> Iterator* {
          const char* block_data_from_dma_buffer = args.data();
          uint64_t block_size = args.size();

          BlockContents bc;
          bc.cachable = false;
          bc.heap_allocated = false;
          bc.data = Slice{block_data_from_dma_buffer, block_size};

          auto* block = new Block(bc);
          auto* comparator = static_cast<const Comparator*>(arg);
          auto* iterator = block->NewIterator(comparator);
          iterator->RegisterCleanup(
              [](void* arg1, void* /*arg2*/) {
                auto* block = static_cast<Block*>(arg1);
                delete block;
              },
              block, nullptr);

          return iterator;
        },
        const_cast<Comparator*>(comparator_), options_, owner_, env_,
        storage_slot_, comparator_);
    ScanIt->SeekToFirst();
  }
}

void TwoLevelIterator::SeekToLast() {
  index_iter_.SeekToLast();
  InitDataBlock();
  if (data_iter_.iter() != nullptr) data_iter_.SeekToLast();
  SkipEmptyDataBlocksBackward();
}

void TwoLevelIterator::Next() {
  if (ScanIt == nullptr) {
    assert(Valid());
    data_iter_.Next();
    SkipEmptyDataBlocksForward();
  } else {
    ScanIt->Next();
  }
}

void TwoLevelIterator::Prev() {
  assert(Valid());
  data_iter_.Prev();
  SkipEmptyDataBlocksBackward();
}

void TwoLevelIterator::SkipEmptyDataBlocksForward() {
  while (data_iter_.iter() == nullptr || !data_iter_.Valid()) {
    // Move to next block
    if (!index_iter_.Valid()) {
      SetDataIterator(nullptr);
      return;
    }
    index_iter_.Next();
    InitDataBlock();
    if (data_iter_.iter() != nullptr) data_iter_.SeekToFirst();
  }
}

void TwoLevelIterator::SkipEmptyDataBlocksBackward() {
  while (data_iter_.iter() == nullptr || !data_iter_.Valid()) {
    // Move to next block
    if (!index_iter_.Valid()) {
      SetDataIterator(nullptr);
      return;
    }
    index_iter_.Prev();
    InitDataBlock();
    if (data_iter_.iter() != nullptr) data_iter_.SeekToLast();
  }
}

void TwoLevelIterator::SetDataIterator(Iterator* data_iter) {
  if (data_iter_.iter() != nullptr) SaveError(data_iter_.status());
  data_iter_.Set(data_iter);
}

void TwoLevelIterator::InitDataBlock() {
  if (!index_iter_.Valid()) {
    SetDataIterator(nullptr);
  } else {
    Slice handle = index_iter_.value();
    if (!index_iter_.status().ok()) {
      SaveError(index_iter_.status());
      SetDataIterator(nullptr);
      return;
    }
    if (handle.empty()) {
      SetDataIterator(nullptr);
      return;
    }
    if (data_iter_.iter() != nullptr &&
        handle.compare(data_block_handle_) == 0) {
      // data_iter_ is already constructed with this iterator, so
      // no need to change anything
    } else {
      Iterator* iter = (*block_function_)(arg_, options_, handle);
      data_block_handle_.assign(handle.data(), handle.size());
      SetDataIterator(iter);
    }
  }
}

Iterator* NewTwoLevelIterator(Iterator* index_iter,
                              TwoLevelIterator::BlockFunction block_function,
                              void* arg, const ReadOptions& options,
                              DBImpl* owner, Env* env, int storage_slot,
                              const Comparator* comparator,
                              bool is_table_iterator) {
  auto* ret = new TwoLevelIterator(index_iter, block_function, arg, options,
                                   owner, env, storage_slot, comparator);

  ret->is_table_iterator = is_table_iterator;
  return ret;
}

}  // namespace leveldb
