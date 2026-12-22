// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_TABLE_TWO_LEVEL_ITERATOR_H_
#define STORAGE_LEVELDB_TABLE_TWO_LEVEL_ITERATOR_H_

#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "table/iterator_wrapper.h"
#include "db/subcompact_io_tune.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_while_thread.h"
#include "my_signal.h"

namespace leveldb {

class Comparator;
class DBImpl;
class L0BloomBitmap;
struct L0BloomHolder;

// Return a new two level iterator.  A two-level iterator contains an
// index iterator whose values point to a sequence of blocks where
// each block is itself a sequence of key,value pairs.  The returned
// two-level iterator yields the concatenation of all key/value pairs
// in the sequence of blocks.  Takes ownership of "index_iter" and
// will delete it when no longer needed.
//
// Uses a supplied function to convert an index_iter value into
// an iterator over the contents of the corresponding block.
Iterator* NewTwoLevelIterator(
    Iterator* index_iter,
    Iterator* (*block_function)(void* arg, const ReadOptions& options,
                                const Slice& index_value),
    void* arg, const ReadOptions& options, DBImpl* owner, Env* env,
    int storage_slot, const Comparator* comparator,
    bool is_table_iterator = false);

class DataBlockMetaLight {
 public:
  std::vector<uint64_t> offset;
  std::vector<uint64_t> size;
};

class TwoLevelIterator : public Iterator {
 public:
  using BlockFunction = Iterator* (*)(void*, const ReadOptions&, const Slice&);

  TwoLevelIterator(Iterator* index_iter, BlockFunction block_function,
                   void* arg, const ReadOptions& options, DBImpl* owner,
                   Env* env, int storage_slot, const Comparator* comparator);

  ~TwoLevelIterator() override;

  void Seek(const Slice& target) override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Next() override;
  void Prev() override;

  [[nodiscard]] bool Valid() const override {
    if (ScanIt != nullptr) {
      return ScanIt->Valid();
    }
    return data_iter_.Valid();
  }

  [[nodiscard]] Slice key() const override {
    if (ScanIt != nullptr) {
      return ScanIt->key();
    }

    assert(Valid());
    return data_iter_.key();
  }

  Slice value() override {
    if (ScanIt != nullptr) {
      return ScanIt->value();
    }

    assert(Valid());
    return data_iter_.value();
  }

  [[nodiscard]] Status status() const override {
    // It'd be nice if status() returned a const Status& instead of a Status
    if (!index_iter_.status().ok()) {
      return index_iter_.status();
    } else if (data_iter_.iter() != nullptr && !data_iter_.status().ok()) {
      return data_iter_.status();
    }
    if (ScanIt != nullptr) {
      auto scan_status = ScanIt->status();
      if (!scan_status.ok()) {
        return scan_status;
      }
    }
    return status_;
  }

  bool is_table_iterator = false;

 private:
  friend class TwoLevelIteratorScanTest;

  std::vector<DataBlockMetaLight> blocks;
  std::unique_ptr<Iterator> ScanIt;

  void SaveError(const Status& s) {
    if (status_.ok() && !s.ok()) status_ = s;
  }
  void SkipEmptyDataBlocksForward();
  void SkipEmptyDataBlocksBackward();
  void SetDataIterator(Iterator* data_iter);
  void InitDataBlock();

  BlockFunction block_function_;
  void* arg_;
  const ReadOptions options_;
  DBImpl* const owner_;
  Env* const env_;
  const int storage_slot_;
  const Comparator* const comparator_;
  Status status_;
  IteratorWrapper index_iter_;
  IteratorWrapper data_iter_;  // May be nullptr
  // If data_iter_ is non-null, then "data_block_handle_" holds the
  // "index_value" passed to block_function_ to create the data_iter_.
  std::string data_block_handle_;
};

class DataBlockMeta {
 public:
  std::vector<uint64_t> offset;
  std::vector<uint64_t> size;
  std::string min_internal_key;
  std::string max_internal_key;
  uint64_t source_file_number = 0;
  std::shared_ptr<const L0BloomHolder> source_bloom;
  std::shared_ptr<const L0BloomBitmap> rewritten_bloom;
};

class DataBlockIteratorWithXzDk : public Iterator {
 public:
  DataBlockIteratorWithXzDk(std::vector<DataBlockMetaLight>* data_blocks,
                            spdk_env::XzDK* xzdk, Env* env, DBImpl* owner,
                            int storage_slot = -1);

  ~DataBlockIteratorWithXzDk() override;

  [[nodiscard]] bool Valid() const override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void Seek(const Slice& /*target*/) override;
  void Next() override;
  void Prev() override;
  [[nodiscard]] Slice key() const override;

  [[nodiscard]] Slice value() override;

  std::deque<std::pair<int, std::unique_ptr<char[]>>> tmp_buffers_;

  [[nodiscard]] Status status() const override { return status_; }

  int index = 0;

  std::map<std::string, std::vector<spdk_env::ReadTask>> read_tasks;
  std::map<std::string, size_t> pack_cursor_;
  std::map<std::string, spdk_env::XzDKClient*> node_clients_;
  struct SegmentCoord {
    int logical = 0;
    uint32_t ordinal = 0;
  };
  std::map<my_signal::MySignal*, SegmentCoord> sub_to_coord_;
  std::vector<uint32_t> logical_phys_need_;
  std::vector<uint32_t> logical_phys_have_;
  int who_am_i_ = 0;
  // Opt8: one DMA region per ReadBlocks window instead of one whole-file
  // buffer per storage node. First RPC can issue after the first window's
  // MR, not after registering every input block.
  struct ReadCommand {
    ReadCommand(spdk_env::XzDK* xzdk, spdk_env::XzDKClient::Memory memory,
                spdk_env::XzDKClient* client,
                const std::shared_ptr<my_signal::MySignal>& signals)
        : xzdk(xzdk), memory(memory), client(client), signals(signals) {}
    ~ReadCommand() { xzdk->FreeMemory(memory); }

    void FailNotify() const;

    spdk_env::XzDK* xzdk;
    spdk_env::XzDKClient::Memory memory;
    spdk_env::XzDKClient* client;
    std::weak_ptr<my_signal::MySignal> signals;
    std::atomic<bool> send_done{false};
  };
  struct PackedWindow {
    spdk_env::XzDKClient::Memory data_mem{};
    std::shared_ptr<ReadCommand> command;
    std::vector<int> logicals;
    int max_logical = -1;
    bool data_freed = false;
  };
  std::vector<PackedWindow> packed_windows_;
  size_t reclaim_cursor_ = 0;
  int packed_prefix_ = 0;

  std::shared_ptr<my_signal::MySignal> io_fail_sg_;
  std::vector<my_signal::MySignal*> signal_list;
  std::vector<bool> signal_list_waited;
  std::vector<bool> signal_list_completed_;

  std::vector<std::vector<uint64_t>> buffer_list;
  std::vector<std::vector<size_t>> memory_task_list;

  std::set<void*> sended_memory_tasks;
  std::mutex sended_memory_tasks_mutex;
  bool alloc_ok_ = true;
  Status status_;
  std::vector<std::pair<std::string, my_signal::MySignal*>> registered_waits_;
  std::vector<std::string> wait_ips_;

  [[nodiscard]] bool Ok() const { return alloc_ok_ && status_.ok(); }

  void SendMemoryTasksFor(int from, int cnt);
  // Pack DMA/command buffers for logical blocks through last_logical
  // (inclusive). Ctor only packs ctor_prefetch_windows; later windows
  // pack here from PrefetchAhead / value / dtor. No extra threads.
  bool EnsurePackedThrough(int last_logical);
  bool PackOneWindow(const std::string& which_block_device);
  void ReclaimConsumedWindows();
  // Issue packed windows from current index without Wait. Used so a
  // sibling file can keep I/O in flight while this iterator is blocked.
  void PrefetchAhead();
  void PrefetchSiblingsOnThread();
  // Register on the merge thread so PrefetchSiblings sees this iterator.
  // Ctor does not register: Attach after all round iterators exist on
  // the DoSubCompaction thread (XzDKClient is TLS).
  void AttachPrefetchOnThisThread();
  // Issue one already-packed ReadBlocks command. Used to start the first
  // RPC before the rest of the iterator's command buffers are packed.
  // SendMemoryTasksFor skips memories already recorded here.
  void SendOneReadCommand(const std::shared_ptr<ReadCommand>& command);

  std::vector<DataBlockMetaLight>* data_blocks;
  uint64_t data_block_cnt;
  spdk_env::XzDK* xzdk;
  Env* env;
  DBImpl* const owner_;

  // Prefetch window of 32 logical blocks (~120KiB). RPC size matches the
  // window. Tried max_read_batch=8 with this window: rrpc ~4x, zeros_mid
  // mean unchanged, median job dur worse — reverted. First RPC is still
  // issued as soon as that command is packed (SendOneReadCommand).
  // Ctor/value previously issued 2 / 1 windows (Opt3/Opt5). Opt6
  // (window/RPC=64): zeros_mid not improved — those only deepened the
  // current file. Median L1 1+10 jobs still hit 5–7ms Wait holes: the
  // next window was issued ~1ms before use. 1-sub best is
  // prefetch_windows=6 (kTune1Sub). 4-sub ctor/value windows come from
  // t_subcompact_io_tune (see db/subcompact_io_tune.h).
  int head_read_batch = 32;
  int max_read_batch = 32;
  int prefetch_windows = 6;
  int ctor_prefetch_windows = 6;
  bool prefetch_siblings_ = true;
  bool prefetch_listed_ = false;

  using TPT = std::map<char*, std::vector<my_signal::MySignal*>>;
  TEST_NVMEOF_RW_BK_W(
      //
      TPT memory_task_2_signals_map;
      //
  )
};
}  // namespace leveldb

#endif  // STORAGE_LEVELDB_TABLE_TWO_LEVEL_ITERATOR_H_
