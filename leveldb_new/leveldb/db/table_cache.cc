// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/table_cache.h"
#include "db/filename.h"
#include "distributed_env_util/blobfs_meta_latency.h"
#include "leveldb/env.h"
#include "leveldb/table.h"
#include "util/coding.h"
#include "thread_safe_printx.h"
#include <chrono>

namespace leveldb {

static void DeleteEntry(const Slice& key, void* value) {
  TableAndFile* tf = reinterpret_cast<TableAndFile*>(value);
  delete tf->table;
  delete tf->file;
  delete tf;
}

static void UnrefEntry(void* arg1, void* arg2) {
  Cache* cache = reinterpret_cast<Cache*>(arg1);
  Cache::Handle* h = reinterpret_cast<Cache::Handle*>(arg2);
  cache->Release(h);
}

TableCache::TableCache(const std::string& dbname, const Options& options,
                       int entries, DBImpl* owner)
    : env_(options.spdk_env),
      owner_(owner),
      dbname_(dbname),
      options_(options),
      cache_(NewLRUCache(entries)) {}

TableCache::~TableCache() { delete cache_; }

Status TableCache::FindTable(uint64_t file_number, uint64_t file_size,
                             Cache::Handle** handle, int storage_slot) {
  Status s;
#ifdef ELSMTREE_BLOB_META
  const bool track_meta =
      (env_ != nullptr && env_->SupportsDeferredBlobPublish());
#endif
  if (storage_slot < 0) storage_slot = env_->GetWhichCopy();
  char buf[sizeof(file_number) + sizeof(uint32_t)];
  EncodeFixed64(buf, file_number);
  EncodeFixed32(buf + sizeof(file_number), static_cast<uint32_t>(storage_slot));
  Slice key(buf, sizeof(buf));
#ifdef ELSMTREE_BLOB_META
  const bool record_meta = track_meta && storage_slot >= 0;
  const auto meta_t0 = record_meta ? std::chrono::steady_clock::now()
                                   : std::chrono::steady_clock::time_point{};
#endif
  *handle = cache_->Lookup(key);
  if (*handle == nullptr) {
    std::string fname = TableFileName(dbname_, file_number);
    RandomAccessFile* file = nullptr;
    Table* table = nullptr;
#ifdef ELSMTREE_BLOB_META
    {
      spdk_env::BlobMetaReadSuppressGuard guard;
      s = env_->NewRandomAccessFile(fname, &file, storage_slot);
    }
    if (record_meta) {
      const auto meta_t1 = std::chrono::steady_clock::now();
      const auto ns = spdk_env::BlobMetaElapsedNs(meta_t0, meta_t1);
      spdk_env::BlobMetaLatency::Get().RecordReadForCopy(storage_slot, ns,
                                                         false);
    }
#else
    s = env_->NewRandomAccessFile(fname, &file, storage_slot);
#endif
    if (s.ok()) {
      const uint64_t size = file_size == 0 ? file->GetSize() : file_size;
      s = Table::Open(options_, file, size, &table);
    }

    if (!s.ok()) {
      assert(table == nullptr);
      delete file;
      // We do not cache error results so that if the error is transient,
      // or somebody repairs the file, we recover automatically.
    } else {
      auto* tf = new TableAndFile;
      tf->file = file;
      tf->table = table;
      *handle = cache_->Insert(key, tf, 1, &DeleteEntry);
    }
#ifdef ELSMTREE_BLOB_META
  } else if (record_meta) {
    const auto meta_t1 = std::chrono::steady_clock::now();
    const auto ns = spdk_env::BlobMetaElapsedNs(meta_t0, meta_t1);
    spdk_env::BlobMetaLatency::Get().RecordReadForCopy(storage_slot, ns, true);
#endif
  }
  return s;
}

Iterator* TableCache::NewIndexBlockIterator(uint64_t file_number,
                                            uint64_t file_size, Status* s,
                                            int storage_slot,
                                            uint64_t* resolved_file_size) {
  Cache::Handle* handle = nullptr;
  *s = FindTable(file_number, file_size, &handle, storage_slot);
  if (!s->ok()) {
    return nullptr;
  }
  auto* entry = static_cast<TableAndFile*>(cache_->Value(handle));
  if (resolved_file_size != nullptr) {
    *resolved_file_size = entry->file->GetSize();
  }
  Iterator* it = entry->table->NewIteratorOfIndexBlock();
  it->RegisterCleanup(&UnrefEntry, cache_, handle);
  return it;
}

Iterator* TableCache::NewIterator(const ReadOptions& options,
                                  uint64_t file_number, uint64_t file_size,
                                  Table** tableptr, Env* env) {
  if (tableptr != nullptr) {
    *tableptr = nullptr;
  }

  Cache::Handle* handle = nullptr;
  Status s = FindTable(file_number, file_size, &handle);
  if (!s.ok()) {
    return NewErrorIterator(s);
  }

  Table* table = reinterpret_cast<TableAndFile*>(cache_->Value(handle))->table;

  Env* block_env = env != nullptr ? env : env_;
  Iterator* result = table->NewIterator(options, owner_, block_env);
  result->RegisterCleanup(&UnrefEntry, cache_, handle);

  if (tableptr != nullptr) {
    *tableptr = table;
  }

  return result;
}

// #define GET_TABLE_CACHE_GET_TIME

Status TableCache::Get(const ReadOptions& options, uint64_t file_number,
                       uint64_t file_size, const Slice& k, void* arg,
                       void (*handle_result)(void*, const Slice&,
                                             const Slice&)) {
#ifdef GET_TABLE_CACHE_GET_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

  Cache::Handle* handle = nullptr;

  Status s = FindTable(file_number, file_size, &handle);

  {
#ifdef GET_TABLE_CACHE_GET_TIME
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time);
    thread_safe_print::ThreadSafePrintLineToStdErr("FindTable: ",
                                                   duration.count());
    start_time = std::chrono::high_resolution_clock::now();
#endif
  }

  if (s.ok()) {
    Table* t = reinterpret_cast<TableAndFile*>(cache_->Value(handle))->table;
    s = t->InternalGet(options, k, arg, handle_result);
    {
#ifdef GET_TABLE_CACHE_GET_TIME
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          end_time - start_time);
      thread_safe_print::ThreadSafePrintLineToStdErr("SearchInTable: ",
                                                     duration.count());
      start_time = std::chrono::high_resolution_clock::now();
#endif
    }

    cache_->Release(handle);
  }
  return s;
}

void TableCache::EvictSlot(uint32_t slot) {
  cache_->EraseIf([slot](const Slice& key) {
    return key.size() == sizeof(uint64_t) + sizeof(uint32_t) &&
           DecodeFixed32(key.data() + sizeof(uint64_t)) == slot;
  });
}

void TableCache::Evict(uint64_t file_number) {
  char buf[sizeof(file_number) + sizeof(uint32_t)];
  EncodeFixed64(buf, file_number);
  EncodeFixed32(buf + sizeof(file_number),
                static_cast<uint32_t>(env_->GetWhichCopy()));
  cache_->Erase(Slice(buf, sizeof(buf)));
}

}  // namespace leveldb
