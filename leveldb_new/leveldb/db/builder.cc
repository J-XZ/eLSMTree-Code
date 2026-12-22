// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/builder.h"
#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/replica_slot_owner.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_client.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/table_builder.h"
#include "leveldb/table_builder_async.h"
#include "util/mutexlock.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include <cassert>
#include <chrono>
#include <memory>
#include <string>
#include <vector>

namespace leveldb {

Status BuildTable(const std::string& dbname, Env* env, const Options& options,
                  TableCache* table_cache, Iterator* iter, FileMetaData* meta) {
  Status s;
  meta->file_size = 0;
  iter->SeekToFirst();

  std::string fname = TableFileName(dbname, meta->number);
  if (iter->Valid()) {
    WritableFile* file{};
    s = env->NewWritableFile(fname, &file);
    if (!s.ok()) {
      return s;
    }

    auto* builder = new TableBuilder(options, file);
    meta->smallest.DecodeFrom(iter->key());
    Slice key;
    for (; iter->Valid(); iter->Next()) {
      key = iter->key();
      builder->Add(key, iter->value());
    }
    if (!key.empty()) {
      meta->largest.DecodeFrom(key);
    }

    // Finish and check for builder errors
    s = builder->Finish(true);
    if (s.ok()) {
      meta->file_size = builder->FileSize();
      assert(meta->file_size > 0);
    }
    delete builder;

    // Finish and check for file errors
    if (s.ok()) {
      s = file->Sync();
    }
    if (s.ok()) {
      s = file->Close();
    }
    delete file;
    file = nullptr;

    if (s.ok()) {
      // Verify that the table is usable
      Iterator* it = table_cache->NewIterator(ReadOptions(), meta->number,
                                              meta->file_size, nullptr, env);
      s = it->status();
      delete it;
    }
  }

  // Check for input iterator errors
  if (!iter->status().ok()) {
    s = iter->status();
  }

  if (s.ok() && meta->file_size > 0) {
    // Keep it
  } else {
    env->RemoveFile(fname);
  }
  return s;
}

Status BuildTableWithSplitDataBlockPool(const std::string& db_name, Env* env,
                                        const Options& options,
                                        TableCache* table_cache, Iterator* iter,
                                        FileMetaData* meta) {
  Status s;
  meta->file_size = 0;
  iter->SeekToFirst();

  std::string fname = TableFileNameEasy(db_name, meta->number);
  std::unique_ptr<TableBuilderAsyncWithDataBlockPool> builder;
  auto rollback = [&](int slot, Status removed) {
    if (!builder) return;
    const auto status = builder->RollbackFlush(slot, removed);
    if (!status.ok()) s = status;
  };
  bool created_file = false;
  int file_slot = -1;
  const bool deferred = env->SupportsDeferredBlobPublish();
  if (iter->Valid()) {
    std::vector<DBImpl::SlotOwnerPeer> copy_peers;
    std::vector<DBImpl::ComputePeer> executors;
    uint32_t self_compute_id = 0;
    uint64_t config_epoch = 0;
    if (table_cache != nullptr && table_cache->owner_ != nullptr) {
      MutexLock lock(&table_cache->owner_->mutex_);
      std::shared_ptr<const DBImpl::SlotOwners> owners;
      executors =
          *table_cache->owner_->SnapshotExecutorPeers(&config_epoch, &owners);
      const int copy_n = CopyRpcFanout(owners->size());
      copy_peers.assign(owners->begin(), owners->begin() + copy_n);
      self_compute_id =
          table_cache->owner_->self_compute_id_.load(std::memory_order_relaxed);
    }
    const size_t copy_n = copy_peers.size();
    std::vector<std::unique_ptr<WritableFile>> copy_file_list;
    copy_file_list.reserve(copy_n);

    std::vector<std::unique_ptr<
        AsyncClientCallBaseWithType<MakeAndRegisterWritableFilePbReply>>>
        grpc_wait_list(copy_n);
    // CQ thread CallBack()s the tag. Destroying unique_ptr before Wait is UAF
    // (s8_29: freeze CreateFile fail jumped into vtable for CreateFilePbReply).
    struct WaitCopyRegisters {
      decltype(grpc_wait_list)& calls;
      ~WaitCopyRegisters() {
        for (auto& t : calls) {
          if (t) {
            t->Wait();
          }
        }
      }
      void CancelAll() {
        for (auto& t : calls) {
          if (t) {
            t->TryCancel();
          }
        }
      }
    } wait_copy_registers{grpc_wait_list};
    MakeAndRegisterWritableFilePbArg arg;
    arg.set_file_name(fname);
    arg.set_num(meta->number);
    if (copy_n != 0) {
      spdk_env::SetBlobfsWriter(&arg,
                                table_cache->owner_->LocalProcessIdentity());
    }
    std::vector<MakeAndRegisterWritableFilePbArg> peer_args(copy_n, arg);
    std::vector<spdk_env::BlobfsDistributedFileMeta> registered_copies(copy_n);
    auto decode_reply = [&](size_t i,
                            const MakeAndRegisterWritableFilePbReply& reply) {
      auto& registered = registered_copies[i];
      if (reply.which_copy() != copy_peers[i].slot) return;
      spdk_env::BlobfsDistributedFileMetaPb2BlobfsDistributedFileMeta(
          reply, &registered);
    };
    auto register_local = [&](size_t i) {
      MakeAndRegisterWritableFilePbReply reply;
      table_cache->owner_->RegisterReplicaFlushFile(peer_args[i], &reply);
      decode_reply(i, reply);
    };
    auto finish_remote = [&](size_t i) {
      auto call = std::move(grpc_wait_list[i]);
      if (!call) return;
      call->Wait();
      if (call->GetStatus()->ok()) decode_reply(i, call->GetReplyConstRef());
    };
    auto cleanup_registered_copy_slots = [&] {
      for (size_t i = 0; i < copy_n; ++i) {
        auto& registered = registered_copies[i];
        if (!registered.HasCompleteBlobfsMeta()) continue;
        const int slot = copy_peers[i].slot;
        const bool published = registered.GetZkVersion() >= 0;
        const auto removed = published ? env->RemoveFile(fname, slot)
                                       : env->RemoveDeferredBlob(registered);
        if (removed.ok() || removed.IsNotFound()) {
          if (auto owner = table_cache->owner_->GetReplicaSlotOwner(slot))
            owner->UnregisterPendingOutput(meta->number);
        }
        rollback(slot, removed);
        registered.Clear();
      }
    };
    auto cancel_and_clean_copy_files = [&] {
      wait_copy_registers.CancelAll();
      for (size_t i = 0; i < copy_n; ++i) {
        finish_remote(i);
      }
      cleanup_registered_copy_slots();
    };

    for (size_t i = 0; i < copy_n; ++i) {
      const int target_slot = copy_peers[i].slot;
      const int executor_idx = ReplicaPlacement::SstExecutorIndex(
          meta->number, target_slot, static_cast<int>(executors.size()));
      peer_args[i].set_target_slot(target_slot);
      peer_args[i].set_owner_epoch(copy_peers[i].owner_epoch);
      peer_args[i].set_config_epoch(config_epoch);
      if (executor_idx < 0 ||
          executors[static_cast<size_t>(executor_idx)].node_id ==
              self_compute_id) {
        continue;
      }
      auto* this_client = executors[static_cast<size_t>(executor_idx)].client;
      if (this_client == nullptr) {
        s = Status::IOError(fname, "copy executor client missing");
        break;
      }
      XzGrpcAttemptOptions opts;
      opts.deadline = std::chrono::system_clock::now() +
                      std::chrono::milliseconds(
                          spdk_env::kBlobfsProxyCopyRegisterDeadlineMs);
      auto t = this_client->CallAsync<MakeAndRegisterWritableFilePbArg,
                                      MakeAndRegisterWritableFilePbReply>(
          &XzxzServiceTest::Stub::PrepareAsyncMakeAndRegisterWritableFilePb,
          peer_args[i], nullptr, nullptr, opts);
      grpc_wait_list[i] = std::move(t);
    }
    if (!s.ok()) {
      cancel_and_clean_copy_files();
      return s;
    }

    WritableFile* file = nullptr;
    s = env->NewWritableFileWithEasyFileName(fname, &file, 0, true);
    if (!s.ok() || file == nullptr) {
      cancel_and_clean_copy_files();
      return s.ok() ? Status::IOError(fname, "null writable file") : s;
    }
    created_file = true;
    file->SetDeferPublishToBatch(deferred);
    if (auto* blob = file->GetBlobMeta()) {
      file_slot = blob->GetWhichCopy();
    }
    for (size_t i = 0; i < copy_n; ++i) {
      if (!grpc_wait_list[i]) register_local(i);
    }

    for (size_t i = 0; i < copy_n; ++i) {
      if (file_slot == copy_peers[i].slot) {
        s = Status::IOError(fname,
                            "storage changed while opening flush output");
        break;
      }
      finish_remote(i);
      auto& registered = registered_copies[i];
      if (!registered.HasCompleteBlobfsMeta()) {
        std::shared_ptr<const DBImpl::SlotOwners> fresh_owners;
        uint64_t fresh_epoch = 0;
        table_cache->owner_->SnapshotExecutorPeers(&fresh_epoch, &fresh_owners);
        for (const auto& peer : *fresh_owners) {
          if (peer.slot == copy_peers[i].slot) {
            peer_args[i].set_config_epoch(fresh_epoch);
            peer_args[i].set_owner_epoch(peer.owner_epoch);
            register_local(i);
            break;
          }
        }
      }
      if (!registered.HasCompleteBlobfsMeta()) {
        s = Status::IOError(fname, "copy MakeAndRegister incomplete meta");
        break;
      }
      auto copy_file_meta = registered;

      WritableFile* copy_file = nullptr;
      s = env->NewWritableFile(&copy_file_meta, &copy_file);
      if (!s.ok() || copy_file == nullptr) {
        if (s.ok()) {
          s = Status::IOError(fname, "null copy writable file");
        }
        break;
      }
      copy_file->SetDeferPublishToBatch(deferred);
      copy_file_list.emplace_back(copy_file);
    }

    if (s.ok()) {
      builder = std::make_unique<TableBuilderAsyncWithDataBlockPool>(
          options, file, &copy_file_list);
      builder->env = env;

      meta->smallest.DecodeFrom(iter->key());
      Slice key;
      for (; iter->Valid(); iter->Next()) {
        key = iter->key();
        auto v = iter->value();
        builder->Add(key, v);
      }
      if (!key.empty()) {
        meta->largest.DecodeFrom(key);
      }

      s = builder->Finish(true);
      if (s.ok()) {
        meta->file_size = builder->FileSize();

#ifdef GET_FLUSH_DATA_SIZE
        thread_safe_print::ThreadSafePrintLine(
            "level_main_flushSize:", 0,
            builder->four_kb_datablock_cnt * spdk_env::kBytesPerKB * 4 +
                meta->file_size);
        thread_safe_print::ThreadSafePrintLine("level_main_flushCnt:", 0, 1);
#endif

        assert(meta->file_size > 0);
      }
      if (s.ok()) s = iter->status();
      if (s.ok()) s = file->Sync();
      for (auto& copy_file : copy_file_list) {
        if (s.ok()) s = copy_file->Sync();
      }
      if (s.ok() && deferred) {
        std::vector<spdk_env::BlobfsDistributedFileMeta*> publish;
        publish.reserve(1 + copy_file_list.size());
        publish.push_back(file->GetBlobMeta());
        for (auto& copy_file : copy_file_list) {
          publish.push_back(copy_file->GetBlobMeta());
        }
        s = env->PublishFileMetasBatch(publish);
      }
    }
    if (!s.ok()) {
      for (size_t i = 0; i < copy_file_list.size(); ++i) {
        copy_file_list[i]->Close();
        if (deferred) registered_copies[i] = *copy_file_list[i]->GetBlobMeta();
      }
      cancel_and_clean_copy_files();
      if (deferred) {
        file->Close();
        const auto* blob = file->GetBlobMeta();
        if (blob->GetZkVersion() < 0 && blob->HasCompleteBlobfsMeta()) {
          rollback(file_slot, env->RemoveDeferredBlob(*blob));
          created_file = false;
        }
      }
    } else {
      s = file->Close();
      for (auto& copy_file : copy_file_list) {
        const auto closed = copy_file->Close();
        if (s.ok()) s = closed;
      }
      if (!s.ok()) {
        for (auto& registered : registered_copies) registered.SetZkVersion(0);
        cleanup_registered_copy_slots();
      }
    }
    delete file;
    copy_file_list.clear();
  }

  if (!iter->status().ok()) {
    s = iter->status();
  }

  if (!s.ok()) {
    meta->file_size = 0;
    if (created_file) {
      if (file_slot < 0) {
        env->RemoveFile(fname);
      } else {
        rollback(file_slot, env->RemoveFile(fname, file_slot));
      }
    }
  }
  return s;
}

}  // namespace leveldb
