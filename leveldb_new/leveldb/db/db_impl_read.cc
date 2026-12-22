// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/db_iter.h"
#include "db/write_rpc_status.h"
#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/replica_slot_owner.h"
#include "db/table_cache.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "distributed_env_util/const_value.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/table.h"
#include "table/block.h"
#include "table/format.h"
#include "table/merger.h"
#include "table/two_level_iterator.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <gsl/assert>
#include <gsl/gsl>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

#ifdef GET_DETAIL_LEVEL_HIT_STAT
thread_local std::stringstream s_debug;
#endif

constexpr int SCAN_MAX_KEY_VALUE_CNT = 1024;

static bool IsLatestShardRead(const GetArg& request) {
  return !request.for_replica_slot() &&
         request.read_mode() == SHARD_READ_LATEST &&
         request.snapshot_sequence_number() == 0;
}

ShardRoutingDelta PointRejectionDelta(const ShardRoutingDelta& shard,
                                      uint32_t node, uint64_t generation,
                                      uint64_t target_epoch) {
  ShardRoutingDelta delta;
  delta.set_shard_epoch(shard.shard_epoch());
  delta.set_min_key_include(shard.min_key_include());
  delta.set_max_key_not_include(shard.max_key_not_include());
  delta.set_responding_node_id(node);
  delta.set_responding_boot_inc(ProcessBootInc());
  if (generation) {
    delta.set_target_generation(generation);
    delta.set_target_shard_epoch(target_epoch);
  }
  return delta;
}

std::optional<Status> WaitForShardOpen(ShardAdmission state) {
  if (state == ShardAdmission::kSealing) return std::nullopt;
  return Status::OK();
}

Status AdmitShardPoint(const ShardRoutingDelta* shard, uint64_t epoch,
                       const Slice& key) {
  if (!shard) return Status::UnavailableView("point shard is unavailable");
  if (epoch != shard->shard_epoch() ||
      !NContains(shard->min_key_include(), shard->max_key_not_include(), key)) {
    return Status::StaleShardEpoch("key or epoch is outside the current shard");
  }
  return Status::OK();
}

std::optional<Status> AdmitShardRange(ShardAdmission state,
                                      const ShardRoutingDelta* shard,
                                      uint64_t epoch,
                                      const RegisterIteratorArg& request) {
  if (state == ShardAdmission::kSealing) return std::nullopt;
  if (!shard) return Status::UnavailableView("iterator shard is unavailable");
  const auto& lower = request.min_key_include();
  const auto& upper = request.max_key_not_include();
  if (epoch != shard->shard_epoch() ||
      (request.has_min_key_include() &&
       !NContains(shard->min_key_include(), shard->max_key_not_include(),
                  lower)) ||
      (request.has_max_key_not_include() &&
       !shard->max_key_not_include().empty() &&
       (upper.empty() ||
        Slice(upper).compare(shard->max_key_not_include()) > 0)) ||
      (request.has_max_key_not_include() && !upper.empty() &&
       Slice(request.has_min_key_include() ? lower : shard->min_key_include())
               .compare(upper) >= 0)) {
    return Status::StaleShardEpoch(
        "iterator epoch or range is outside the current shard");
  }
  return Status::OK();
}

Status DBImpl::CheckHistoryReadLocked(uint32_t source, uint64_t epoch,
                                      uint64_t cutoff) {
  if (source != versions_->self_node_id_.load() || !history_shard_ ||
      epoch != history_shard_->shard_epoch() || cutoff != history_cutoff_) {
    return Status::StaleShardEpoch("historical shard view changed");
  }
  return Status::OK();
}

void DBImpl::ReclaimSessionLocked(uint64_t id, std::vector<void*>* cursors) {
  auto detached = rpc_objects_.TakeBySession(id, RpcObjectKind::kIterator);
  cursors->insert(cursors->end(), detached.begin(), detached.end());
  OwnerSnapshotPin::Reclaim(rpc_objects_, snapshots_, id);
  std::erase_if(snapshot_pin_attempts_,
                [id](const auto& item) { return item.first.first == id; });
  ReclaimRetiredSuperVersionsLocked();
}

void DBImpl::OwnerSnapshotPin::Reclaim(RpcObjectRegistry& objects,
                                       SnapshotList& snapshots, uint64_t id) {
  for (auto* raw : objects.TakeBySession(id, RpcObjectKind::kSnapshot)) {
    std::unique_ptr<OwnerSnapshotPin> pin(static_cast<OwnerSnapshotPin*>(raw));
    snapshots.Delete(pin->hold);
  }
}

bool DBImpl::TryRegisterIterator(const RegisterIteratorArg& request,
                                 RegisterIteratorReply* response) {
  MutexLock lock(&mutex_);
  Status status;
  uint64_t ceiling = kMaxSequenceNumber;
  std::string lower = request.min_key_include();
  std::string upper = request.max_key_not_include();
  const bool historical = request.read_mode() == SHARD_READ_HISTORY;
  const auto current = CurrentWriterContext();
  OwnerSnapshotPin* pin = nullptr;
  const ShardRoutingDelta* shard = current->shard.get();
  uint64_t epoch = request.shard_epoch();
  auto state = shard_admission_;
  if (external_calls_.Frozen() ||
      (request.external_session() &&
       !sessions_.Active(request.session_id(), SessionLeases::Clock::now()))) {
    status = Status::UnavailableView("iterator session expired");
  } else if (request.session_id() == 0) {
    status = Status::InvalidArgument("missing iterator session");
  } else if (request.has_snapshot_handle()) {
    ceiling = request.snapshot_sequence_number();
    status = !request.has_snapshot_sequence_number() ||
                     (!historical && request.read_mode() != SHARD_READ_SNAPSHOT)
                 ? Status::InvalidArgument(
                       "invalid snapshot iterator mode or ceiling")
                 : AuthorizeSnapshotReadLocked(
                       request.snapshot_handle(), request.session_id(),
                       request.membership_epoch(), ceiling, &pin);
    if (status.ok()) {
      state = ShardAdmission::kOpen;
      shard = pin->view->shard.get();
      if (historical) {
        shard = pin->view->history_shard.get();
        epoch = request.old_shard_epoch();
        if (request.history_source_node_id() !=
                versions_->self_node_id_.load() ||
            request.history_source_boot_inc() != ProcessBootInc() ||
            request.cutoff_seq() != pin->view->history_cutoff ||
            ceiling > request.cutoff_seq()) {
          status = Status::UnavailableView("invalid captured history bounds");
        }
      }
    }
  } else if (historical) {
    ceiling = request.cutoff_seq();
    epoch = request.old_shard_epoch();
    state = ShardAdmission::kOpen;
    shard = history_shard_.get();
    status =
        request.history_source_boot_inc() == ProcessBootInc()
            ? CheckHistoryReadLocked(request.history_source_node_id(), epoch,
                                     ceiling)
            : Status::StaleShardEpoch("historical source incarnation changed");
  } else if (request.read_mode() != SHARD_READ_LATEST) {
    status = Status::InvalidArgument("invalid iterator read mode");
  }
  if (status.ok()) {
    auto admission = AdmitShardRange(state, shard, epoch, request);
    if (!admission) return false;
    status = std::move(*admission);
    if (status.ok()) {
      if (!request.has_min_key_include()) lower = shard->min_key_include();
      if (!request.has_max_key_not_include())
        upper = shard->max_key_not_include();
    } else if (pin) {
      status = Status::UnavailableView("range is outside the captured shard");
    } else if (status.IsStaleShardEpoch() && !historical) {
      SetShardRpcStatus(response, status, shard);
      return true;
    }
  }
  if (status.ok() && storage_failover_frozen_.load(std::memory_order_acquire)) {
    status =
        Status::UnavailableView("iterator unavailable while storage is frozen");
  }
  SetWriteRpcDbStatus(response, status);
  if (status.ok()) {
    uint64_t last_seq = 0;
    auto* cursor = new ScanIterator;
    cursor->iter.reset(NewInternalIteratorLocked(ReadOptions(), &last_seq,
                                                 pin ? pin->view.sv : nullptr));
    cursor->min_key = std::move(lower);
    cursor->max_key = std::move(upper);
    cursor->ceiling = pin ? ceiling : std::min(ceiling, last_seq);
    cursor->session_id = request.session_id();
    cursor->external_session = request.external_session();
    cursor->membership_epoch = request.membership_epoch();
    cursor->snapshot_handle = request.snapshot_handle();
    cursor->historical = historical;
    cursor->history_epoch = request.old_shard_epoch();
    cursor->history_cutoff = request.cutoff_seq();
    cursor->exclusive_start = request.exclusive_start();
    response->set_sequence(cursor->ceiling);
    response->set_handoff_covered(pin ? !pin->view->history_shard
                                      : !history_shard_);
    RpcObjectHandleToPb(rpc_objects_.Register(cursor, RpcObjectKind::kIterator,
                                              cursor->session_id),
                        response->mutable_iterator());
  }
  return true;
}

void DBImpl::HandleRegisterIterator(
    const RegisterIteratorArg& request, RegisterIteratorReply* response,
    XzGrpcDeferredCompletion completion,
    std::chrono::system_clock::time_point deadline) {
  if (TryRegisterIterator(request, response)) {
    completion();
    return;
  }
  auto finish =
      std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
  DeferShardRpc(ToDeferredDeadline(deadline), [this, &request, response,
                                               deadline,
                                               finish](const Status& status) {
    if (status.ok()) {
      HandleRegisterIterator(request, response, std::move(*finish), deadline);
    } else {
      SetWriteRpcDbStatus(response, status);
      (*finish)();
    }
  });
}

Status DBImpl::DoUnregisterIterator(const UnregisterIteratorArg& request) {
  const auto snapshot = RpcObjectHandleFromPb(request.snapshot_handle());
  Status status;
  delete static_cast<ScanIterator*>(rpc_objects_.TakeIf(
      RpcObjectHandleFromPb(request.iterator()), RpcObjectKind::kIterator,
      [&](void* slot) {
        const auto& cursor = *static_cast<ScanIterator*>(slot);
        if (cursor.session_id == request.session_id() &&
            RpcObjectHandleFromPb(cursor.snapshot_handle) == snapshot)
          return true;
        status = Status::UnavailableView(
            "iterator belongs to a different session or snapshot");
        return false;
      }));
  return status;
}

void DBImpl::FinishScan(RpcObjectRegistry& objects, RpcObjectHandle handle,
                        ScanIterator& cursor, bool keep, bool active,
                        ScanReply* response) {
  if (!active) {
    response->Clear();
    SetWriteRpcDbStatus(response,
                        Status::UnavailableView("iterator session expired"));
  }
  if (!active || !keep) {
    delete static_cast<ScanIterator*>(
        objects.Take(handle, RpcObjectKind::kIterator));
    return;
  }
  if (objects.WithLive(handle, RpcObjectKind::kIterator, [&](void* slot) {
        *static_cast<ScanIterator*>(slot) = std::move(cursor);
      })) {
    RpcObjectHandleToPb(handle, response->mutable_iterator());
    response->set_has_more(true);
  } else {
    SetWriteRpcDbStatus(response,
                        Status::Aborted("scan iterator was released"));
  }
}

void DBImpl::DoScanReplicaSlot(const ScanReplicaSlotArg& request,
                               ScanReplicaSlotReply* reply) {
  const auto owner = GetReplicaSlotOwner(request.slot());
  std::vector<std::pair<std::string, std::string>> entries;
  bool has_more = false;
  const Status status =
      owner ? owner->ScanLiveEntries(
                  request.start_key(), request.include_start(), request.limit(),
                  &entries, &has_more, reply->mutable_next_key())
            : Status::NotFound("replica slot not owned by this node");
  reply->set_status(status.Encode());
  if (!status.ok()) {
    reply->set_error(status.ToString());
    return;
  }
  reply->set_has_more(has_more);
  for (auto& [key, value] : entries) {
    auto* entry = reply->add_entries();
    entry->set_key(std::move(key));
    entry->set_value(std::move(value));
  }
}

void DBImpl::DoScan(const ScanArg& request, ScanReply* response) {
  const auto handle = RpcObjectHandleFromPb(request.iterator());
  ScanIterator cursor;
  rpc_objects_.WithLive(handle, RpcObjectKind::kIterator, [&](void* slot) {
    auto& registered = *static_cast<ScanIterator*>(slot);
    if (registered.session_id == request.session_id() && registered.iter) {
      cursor = std::move(registered);
      registered.snapshot_handle = cursor.snapshot_handle;
    }
  });
  auto& iter = cursor.iter;
  if (!iter) {
    SetWriteRpcDbStatus(
        response, Status::UnavailableView("expired or busy scan iterator"));
    return;
  }
  bool keep_cursor = false;
  const auto finish = gsl::finally([&] {
    if (!cursor.external_session) {
      return FinishScan(rpc_objects_, handle, cursor, keep_cursor, true,
                        response);
    }
    MutexLock lock(&mutex_);
    FinishScan(rpc_objects_, handle, cursor, keep_cursor,
               sessions_.Active(cursor.session_id, SessionLeases::Clock::now()),
               response);
  });

  if (cursor.historical || cursor.snapshot_handle.id() != 0) {
    MutexLock lock(&mutex_);
    Status status;
    if (cursor.snapshot_handle.id() != 0) {
      OwnerSnapshotPin* pin = nullptr;
      status = AuthorizeSnapshotReadLocked(
          cursor.snapshot_handle, cursor.session_id, cursor.membership_epoch,
          request.sequence(), &pin);
    } else {
      status =
          CheckHistoryReadLocked(versions_->self_node_id_.load(),
                                 cursor.history_epoch, cursor.history_cutoff);
    }
    if (!status.ok()) {
      SetWriteRpcDbStatus(response, status);
      return;
    }
  }
  if (request.len() <= 0 || request.sequence() > cursor.ceiling ||
      !NContains(cursor.min_key, cursor.max_key, request.key()) ||
      (!cursor.max_key.empty() &&
       (request.is_max_key_infinite() ||
        Slice(request.max_key_not_include()).compare(cursor.max_key) > 0))) {
    SetWriteRpcDbStatus(response,
                        Status::InvalidArgument("invalid scan request"));
    return;
  }
  const int limit = std::min(request.len(), SCAN_MAX_KEY_VALUE_CNT);
  const bool start = !cursor.started;
  const bool exclusive = cursor.exclusive_start || request.exclusive_start();
  cursor.started = true;
  const auto in_range = [&](const Slice& key) {
    return request.is_max_key_infinite() ||
           user_comparator()->Compare(key, request.max_key_not_include()) < 0;
  };
  if (request.return_internal_records()) {
    if (request.iterator_type_describer() != iterator_type::internal_iterator) {
      SetWriteRpcDbStatus(response,
                          Status::InvalidArgument("invalid internal scan"));
      return;
    }
    if (start) {
      LookupKey lookup(request.key(), request.sequence());
      iter->Seek(lookup.internal_key());
      if (exclusive) {
        while (iter->Valid() && iter->key().size() >= 8 &&
               user_comparator()->Compare(ExtractUserKey(iter->key()),
                                          request.key()) == 0) {
          iter->Next();
        }
      }
    }
    const auto floor = request.exclusive_sequence_floor();
    const bool has_floor = request.has_exclusive_sequence_floor();
    while (iter->Valid()) {
      ParsedInternalKey record;
      if (!ParseInternalKey(iter->key(), &record)) {
        SetWriteRpcDbStatus(response,
                            Status::Corruption("invalid scan internal key"));
        return;
      }
      if (!in_range(record.user_key)) break;
      if (record.sequence > request.sequence() ||
          (has_floor && record.sequence <= floor)) {
        iter->Next();
        continue;
      }
      auto* row = response->add_key_value_pair_list();
      row->set_key(record.user_key.data(), record.user_key.size());
      row->mutable_internal_record()->set_sequence_number(record.sequence);
      row->mutable_internal_record()->set_deleted(record.type == kTypeDeletion);
      if (record.type == kTypeValue) {
        const auto value = iter->value();
        row->set_value(value.data(), value.size());
      }
      do {
        iter->Next();
      } while (iter->Valid() && iter->key().size() >= 8 &&
               user_comparator()->Compare(ExtractUserKey(iter->key()),
                                          row->key()) == 0);
      if (response->key_value_pair_list_size() == limit) {
        keep_cursor = iter->Valid() && (iter->key().size() < 8 ||
                                        in_range(ExtractUserKey(iter->key())));
        break;
      }
    }
  } else {
    if (start) {
      iter.reset(
          NewDBIterator(user_comparator(), iter.release(), request.sequence()));
      iter->Seek(request.key());
      if (exclusive && iter->Valid() &&
          user_comparator()->Compare(iter->key(), request.key()) == 0)
        iter->Next();
    }
    response->mutable_key_value_pair_list()->Reserve(limit);
    while (iter->Valid() && response->key_value_pair_list_size() < limit) {
      const auto key = iter->key();
      if (!in_range(key)) break;
      auto* row = response->add_key_value_pair_list();
      const auto value = iter->value();
      row->set_key(key.data(), key.size());
      row->set_value(value.data(), value.size());
      iter->Next();
    }
    keep_cursor = iter->Valid() && in_range(iter->key()) &&
                  limit < request.len() &&
                  response->key_value_pair_list_size() == limit;
  }
  const Status status = iter->status();
  if (!status.ok()) keep_cursor = false;
  SetWriteRpcDbStatus(response, status);
}
namespace {
class VisibleMemTableIterator final : public Iterator {
 public:
  VisibleMemTableIterator(Iterator* iter, SequenceNumber ceiling)
      : iter_(iter), ceiling_(ceiling) {}

  bool Valid() const override { return iter_->Valid(); }
  Slice key() const override { return iter_->key(); }
  Slice value() override { return iter_->value(); }
  Status status() const override { return iter_->status(); }
  void SeekToFirst() override {
    iter_->SeekToFirst();
    SkipForward();
  }
  void Seek(const Slice& target) override {
    iter_->Seek(target);
    SkipForward();
  }
  void Next() override {
    iter_->Next();
    SkipForward();
  }
  void SeekToLast() override {
    iter_->SeekToLast();
    SkipBackward();
  }
  void Prev() override {
    iter_->Prev();
    SkipBackward();
  }

 private:
  bool AboveCeiling() const {
    ParsedInternalKey parsed;
    return iter_->Valid() && ParseInternalKey(iter_->key(), &parsed) &&
           parsed.sequence > ceiling_;
  }
  void SkipForward() {
    while (AboveCeiling()) iter_->Next();
  }
  void SkipBackward() {
    while (AboveCeiling()) iter_->Prev();
  }

  std::unique_ptr<Iterator> iter_;
  const SequenceNumber ceiling_;
};

struct IterState {
  port::Mutex* const mu;
  Version* const version GUARDED_BY(mu);
  std::vector<MemTable*> tables;
};

void CleanupIteratorState(void* arg1, void* /*arg2*/) {
  auto* state = reinterpret_cast<IterState*>(arg1);
  state->mu->Lock();
  for (MemTable* table : state->tables) table->Unref();
  state->version->Unref();
  state->mu->Unlock();
  delete state;
}

}  // anonymous namespace

Iterator* NewVisibleMemTableIterator(Iterator* iter, SequenceNumber ceiling) {
  return new VisibleMemTableIterator(iter, ceiling);
}

Iterator* DBImpl::NewInternalIterator(const ReadOptions& options,
                                      SequenceNumber* latest_snapshot) {
  MutexLock lock(&mutex_);
  while (storage_failover_frozen_.load(std::memory_order_acquire)) {
    storage_failover_cv_.Wait();
  }
  return NewInternalIteratorLocked(options, latest_snapshot);
}

Iterator* DBImpl::NewInternalIteratorLocked(const ReadOptions& options,
                                            SequenceNumber* latest_snapshot,
                                            const SuperVersion* captured) {
  mutex_.AssertHeld();
  *latest_snapshot = versions_->LastSequence();

  std::vector<Iterator*> list;
  auto* version = captured ? captured->version : versions_->current();
  auto* cleanup = new IterState{&mutex_, version};
  const auto add = [&](MemTable* table, std::optional<SequenceNumber> ceiling) {
    auto* iterator = table->NewIterator();
    list.push_back(ceiling ? NewVisibleMemTableIterator(iterator, *ceiling)
                           : iterator);
    table->Ref();
    cleanup->tables.push_back(table);
  };
  if (captured) {
    for (auto* table : captured->next.mems) add(table, std::nullopt);
    for (auto* table : captured->old.mems) add(table, std::nullopt);
  } else {
    for (const auto& resource : writer_resources_) {
      if (!resource) continue;
      MutexLock admission(&resource->admission_mu);
      if (!resource->sequence_initialized) continue;
      std::optional<SequenceNumber> ceiling;
      if (history_shard_) {
        const auto visible =
            resource->last_visible_sequence.load(std::memory_order_acquire);
        if (resource == writer_context_ && writer_resources_[1]) {
          if (visible < resource->last_assigned_sequence) ceiling = visible;
        } else {
          *latest_snapshot = std::min(*latest_snapshot, visible);
        }
      }
      resource->ForEachMemTableNewestFirst(
          [&](MemTable* table) { add(table, ceiling); });
    }
  }
  version->AddIterators(options, &list);
  Iterator* internal_iter =
      NewMergingIterator(&internal_comparator_, list.data(), list.size());
  version->Ref();

  internal_iter->RegisterCleanup(CleanupIteratorState, cleanup, nullptr);
  return internal_iter;
}

Iterator* DBImpl::TEST_NewInternalIterator() {
  SequenceNumber ignored = 0;
  return NewInternalIterator(ReadOptions(), &ignored);
}

int64_t DBImpl::TEST_MaxNextLevelOverlappingBytes() {
  MutexLock l(&mutex_);
  return versions_->MaxNextLevelOverlappingBytes();
}

// #define GET_GET_TIME
// #define GET_INNER_GET_TIME

Status DBImpl::Get(const ReadOptions& options, const Slice& key,
                   std::string* value) {
  return GetWithView(options, key, value, nullptr, nullptr, nullptr);
}

bool DBImpl::SuperVersion::Writer::Get(const Slice& key, SequenceNumber ceiling,
                                       std::string* value, Status* status,
                                       SequenceNumber* sequence) const {
  if (mems.empty()) return false;
  const auto visible =
      context->last_visible_sequence.load(std::memory_order_acquire);
  const LookupKey lookup(key, std::min(ceiling, visible));
  for (MemTable* mem : mems) {
    if (mem->Get(lookup, value, status, sequence)) return true;
  }
  return false;
}

std::optional<Status> DBImpl::SuperVersion::AdmitRead(const GetArg& request,
                                                      const Slice& key,
                                                      uint32_t local_node,
                                                      GetReply* reply) const {
  if (request.read_mode() == SHARD_READ_HISTORY) {
    if (request.history_source_node_id() != local_node || !history_shard ||
        request.cutoff_seq() != history_cutoff ||
        !AdmitShardPoint(history_shard.get(), request.old_shard_epoch(), key)
             .ok()) {
      return Status::StaleShardEpoch("historical shard view changed");
    }
  } else if (!request.has_snapshot_handle() &&
             (request.read_mode() == SHARD_READ_LATEST ||
              request.shard_epoch() || request.check_handoff_coverage())) {
    const bool sealing = admission == ShardAdmission::kSealing;
    if (sealing && !IsLatestShardRead(request)) return std::nullopt;
    auto status = AdmitShardPoint(shard.get(), request.shard_epoch(), key);
    if (!status.ok()) {
      if (status.IsStaleShardEpoch()) {
        const auto delta = PointRejectionDelta(*shard, local_node, 0, 0);
        SetShardRpcStatus(reply, status, &delta);
      }
      return status;
    }
    if (sealing) {
      if (!sealing_target_generation ||
          sealing_target_shard_epoch <= request.shard_epoch())
        return Status::UnavailableView("sealed read has no valid successor");
      const auto delta =
          PointRejectionDelta(*shard, local_node, sealing_target_generation,
                              sealing_target_shard_epoch);
      auto rejected = Status::StaleShardEpoch("read admission is sealed");
      SetShardRpcStatus(reply, rejected, &delta);
      return rejected;
    }
  }
  reply->set_handoff_covered(!request.check_handoff_coverage() ||
                             covered_handoff_edit_id.has_value() ||
                             !history_shard);
  return Status::OK();
}

Status DBImpl::SuperVersion::ReadLatest(
    const ReadOptions& options, const Slice& key, SequenceNumber ceiling,
    bool history, bool covered, std::string* value,
    std::optional<Version::GetMatch>* match) const {
  match->reset();
  if (history) ceiling = std::min(ceiling, history_cutoff);
  if (!covered && ceiling <= history_cutoff) return Status::OK();

  Status result;
  SequenceNumber sequence = 0;
  if (!history && next.Get(key, ceiling, value, &result, &sequence)) {
    if (covered || sequence > history_cutoff) {
      match->emplace(Version::GetMatch{
          sequence, result.IsNotFound() ? kTypeDeletion : kTypeValue});
      return Status::OK();
    }
  }
  if (covered && old.Get(key, ceiling, value, &result, &sequence)) {
    match->emplace(Version::GetMatch{
        sequence, result.IsNotFound() ? kTypeDeletion : kTypeValue});
  }
  if (!options.mem_only) {
    std::string disk_value;
    std::optional<Version::GetMatch> disk_match;
    const FlushNvmfIoGuard foreground_io;
    const Status disk = version->GetLatest(options, LookupKey(key, ceiling),
                                           &disk_value, &disk_match);
    if (!disk.ok()) return disk;
    if (disk_match && (!*match || disk_match->sequence > (*match)->sequence) &&
        (covered || disk_match->sequence > history_cutoff)) {
      *match = disk_match;
      *value = std::move(disk_value);
    }
  }
  if (!*match || (*match)->type == kTypeDeletion) value->clear();
  return Status::OK();
}

Status DBImpl::GetWithView(const ReadOptions& options, const Slice& key,
                           std::string* value, const GetArg* request,
                           GetReply* reply, bool* parked) {
#ifdef GET_INNER_GET_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

#ifdef GET_GET_TIME
  auto start_time = std::chrono::high_resolution_clock::now();
#endif

  {
    // [xzxz] wait until no compaction
#ifdef WAIT_COMPACTION_WHEN_GET
    while (background_compaction_scheduled_cnt_ > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    double score = 10;
    while (score > 1 && type == kMain) {
      {
        MutexLock l(&mutex_);
        score = versions_->current()->GetCompactionScore();
      }
      if (score > 1) {
        std::this_thread::sleep_for(std::chrono::microseconds(50));
      }
    }

#endif
  }

  auto read = [&](uint64_t epoch_before, bool& saw_freeze) -> Status {
    const bool history = request && request->read_mode() == SHARD_READ_HISTORY;
    const bool exact = request && request->return_internal_record();
    SuperVersionRead captured(nullptr);
    if (request && request->has_snapshot_handle()) {
      MutexLock lock(&mutex_);
      OwnerSnapshotPin* pin = nullptr;
      const auto status = AuthorizeSnapshotReadLocked(
          request->snapshot_handle(), request->session_id(),
          request->membership_epoch(), request->snapshot_sequence_number(),
          &pin);
      if (!status.ok()) return status;
      if (!history &&
          !AdmitShardPoint(pin->view->shard.get(), request->shard_epoch(), key)
               .ok()) {
        return Status::UnavailableView("key is outside the captured shard");
      }
      captured.sv = pin->view.sv;
      captured.sv->readers.fetch_add(1, std::memory_order_relaxed);
    }
    const auto latest =
        captured ? SuperVersionRead(nullptr) : SnapshotSuperVersion();
    const auto& sv = captured ? captured : latest;
    if (request) {
      reply->clear_internal_record();
      if (!sv) return Status::UnavailableView("read shard is unavailable");
      auto admission =
          sv->AdmitRead(*request, key, versions_->self_node_id_.load(), reply);
      if (!admission) {
        *parked = true;
        return Status::OK();
      }
      if (!admission->ok()) {
        *parked = false;
        return std::move(*admission);
      }
    }
    if (deferred_failover_unfreeze_.load(std::memory_order_acquire)) {
      saw_freeze = true;
      return Status::IOError("read waiting for storage failover");
    }
    if (!sv) return Status::NotFound(Slice());

    SequenceNumber snapshot = options.snapshot_sequence_number;
    if (snapshot == UINT64_MAX) {
      snapshot = options.snapshot
                     ? static_cast<const SnapshotImpl*>(options.snapshot)
                           ->sequence_number()
                     : versions_->LastSequence();
    }
    if (exact || history || sv->history_shard) {
      if (storage_failover_frozen_.load(std::memory_order_acquire)) {
        saw_freeze = true;
        return Status::IOError(
            "exact read unavailable while storage is frozen");
      }
      std::optional<Version::GetMatch> match;
      const Status status =
          sv->ReadLatest(options, key, snapshot, history,
                         !request || reply->handoff_covered(), value, &match);
      if (!status.ok()) return status;
      if (storage_failover_epoch_.load(std::memory_order_acquire) !=
              epoch_before ||
          storage_failover_frozen_.load(std::memory_order_acquire)) {
        saw_freeze = true;
        return Status::IOError("exact read overlapped storage failover");
      }
      if (exact) {
        if (match) {
          auto* record = reply->mutable_internal_record();
          record->set_sequence_number(match->sequence);
          record->set_deleted(match->type == kTypeDeletion);
        }
        return Status::OK();
      }
      return match && match->type == kTypeValue ? Status::OK()
                                                : Status::NotFound(Slice());
    }

    Status result;
    if (sv->next.Get(key, snapshot, value, &result)) return result;
    if (options.mem_only) return Status::NotFound(Slice());

    const LookupKey lkey(key, snapshot);
#ifdef GET_DETAIL_LEVEL_HIT_STAT
    s_debug.clear();
    s_debug.str("");
#endif

    auto get_from_version = [&] {
      const FlushNvmfIoGuard foreground_io;
      return sv->version->Get(options, lkey, value);
    };
    auto surviving_copy_index = [](size_t count) {
      return count == 0 ? -1 : static_cast<int>(count) - 1;
    };
#ifdef DOUBLE_GET
    result = get_from_version();
#ifdef GET_DETAIL_LEVEL_HIT_STAT
    s_debug.clear();
    s_debug.str("");
#endif
#endif
    if (storage_failover_frozen_.load(std::memory_order_acquire)) {
      saw_freeze = true;
      if (deferred_failover_unfreeze_.load(std::memory_order_acquire)) {
        return Status::IOError("read waiting for storage failover");
      }
      int freeze_copy =
          storage_failover_freeze_copy_index_.load(std::memory_order_relaxed);
      if (freeze_copy < 0) {
        freeze_copy = surviving_copy_index(SnapshotSlotOwners()->size());
      }
      GetFromCopyIndex(freeze_copy, key, snapshot, value, &result);
      if (result.IsNotFound()) {
        // Until promotion finishes, the replica can lack unharvested data.
        return Status::IOError(
            "read missed the replica during storage failover");
      }
    } else {
      result = get_from_version();
      if (!result.ok() && !result.IsNotFound() &&
          !storage_failover_frozen_.load(std::memory_order_acquire) &&
          storage_failover_epoch_.load(std::memory_order_acquire) ==
              epoch_before) {
        const int live = surviving_copy_index(SnapshotSlotOwners()->size());
        Status copy_s;
        if (GetFromCopyIndex(live, key, snapshot, value, &copy_s) &&
            copy_s.ok()) {
          result = std::move(copy_s);
        }
      }
    }

#ifdef GET_DETAIL_LEVEL_HIT_STAT
    if (!value->empty()) {
      thread_safe_print::ThreadSafePrintLine(GetCurrentTimeString(),
                                             s_debug.str());
    }
#endif
    return result;
  };
  Status s = ReadWithStorageFailoverRetry(
      read, storage_failover_epoch_, storage_failover_frozen_, shutting_down_,
      mutex_, storage_failover_cv_);

#ifdef GET_GET_TIME
  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::high_resolution_clock::now() - start_time);
  if (duration > std::chrono::milliseconds(HOW_TOO_SLOW)) {
    thread_safe_print::ThreadSafePrintLineToStdErr("get: ", duration.count());
  }
#endif

  {
#ifdef GET_INNER_GET_TIME
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time);
    tb.AddData(std::string("IG ") + std::to_string(duration.count()));
    {
      std::string data = tb.GetData();
      std::cout << data + "\n\n" << std::flush;
      tb.Clear();
    }
#endif
  }

  return s;
}

bool DBImpl::TryComputeGet(const GetArg& request, GetReply* reply) {
  if (request.for_replica_slot()) {
    const auto slot_owner = GetReplicaSlotOwner(request.target_slot());
    if (slot_owner) {
      slot_owner->HandleGet(request, reply);
    } else {
      SetWriteRpcDbStatus(reply,
                          Status::UnavailableView("replica slot unavailable"));
    }
    return true;
  }
  const auto mode = request.read_mode();
  if (mode != SHARD_READ_LATEST && mode != SHARD_READ_SNAPSHOT &&
      mode != SHARD_READ_HISTORY) {
    SetWriteRpcDbStatus(reply,
                        Status::InvalidArgument("invalid point read mode"));
    return true;
  }
  if (request.has_snapshot_handle() && mode == SHARD_READ_LATEST) {
    SetWriteRpcDbStatus(
        reply, Status::InvalidArgument("invalid snapshot point read mode"));
    return true;
  }
  if (mode == SHARD_READ_HISTORY &&
      request.history_source_boot_inc() != ProcessBootInc()) {
    SetWriteRpcDbStatus(reply, Status::StaleShardEpoch(
                                   "historical source incarnation changed"));
    return true;
  }
  if (request.check_handoff_coverage() &&
      (!request.return_internal_record() || mode == SHARD_READ_HISTORY)) {
    SetWriteRpcDbStatus(reply, Status::InvalidArgument("invalid handoff read"));
    return true;
  }
  std::string value;
  ReadOptions options;
  if (!IsLatestShardRead(request)) {
    options.snapshot_sequence_number = request.snapshot_sequence_number();
  }
  options.mem_only = request.mem_only();
  bool parked = false;
  const Status status =
      GetWithView(options, request.key(), &value, &request, reply, &parked);
  if (parked) return false;
  if (status.IsStaleShardEpoch() && reply->has_routing_delta()) return true;
  if (status.ok()) reply->set_value(std::move(value));
  SetWriteRpcDbStatus(reply, status);
  return true;
}

void DBImpl::HandleComputeGet(const GetArg& request, GetReply* reply,
                              XzGrpcDeferredCompletion completion,
                              std::chrono::system_clock::time_point deadline) {
  if (TryComputeGet(request, reply)) {
    completion();
    return;
  }
  auto finish =
      std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
  DeferShardRpc(ToDeferredDeadline(deadline), [this, &request, reply, deadline,
                                               finish](const Status& status) {
    if (status.ok()) {
      HandleComputeGet(request, reply, std::move(*finish), deadline);
    } else {
      SetWriteRpcDbStatus(reply, status);
      (*finish)();
    }
  });
}

Iterator* DBImpl::NewIterator(const ReadOptions& options) {
  SequenceNumber latest_snapshot = 0;
  Iterator* iter = NewInternalIterator(options, &latest_snapshot);
  uint64_t sequence_number = options.snapshot_sequence_number;
  if (sequence_number == UINT64_MAX && options.snapshot != nullptr) {
    sequence_number =
        static_cast<const SnapshotImpl*>(options.snapshot)->sequence_number();
  }
  sequence_number = std::min(sequence_number, kMaxSequenceNumber);

  return NewDBIterator(user_comparator(), iter, sequence_number);
}

const Snapshot* DBImpl::GetSnapshot() {
  SnapshotImpl* pin = nullptr;
  uint64_t sequence;
  if (!CaptureOwnerSnapshot(&pin, &sequence).ok()) return nullptr;
  MutexLock lock(&mutex_);
  auto* snapshot = snapshots_.New(sequence);
  snapshots_.Delete(pin);
  return snapshot;
}

DBImpl::OwnerSnapshotPin* DBImpl::OwnerSnapshotPin::Find(
    RpcObjectRegistry& objects, const RpcObjectHandle& handle,
    uint64_t session) {
  auto* pin = static_cast<OwnerSnapshotPin*>(
      objects.Lookup(handle, RpcObjectKind::kSnapshot));
  return pin && pin->session_id == session ? pin : nullptr;
}

Status DBImpl::OwnerSnapshotPin::Retain(RpcObjectRegistry& objects,
                                        SnapshotList& snapshots,
                                        const GetSnapshotArg& request,
                                        uint64_t membership) {
  auto* pin = Find(objects, RpcObjectHandleFromPb(request.snapshot_handle()),
                   request.session_id());
  if (!pin || !pin->view || pin->capture_id != request.capture_id() ||
      pin->membership_epoch != request.membership_epoch() ||
      request.membership_epoch() != membership ||
      request.retain_through() > pin->sequence ||
      request.retain_through() < pin->hold->sequence_number()) {
    return Status::UnavailableView("snapshot pin cannot be retained");
  }
  auto* retained = snapshots.New(request.retain_through());
  snapshots.Delete(pin->hold);
  pin->hold = retained;
  return Status::OK();
}

Status DBImpl::OwnerSnapshotPin::Release(RpcObjectRegistry& objects,
                                         SnapshotList& snapshots,
                                         const RpcObjectHandle& handle,
                                         uint64_t session, uint64_t capture_id,
                                         bool* released) {
  auto* pin = static_cast<OwnerSnapshotPin*>(
      objects.Lookup(handle, RpcObjectKind::kSnapshot));
  *released = false;
  if (!pin) return Status::OK();
  if (pin->session_id != session || pin->capture_id != capture_id) {
    return Status::UnavailableView(
        "snapshot pin belongs to a different capture or session");
  }
  objects.Take(handle, RpcObjectKind::kSnapshot);
  snapshots.Delete(pin->hold);
  delete pin;
  *released = true;
  return Status::OK();
}

DBImpl::OwnerSnapshotPin* DBImpl::LookupSnapshotPinLocked(
    const RpcObjectHandlePb& handle, uint64_t session) {
  mutex_.AssertHeld();
  auto* pin = OwnerSnapshotPin::Find(rpc_objects_,
                                     RpcObjectHandleFromPb(handle), session);
  if (pin && pin->external_session &&
      !sessions_.Active(session, SessionLeases::Clock::now())) {
    return nullptr;
  }
  return pin;
}

Status DBImpl::AuthorizeSnapshotReadLocked(const RpcObjectHandlePb& handle,
                                           uint64_t session,
                                           uint64_t membership,
                                           uint64_t ceiling,
                                           OwnerSnapshotPin** result) {
  mutex_.AssertHeld();
  auto* pin = LookupSnapshotPinLocked(handle, session);
  if (!pin || !pin->view || pin->membership_epoch != membership ||
      membership != membership_epoch_.load(std::memory_order_acquire) ||
      ceiling > pin->sequence) {
    return Status::UnavailableView(
        "snapshot handle or membership is no longer valid");
  }
  *result = pin;
  return Status::OK();
}

Status DBImpl::CheckSnapshotRouteLocked(const GetSnapshotArg& request) {
  mutex_.AssertHeld();
  if (external_calls_.Frozen() ||
      (request.external_session() &&
       !sessions_.Active(request.session_id(), SessionLeases::Clock::now()))) {
    return Status::UnavailableView("snapshot session expired");
  }
  if (request.session_id() == 0 || request.capture_id() == 0) {
    return Status::InvalidArgument("missing snapshot session or capture ID");
  }
  if (request.boot_inc() != ProcessBootInc() ||
      request.membership_epoch() !=
          membership_epoch_.load(std::memory_order_acquire)) {
    return Status::UnavailableView("snapshot membership changed");
  }
  const auto writer = CurrentWriterContext();
  if (!writer->shard || shard_admission_ == ShardAdmission::kSealing ||
      request.shard_epoch() != writer->shard->shard_epoch()) {
    return Status::StaleShardEpoch("shard changed during snapshot capture");
  }
  return CheckOwnerSnapshotLocked(storage_freeze_transition_id_.load());
}

void DBImpl::HandleOwnerSnapshot(
    const GetSnapshotArg& request, GetSnapshotReply* reply,
    XzGrpcDeferredCompletion completion,
    std::chrono::system_clock::time_point rpc_deadline) {
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion),
      [reply](const Status& status) { SetWriteRpcDbStatus(reply, status); });
  if (request.phase() != SNAPSHOT_CAPTURE) {
    Status status;
    {
      MutexLock lock(&mutex_);
      const auto id =
          std::make_pair(request.session_id(), request.capture_id());
      switch (request.phase()) {
        case SNAPSHOT_PIN: {
          status = CheckSnapshotRouteLocked(request);
          const auto now = std::chrono::system_clock::now();
          if (!status.ok()) break;
          if (now >= rpc_deadline) {
            status = Status::Aborted("snapshot pin request expired");
            break;
          }
          std::erase_if(snapshot_pin_attempts_, [&](const auto& item) {
            return item.second.handle.empty() &&
                   item.second.cancelled_until <= now;
          });
          auto [attempt, inserted] = snapshot_pin_attempts_.try_emplace(id);
          if (inserted) {
            auto* pin = new OwnerSnapshotPin{
                request.session_id(), request.membership_epoch(),
                request.capture_id(), snapshots_.New(0)};
            pin->external_session = request.external_session();
            attempt->second.handle = rpc_objects_.Register(
                pin, RpcObjectKind::kSnapshot, pin->session_id);
          }
          if (attempt->second.handle.empty()) {
            status = Status::Aborted("snapshot pin request was released");
            break;
          }
          RpcObjectHandleToPb(attempt->second.handle,
                              reply->mutable_snapshot_handle());
          break;
        }
        case SNAPSHOT_RETAIN:
          if (!LookupSnapshotPinLocked(request.snapshot_handle(),
                                       request.session_id())) {
            status = Status::UnavailableView("snapshot session expired");
            break;
          }
          status = OwnerSnapshotPin::Retain(rpc_objects_, snapshots_, request,
                                            membership_epoch_.load());
          break;
        case SNAPSHOT_RELEASE: {
          auto handle = RpcObjectHandleFromPb(request.snapshot_handle());
          const bool uncertain = !request.has_snapshot_handle() &&
                                 request.capture_id() != 0 &&
                                 request.session_id() != 0 &&
                                 request.boot_inc() == ProcessBootInc();
          if (uncertain) {
            auto& attempt = snapshot_pin_attempts_[id];
            handle = attempt.handle;
            attempt = {
                {}, std::chrono::system_clock::now() + kXzGrpcDefaultTimeout};
          }
          bool released;
          status = OwnerSnapshotPin::Release(rpc_objects_, snapshots_, handle,
                                             request.session_id(),
                                             request.capture_id(), &released);
          if (released) {
            if (!uncertain) snapshot_pin_attempts_.erase(id);
            ReclaimRetiredSuperVersionsLocked();
          }
          break;
        }
        default:
          status = Status::InvalidArgument("invalid snapshot phase");
      }
    }
    finish->Complete(status);
    return;
  }

  auto capture = std::make_shared<OwnerSnapshotCapture>();
  auto arrive = [this, &request, reply, capture,
                 finish](const Status& writer_status) {
    Status status = writer_status;
    {
      MutexLock lock(&mutex_);
      if (!capture->pending) return;
      if (status.ok() && capture->remaining > 0 && --capture->remaining != 0)
        return;
      status = SettleOwnerSnapshotLocked(capture.get(), request, reply,
                                         std::move(status));
    }
    finish->Complete(status);
  };

  Status status;
  {
    MutexLock lock(&mutex_);
    status = CheckSnapshotRouteLocked(request);
    if (status.ok() && !LookupSnapshotPinLocked(request.snapshot_handle(),
                                                request.session_id())) {
      status = Status::UnavailableView("snapshot pin was released");
    }
    if (status.ok()) status = BeginOwnerSnapshotLocked(capture.get());
    if (status.ok()) {
      const auto deadline =
          std::min(ToDeferredDeadline(rpc_deadline),
                   std::chrono::steady_clock::now() + std::chrono::seconds(30));
      for (const auto& [writer, target] : capture->targets) {
        if (!writer) continue;
        MutexLock admission(&writer->admission_mu);
        auto ready = CheckSnapshotTargetLocked(*writer, target,
                                               capture->transition, deadline);
        if (ready) {
          status = std::move(*ready);
          if (!status.ok()) break;
          continue;
        }
        for (auto it = snapshot_watchers_.begin();
             it != snapshot_watchers_.end();) {
          if (!it->second.done) {
            ++it;
            continue;
          }
          it->second.thread.join();
          it = snapshot_watchers_.erase(it);
        }
        ++capture->remaining;
        auto* const context = writer.get();
        const auto assigned = target;
        writer->snapshot_waiters.Park(
            {.poll_locked =
                 [this, context, assigned, transition = capture->transition,
                  deadline]() EXCLUSIVE_LOCKS_REQUIRED(context->admission_mu) {
                   return CheckSnapshotTargetLocked(*context, assigned,
                                                    transition, deadline);
                 },
             .complete = arrive,
             .deadline = deadline});
        auto [watcher, inserted] = snapshot_watchers_.try_emplace(writer);
        if (inserted) {
          watcher->second.thread =
              std::thread(&DBImpl::RunSnapshotWatcher, this, writer);
        }
        writer->admission_cv.SignalAll();
      }
      if (status.ok() && capture->remaining > 0) return;
      status = SettleOwnerSnapshotLocked(capture.get(), request, reply,
                                         std::move(status));
    }
  }
  finish->Complete(status);
}

Status DBImpl::SettleOwnerSnapshotLocked(OwnerSnapshotCapture* capture,
                                         const GetSnapshotArg& request,
                                         GetSnapshotReply* reply,
                                         Status status) {
  capture->pending = false;
  if (status.ok()) status = CheckOwnerSnapshotLocked(capture->transition);
  if (status.ok()) status = CheckSnapshotRouteLocked(request);
  if (!status.ok()) return status;
  auto* pin =
      LookupSnapshotPinLocked(request.snapshot_handle(), request.session_id());
  if (!pin || pin->membership_epoch != request.membership_epoch() ||
      pin->capture_id != request.capture_id() || pin->view) {
    return Status::UnavailableView(
        "snapshot pin is no longer available for capture");
  }
  pin->sequence = capture->ceiling;
  pin->view.sv = super_version_.load();
  if (!pin->view)
    return Status::UnavailableView("snapshot read view is unavailable");
  pin->view.sv->readers.fetch_add(1, std::memory_order_relaxed);
  reply->set_sequence_number(pin->sequence);
  reply->set_membership_epoch(pin->membership_epoch);
  reply->set_shard_epoch(request.shard_epoch());
  reply->set_handoff_finished(!pin->view->history_shard);
  return Status::OK();
}

Status DBImpl::CheckOwnerSnapshotLocked(uint64_t transition) {
  mutex_.AssertHeld();
  if (!bg_error_.ok()) return bg_error_;
  if (shutting_down_ || storage_failover_frozen_.load() ||
      storage_freeze_transition_id_.load() != transition) {
    return Status::Aborted("snapshot invalidated by DB state change");
  }
  return Status::OK();
}

Status DBImpl::BeginOwnerSnapshotLocked(OwnerSnapshotCapture* capture) {
  mutex_.AssertHeld();
  capture->transition = storage_freeze_transition_id_.load();
  Status status = CheckOwnerSnapshotLocked(capture->transition);
  if (!status.ok()) return status;
  MutexLock view(&writer_admission_view_mu_);
  for (size_t i = 0; i < capture->targets.size(); ++i) {
    const auto& writer = writer_admission_view_[i];
    if (!writer) continue;
    MutexLock admission(&writer->admission_mu);
    if (!writer->sequence_initialized) continue;
    capture->targets[i] = {writer, writer->last_assigned_sequence};
    capture->ceiling = std::max(capture->ceiling, capture->targets[i].second);
  }
  return Status::OK();
}

std::optional<Status> DBImpl::CheckSnapshotTargetLocked(
    WriterContext& writer, uint64_t target, uint64_t transition,
    DeferredDeadline deadline) {
  writer.admission_mu.AssertHeld();
  if (writer.last_visible_sequence.load(std::memory_order_acquire) >= target)
    return Status::OK();
  if (external_calls_.Frozen() || has_bg_error_.load() || shutting_down_ ||
      storage_failover_frozen_.load() ||
      storage_freeze_transition_id_.load() != transition ||
      writer.admission_stopping || writer.queue.empty() ||
      writer.queue.front().writer->sequence_start > target) {
    return Status::Aborted("snapshot write boundary did not become visible");
  }
  if (std::chrono::steady_clock::now() >= deadline) {
    return Status::IOError("timed out waiting for snapshot writes");
  }
  return std::nullopt;
}

void DBImpl::RunSnapshotWatcher(std::shared_ptr<WriterContext> writer) {
  BIND_TO_NUMA_1();
  pthread_setname_np(pthread_self(), "snapshot_wait");
  MutexLock admission(&writer->admission_mu);
  for (;;) {
    DeferredDbWaiters::Ready ready;
    const Status terminal =
        shutting_down_ ? Status::Aborted("DB is shutting down") : Status::OK();
    const auto deadline = writer->snapshot_waiters.TakeReady(terminal, &ready);
    if (ready.empty() && !writer->snapshot_waiters.empty()) {
      writer->admission_cv.WaitUntil(deadline);
      continue;
    }
    writer->admission_mu.Unlock();
    for (auto& [complete, status] : ready) complete(status);
    ready.clear();
    mutex_.Lock();
    writer->admission_mu.Lock();
    if (writer->snapshot_waiters.empty()) {
      snapshot_watchers_.at(writer).done = true;
      mutex_.Unlock();
      return;
    }
    mutex_.Unlock();
  }
}

void DBImpl::WakeSnapshotWatchersLocked() {
  mutex_.AssertHeld();
  for (const auto& [writer, watcher] : snapshot_watchers_) {
    if (watcher.done) continue;
    MutexLock admission(&writer->admission_mu);
    writer->admission_cv.SignalAll();
  }
}

void DBImpl::JoinSnapshotWatchers() {
  std::vector<std::thread> threads;
  {
    MutexLock lock(&mutex_);
    for (auto& [writer, watcher] : snapshot_watchers_) {
      threads.push_back(std::move(watcher.thread));
    }
  }
  for (auto& thread : threads) thread.join();
  MutexLock lock(&mutex_);
  snapshot_watchers_.clear();
}

Status DBImpl::CaptureOwnerSnapshot(SnapshotImpl** pin, uint64_t* sequence) {
  OwnerSnapshotCapture capture;
  {
    MutexLock lock(&mutex_);
    Status status = BeginOwnerSnapshotLocked(&capture);
    if (!status.ok()) return status;
    capture.hold = snapshots_.New(0);
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  Status status;
  for (const auto& [writer, target] : capture.targets) {
    if (!writer) continue;
    MutexLock admission(&writer->admission_mu);
    auto ready = CheckSnapshotTargetLocked(*writer, target, capture.transition,
                                           deadline);
    while (!ready) {
      writer->admission_cv.WaitUntil(deadline);
      ready = CheckSnapshotTargetLocked(*writer, target, capture.transition,
                                        deadline);
    }
    status = std::move(*ready);
    if (!status.ok()) break;
  }

  MutexLock lock(&mutex_);
  const Status db_status = CheckOwnerSnapshotLocked(capture.transition);
  if (!db_status.ok()) status = db_status;
  if (!status.ok()) {
    snapshots_.Delete(capture.hold);
    return status;
  }
  *pin = capture.hold;
  *sequence = capture.ceiling;
  return Status::OK();
}

void DBImpl::ReleaseSnapshot(const Snapshot* snapshot) {
  MutexLock l(&mutex_);
  snapshots_.Delete(static_cast<const SnapshotImpl*>(snapshot));
}

}  // namespace leveldb
