// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/builder.h"
#include "db/membership.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/replica_slot_owner.h"
#include "db/table_cache.h"
#include "db/test_defines.h"
#include "db/version_block_gc.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/write_batch_internal.h"
#include "db/write_rpc_status.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/rpc_setup.h"
#include "distributed_env_util/xz_ib_wrap.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_arg_struct.h"
#include "distributed_env_util/xz_rpc_while_thread.h"
#include "distributed_env_util/xz_sock_wrapper.h"
#include "distributed_env_util/xz_type_cast.h"
#include "distributed_env_util/xz_wait_simple_rpc.h"
#include "distributed_env_util/zk_status.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "leveldb/table.h"
#include "leveldb/table_builder.h"
#include "leveldb/table_builder_async.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "table/block.h"
#include "table/format.h"
#include "thread_pool.h"
#include "thread_safe_printx.h"
#include "util/coding.h"
#include "util/logging.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xzxz_grpc_server.h"
#include "xz_grpc_retry.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <charconv>
#include <chrono>
#include <cinttypes>
#include <cstdlib>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <future>
#include <gsl/assert>
#include <gsl/gsl>
#include <iostream>
#include <limits>
#include <memory>
#include <map>
#include <mutex>
#include <netinet/in.h>
#include <pthread.h>
#include <set>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <thread>
#include <threads.h>
#include <unistd.h>
#include <utility>
#include <vector>
template <>
template <>
std::unique_ptr<AsyncClientCallBaseWithType<PrepareReplicaSstBatchReply>>
leveldb::high_parallel_client_type::CallAsync<
    PrepareReplicaSstBatchArg, PrepareReplicaSstBatchReply,
    leveldb::PrepareReplicaSstBatchCall>(
    leveldb::PrepareReplicaSstBatchCall method,
    const PrepareReplicaSstBatchArg& request, void (*callback)(void*),
    void* callback_arg, XzGrpcAttemptOptions options) {
  auto outgoing = request;
  outgoing.set_owner_boot_inc(leveldb::ProcessBootInc());
  return CallAsync<const PrepareReplicaSstBatchArg,
                   PrepareReplicaSstBatchReply>(method, outgoing, callback,
                                                callback_arg, options);
}

namespace leveldb {

Status WriteStringToFileSync(Env* env, const Slice& data,
                             const std::string& fname);
namespace db_impl_detail {

static std::atomic<bool> g_fa_wait_frozen_enter{false};
static std::atomic<uint64_t> g_fa_fg_insert_block_ns{0};
std::atomic<bool> g_fa_first_unfreeze_write{false};
std::atomic<bool> g_fa_first_commit{false};
#ifdef ELSMTREE_HA_FA_TS
std::atomic<bool> g_fa_first_visible{false};
#endif
std::atomic<bool> g_fa_imm_wait{false};
std::atomic<bool> g_fa_wal{false};
std::atomic<bool> g_fa_makeroom_l0{false};
std::atomic<bool> g_fa_msc_unfreeze{false};
std::atomic<bool> g_fa_bg_unfreeze{false};
std::atomic<bool> g_fa_copy_sync_run{false};

void NoteFgInsertBlocked(const char* via, const char* wait_tag, int db_type) {
  if (g_fa_wait_frozen_enter.exchange(true, std::memory_order_relaxed)) {
    return;
  }
  g_fa_fg_insert_block_ns.store(thread_safe_print::FaRealtimeNs(),
                                std::memory_order_relaxed);
  thread_safe_print::FaTs("fg_insert_blocked", " via=", via, " type=", db_type);
  thread_safe_print::FaTs(wait_tag, " type=", db_type);
}

void NoteFgInsertResumed(int l0, int has_imm, int db_type) {
  const uint64_t now = thread_safe_print::FaRealtimeNs();
  const uint64_t begin =
      g_fa_fg_insert_block_ns.load(std::memory_order_relaxed);
  const uint64_t stall_ns = (begin == 0 || now < begin) ? 0 : (now - begin);
  thread_safe_print::FaTs("fg_insert_resumed", " stall_ns=", stall_ns,
                          " begin_ns=", begin, " l0=", l0, " has_imm=", has_imm,
                          " type=", db_type);
}

void ArmFgStallProbes() {
  g_fa_wait_frozen_enter.store(false, std::memory_order_relaxed);
  g_fa_fg_insert_block_ns.store(0, std::memory_order_relaxed);
  g_fa_first_unfreeze_write.store(false, std::memory_order_relaxed);
  g_fa_first_commit.store(false, std::memory_order_relaxed);
#ifdef ELSMTREE_HA_FA_TS
  g_fa_first_visible.store(false, std::memory_order_relaxed);
#endif
  g_fa_imm_wait.store(true, std::memory_order_relaxed);
  g_fa_wal.store(true, std::memory_order_relaxed);
  g_fa_makeroom_l0.store(false, std::memory_order_relaxed);
  g_fa_msc_unfreeze.store(false, std::memory_order_relaxed);
  g_fa_bg_unfreeze.store(false, std::memory_order_relaxed);
  g_fa_copy_sync_run.store(false, std::memory_order_relaxed);
  spdk_env::ArmFaCqErrProbes();
}

void ArmPostUnfreezeWriteProbes() {
  g_fa_first_unfreeze_write.store(true, std::memory_order_release);
  g_fa_first_commit.store(true, std::memory_order_release);
#ifdef ELSMTREE_HA_FA_TS
  g_fa_first_visible.store(true, std::memory_order_release);
#endif
}

leveldb::GrpcClientCache grpc_client_cache;

}  // namespace db_impl_detail

using namespace db_impl_detail;

DBImpl::DeferredDeadline DBImpl::ToDeferredDeadline(
    std::chrono::system_clock::time_point deadline) {
  if (deadline == std::chrono::system_clock::time_point::max()) {
    return DeferredDeadline::max();
  }
  return std::chrono::steady_clock::now() +
         (deadline - std::chrono::system_clock::now());
}

std::optional<Status> DeferredDbWaiters::Waiter::PollLocked(
    const Status& terminal, bool closing, Deadline now) const {
  if (!terminal.ok()) return terminal;
  if (closing && external) return Status::Aborted("DB closing");
  if (now >= deadline) {
    return timeout_locked ? timeout_locked()
                          : Status::Aborted("deferred RPC deadline reached");
  }
  return poll_locked();
}

DeferredDbWaiters::Deadline DeferredDbWaiters::TakeReady(const Status& terminal,
                                                         Ready* ready,
                                                         bool closing) {
  auto deadline = Deadline::max();
  const auto now = std::chrono::steady_clock::now();
  std::erase_if(waiters_, [&](Waiter& waiter) {
    auto status = waiter.PollLocked(terminal, closing, now);
    if (!status) {
      deadline = std::min(deadline, waiter.deadline);
      return false;
    }
    ready->emplace_back(std::move(waiter.complete), std::move(*status));
    return true;
  });
  return deadline;
}

void DBImpl::ParkDeferredDbWaiterLocked(DeferredDbWaiters::Waiter waiter) {
  mutex_.AssertHeld();
  deferred_db_waiters_.Park(std::move(waiter));
  if (!deferred_db_worker_.joinable()) {
    deferred_db_worker_ = std::thread(&DBImpl::RunDeferredDbWaiters, this);
  }
  background_work_finished_signal_.SignalAll();
}

void DBImpl::DeferShardRpc(DeferredDeadline deadline,
                           DeferredDbWaiters::Completion retry) {
  Status ready;
  {
    MutexLock lock(&mutex_);
    if (shutting_down_)
      ready = Status::Aborted("DB is shutting down");
    else if (!bg_error_.ok())
      ready = bg_error_;
    else if (std::chrono::steady_clock::now() >= deadline)
      ready = Status::Aborted("shard RPC deadline reached");
    else {
      ParkDeferredDbWaiterLocked(
          {.poll_locked =
               [this]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
                 return WaitForShardOpen(shard_admission_);
               },
           .complete = std::move(retry),
           .deadline = deadline,
           .external = true});
      return;
    }
  }
  retry(ready);
}

void DBImpl::RunDeferredDbWaiters() {
  BIND_TO_NUMA_1();
  pthread_setname_np(pthread_self(), "db_rpc_wait");
  MutexLock lock(&mutex_);
  for (;;) {
    DeferredDbWaiters::Ready ready;
    const Status terminal =
        shutting_down_ ? Status::Aborted("DB is shutting down") : bg_error_;
    std::vector<uint64_t> expired;
    auto next = sessions_.Sweep(SessionLeases::Clock::now(), &expired);
    if (!expired.empty()) {
      std::vector<void*> cursors;
      for (auto id : expired) ReclaimSessionLocked(id, &cursors);
      mutex_.Unlock();
      for (auto* cursor : cursors) delete static_cast<ScanIterator*>(cursor);
      mutex_.Lock();
      continue;
    }
    if (timed_poll_waiters_) {
      next = std::min(
          next, SessionLeases::Clock::now() + std::chrono::milliseconds(20));
    }
    const auto deadline =
        std::min(next, deferred_db_waiters_.TakeReady(
                           terminal, &ready, external_calls_.Frozen()));
    if (!ready.empty()) {
      mutex_.Unlock();
      for (auto& [complete, status] : ready) complete(status);
      ready.clear();
      mutex_.Lock();
      continue;
    }
    if (shutting_down_) return;
    if (deadline == DeferredDeadline::max())
      background_work_finished_signal_.Wait();
    else
      background_work_finished_signal_.WaitUntil(deadline);
  }
}

void DBImpl::DoReportFlush(const ReportFlushArg& request,
                           ReportFlushReply* response,
                           XzGrpcDeferredCompletion completion,
                           std::chrono::system_clock::time_point deadline) {
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion), [response](const Status& status) {
        if (!status.ok()) response->set_status(status.ToString());
      });
  if (!request.has_writer_generation()) {
    finish->Complete(
        Status::InvalidArgument("missing flush writer_generation"));
    return;
  }
  const int which_client = request.which_client();
  if (which_client < 0 ||
      static_cast<size_t>(which_client) >= client_follower_node_ids_.size()) {
    finish->Complete(Status::InvalidArgument("invalid flush source"));
    return;
  }
  if (request.acked_mem_seq() != 0 &&
      request.acked_mem_seq() >= request.which_mem_seq()) {
    finish->Complete(Status::InvalidArgument("invalid flush acknowledgement"));
    return;
  }
  const uint32_t source = client_follower_node_ids_[which_client];
  const ExecutorOwner owner{source, request.source_boot_inc()};
  const auto identity = ComputeIncarnation(source);
  std::shared_ptr<ExecutorActivity> activity;
  {
    std::lock_guard gate(install_gate_);
    activity = std::make_shared<ExecutorActivity>(this, owner);
  }
  if (!activity->admitted() || identity != owner) {
    finish->Complete(Status::NotFound("flush source is fenced or unknown"));
    return;
  }
  auto complete = ExecutorActivity::HoldUntilSettled(
      std::move(activity),
      [finish](const Status& status) { finish->Complete(status); });
  {
    MutexLock lock(&mutex_);
    const auto blocked =
        [this, source, epoch = request.flush_epoch(),
         generation =
             request.writer_generation()]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
          return epoch >=
                     storage_failover_epoch_.load(std::memory_order_acquire) &&
                 (storage_failover_frozen_.load(std::memory_order_acquire) ||
                  ShouldDeferFlushInstallLocked(source, generation));
        };
    if (!shutting_down_ && bg_error_.ok() && blocked()) {
      ParkDeferredDbWaiterLocked(
          {.poll_locked = [this, owner, blocked]() EXCLUSIVE_LOCKS_REQUIRED(
                              mutex_) -> std::optional<Status> {
             if (IsExecutorFenced(owner))
               return Status::Aborted("flush source is fenced");
             if (!blocked()) return Status::OK();
             return std::nullopt;
           },
           .complete =
               [this, request,
                complete = std::move(complete)](const Status& status) mutable {
                 if (status.ok())
                   InstallReportedFlush(request, std::move(complete));
                 else
                   complete(status);
               },
           .deadline = ToDeferredDeadline(deadline) - std::chrono::seconds(1),
           .timeout_locked =
               [this, owner] {
                 if (IsExecutorFenced(owner))
                   return Status::Aborted("flush source is fenced");
                 return Status::UnavailableView("RETRY_FLUSH_BARRIER");
               }});
      return;
    }
  }
  InstallReportedFlush(request, std::move(complete));
}

void DBImpl::InstallReportedFlush(const ReportFlushArg& request,
                                  std::function<void(const Status&)> complete) {
  VersionEditLight vel;
  VersionEditLightFromPb(request.version_edit_light(), &vel,
                         versions_->GetIcmp()->user_comparator(),
                         versions_->L0BloomResolver());
  Status status;
  {
    MutexLock lock(&mutex_);
    status = bg_error_;
    if (shutting_down_) status = Status::Aborted("DB is shutting down");
    if (status.ok()) {
      auto* edit = new VersionEdit{};
      edit->new_files_ = std::move(vel.new_files_);
      edit->deleted_files_ = std::move(vel.deleted_files_);
      EnqueuePendingEdit(new LazyAppendLogArg{
          .edit = edit,
          .compact_mem_table_callback_arg =
              new CompactMemTableCallbackArg{
                  .pending_output =
                      static_cast<uint64_t>(request.which_client()) + 1,
                  .should_handle = false,
                  .client_log_number = request.log_number(),
                  .sealed_for_shard_epoch = request.sealed_for_shard_epoch(),
                  .successor_first_wal = request.successor_first_wal(),
                  .mem_seq = request.which_mem_seq(),
                  .replica_config_epoch = request.replica_config_epoch(),
                  .flush_epoch = request.flush_epoch()},
          .max_installed_sequence = request.max_installed_sequence(),
          .flush_source_boot_inc = request.source_boot_inc(),
          .acked_mem_seq = request.acked_mem_seq(),
          .apply_completion = std::move(complete)});
      MaybeScheduleCompaction();
      return;
    }
  }
  complete(status);
}

const int kNumNonTableCacheFiles = 10;

namespace {
template <class T, class V>
void ClipToRange(T* ptr, V minvalue, V maxvalue) {
  if (static_cast<V>(*ptr) > maxvalue) *ptr = maxvalue;
  if (static_cast<V>(*ptr) < minvalue) *ptr = minvalue;
}
}  // namespace

// Fix user-supplied options to be reasonable
Options SanitizeOptions(const std::string& dbname,
                        const InternalKeyComparator* icmp,
                        const InternalFilterPolicy* ipolicy,
                        const Options& src) {
  Options result = src;
  result.comparator = icmp;
  result.filter_policy = (src.filter_policy != nullptr) ? ipolicy : nullptr;
  ClipToRange(&result.max_open_files, 64 + kNumNonTableCacheFiles,  // NOLINT
              65536);                                               // NOLINT
  ClipToRange(&result.write_buffer_size, 64 << 10, 1 << 30);        // NOLINT
  ClipToRange(&result.max_file_size, 1 << 20, 1 << 30);             // NOLINT
  ClipToRange(&result.block_size, 1 << 10, 4 << 20);                // NOLINT
  if (result.info_log == nullptr) {
    // Open a log file in the same directory as the db
    src.env_posix->CreateDir(dbname);  // In case it does not exist
    src.env_posix->RenameFile(InfoLogFileName(dbname),
                              OldInfoLogFileName(dbname));
    Status s =
        src.env_posix->NewLogger(InfoLogFileName(dbname), &result.info_log);
    if (!s.ok()) {
      // No place suitable for logging
      result.info_log = nullptr;
    }
  }
  if (result.block_cache == nullptr) {
    thread_safe_print::ThreadSafePrintLine("not using block cache");
  }
  return result;
}

namespace {
int TableCacheSize(const Options& sanitized_options) {
  // Reserve ten files or so for other uses and give the rest to TableCache.
  return sanitized_options.max_open_files - kNumNonTableCacheFiles;
}

std::vector<DBImpl::ComputePeer> BuildComputePeers(const Options& raw_options) {
  std::vector<DBImpl::ComputePeer> compute_nodes;
  const std::string& cluster_prefix =
      my_config::g_xz_config.GetClusterIpPrefix();
  compute_nodes.push_back(DBImpl::ComputePeer{
      .node_id = static_cast<uint32_t>(
          my_config::LastOctetAfterPrefix(
              my_config::g_xz_config.GetMainNodeIp(), cluster_prefix) -
          1),
      .ip = my_config::g_xz_config.GetMainNodeIp(),
      .port = raw_options.db_rpc_server_port});
  for (int i = 0; i < raw_options.client_cnt; ++i) {
    compute_nodes.push_back(DBImpl::ComputePeer{
        .node_id = static_cast<uint32_t>(
            my_config::LastOctetAfterPrefix(raw_options.client_rpc_server_ip[i],
                                            cluster_prefix) -
            1),
        .ip = raw_options.client_rpc_server_ip[i],
        .port = raw_options.client_rpc_server_port[i]});
  }
  return compute_nodes;
}
}  // namespace

static void RequireStartupRpc(const grpc::Status& status, const char* method) {
  if (!status.ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        method, "startup RPC failed:", status.error_message());
    std::abort();
  }
}

uint64_t DBImpl::WaitForStartupPeer(high_parallel_client_type* client) {
  const auto call = client->CallSync<EmptyTestArg, EmptyTestReply>(
      &XzxzServiceTest::Stub::EmptyTest, EmptyTestArg{},
      {std::chrono::system_clock::now() + kXzGrpcDefaultTimeout, true});
  RequireStartupRpc(*call->GetStatus(), "EmptyTest");
  return call->GetReplyConstRef().boot_inc();
}

// Module 7 (S2): every kMain/kClient process connects to every OTHER compute
// node over the existing high-parallel client cache and verifies liveness
// with one EmptyTest. Peers are ordered by physical node id (never by array
// position); copy nodes are not part of the mesh.
void DBImpl::ConnectComputeMesh(const Options& raw_options) {
  auto compute_nodes = BuildComputePeers(raw_options);
  std::vector<int> executor_ids =
      my_config::g_xz_config.GetReplicaExecutorNodeIds();
  if (executor_ids.empty()) {
    executor_ids.reserve(compute_nodes.size());
    for (const auto& node : compute_nodes) {
      executor_ids.push_back(static_cast<int>(node.node_id));
    }
  }
  const uint32_t self =
      versions_->self_node_id_.load(std::memory_order_relaxed);
  ExecutorPeers executors;
  grpc_to_peer_compute_.clear();
  peer_compute_ids_.clear();
  for (int requested_id : executor_ids) {
    const auto peer_it = std::find_if(
        compute_nodes.begin(), compute_nodes.end(),
        [requested_id](const ComputePeer& peer) {
          return peer.node_id == static_cast<uint32_t>(requested_id);
        });
    if (peer_it == compute_nodes.end()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "replica executor node is not a compute node", requested_id);
      std::abort();
    }
    ComputePeer peer = *peer_it;
    const std::string addr = peer.ip + ":" + std::to_string(peer.port);
    auto* client = grpc_client_cache.GetClientHighParallel(addr).get();
    WaitForStartupPeer(client);
    peer.client = client;
    peer_it->client = client;
    executors.push_back(peer);
    if (peer.node_id != self) {
      grpc_to_peer_compute_.push_back(client);
      peer_compute_ids_.push_back(peer.node_id);
    }
    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "elsm_mesh self=", self, " peer=", peer.node_id, " addr=", addr,
          " empty_test=ok");
    }
  }
  for (auto& peer : compute_nodes) {
    if (peer.client == nullptr) {
      const std::string addr = peer.ip + ":" + std::to_string(peer.port);
      peer.client = grpc_client_cache.GetClientHighParallel(addr).get();
    }
  }
  std::lock_guard<std::mutex> lock(topology_mu_);
  compute_nodes_ = std::move(compute_nodes);
  executor_peers_ = std::make_shared<const ExecutorPeers>(std::move(executors));
}

std::shared_ptr<const DBImpl::ExecutorPeers> DBImpl::SnapshotExecutorPeers(
    uint64_t* epoch, std::shared_ptr<const SlotOwners>* owners) const {
  std::lock_guard<std::mutex> lock(topology_mu_);
  if (epoch != nullptr) {
    *epoch = replica_config_epoch_.load(std::memory_order_relaxed);
  }
  if (owners != nullptr) *owners = slot_owners_;
  return executor_peers_;
}

std::shared_ptr<const DBImpl::SlotOwners> DBImpl::SnapshotSlotOwners() const {
  std::lock_guard<std::mutex> lock(topology_mu_);
  return slot_owners_;
}

void DBImpl::ConnectSlotOwners(const Options& raw_options) {
  const auto compute_nodes = BuildComputePeers(raw_options);
  auto bindings = main_authority_.replica_slot_owners;
  if (bindings.empty()) {
    const auto& ids = my_config::g_xz_config.GetReplicaSlotOwnerNodeIds();
    for (int slot = 1; slot <= raw_options.copy_cnt; ++slot) {
      bindings.emplace_back(
          slot, ids.empty() ? compute_nodes[slot % compute_nodes.size()].node_id
                            : ids.at(slot - 1));
    }
  }
  SlotOwners owners;
  for (const auto& [slot_id, owner_id] : bindings) {
    const int slot = static_cast<int>(slot_id);
    const auto node_it =
        std::find_if(compute_nodes.begin(), compute_nodes.end(),
                     [id = owner_id](const ComputePeer& node) {
                       return node.node_id == id;
                     });
    if (node_it == compute_nodes.end()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "replica slot owner is not a compute node", slot, owner_id);
      std::abort();
    }
    const std::string address =
        node_it->ip + ":" + std::to_string(node_it->port);
    auto* client = grpc_client_cache.GetClientHighParallel(address).get();
    WaitForStartupPeer(client);
    owners.push_back(SlotOwnerPeer{.slot = slot,
                                   .owner_node_id = owner_id,
                                   .owner_epoch = 1,
                                   .client = client});
    if (type == kMain && spdk_env_ != nullptr) {
      spdk_env_->AuthorizeCommittedRetirement(slot, owner_id);
    }
  }
  std::lock_guard<std::mutex> lock(topology_mu_);
  slot_owners_ = std::make_shared<const SlotOwners>(std::move(owners));
}

Status ResolveReopenSlots(const MainAuthorityRecord& record, int copies,
                          uint32_t self, int* primary, std::set<int>* owned) {
  if (record.state != MainAuthorityState::kReady || copies < 0 ||
      record.current_primary_slot > static_cast<uint32_t>(copies) ||
      !record.replica_config_epoch ||
      record.replica_slot_owners.size() != static_cast<size_t>(copies))
    return Status::Aborted("invalid reopen topology");
  std::set<uint32_t> seen{record.current_primary_slot};
  if (owned) owned->clear();
  for (auto [slot, node] : record.replica_slot_owners) {
    if (slot > static_cast<uint32_t>(copies) || !seen.insert(slot).second ||
        std::find(record.ordered_live_compute_nodes.begin(),
                  record.ordered_live_compute_nodes.end(),
                  node) == record.ordered_live_compute_nodes.end())
      return Status::Aborted("invalid reopen replica owner");
    if (owned && node == self) owned->insert(slot);
  }
  *primary = record.current_primary_slot;
  return Status::OK();
}

Status DBImpl::OpenOwnedReplicaSlots() {
  if (type != kMain && type != kClient) return Status::OK();
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  const auto& configured_slots = my_config::g_xz_config.GetOwnedReplicaSlots();
  std::set<int> owned_slots(configured_slots.begin(), configured_slots.end());
  if (!options_.create_if_missing && main_authority_version_ >= 0) {
    int primary;
    auto status = ResolveReopenSlots(main_authority_, options_.copy_cnt, self,
                                     &primary, &owned_slots);
    if (!status.ok()) return status;
    if (primary != options_.which_copy)
      return Status::Aborted("reopen primary changed");
  } else if (owned_slots.empty()) {
    const std::string& cluster_prefix =
        my_config::g_xz_config.GetClusterIpPrefix();
    std::vector<uint32_t> compute_node_ids;
    compute_node_ids.push_back(static_cast<uint32_t>(
        my_config::LastOctetAfterPrefix(my_config::g_xz_config.GetMainNodeIp(),
                                        cluster_prefix) -
        1));
    for (const auto& ip : options_.client_rpc_server_ip) {
      compute_node_ids.push_back(static_cast<uint32_t>(
          my_config::LastOctetAfterPrefix(ip, cluster_prefix) - 1));
    }
    std::vector<int> owner_ids =
        my_config::g_xz_config.GetReplicaSlotOwnerNodeIds();
    if (!owner_ids.empty() &&
        owner_ids.size() != static_cast<size_t>(options_.copy_cnt)) {
      return Status::InvalidArgument(
          "replica slot owner list does not match copy count");
    }
    const auto owners = SnapshotSlotOwners();
    for (const auto& peer : *owners) {
      if (peer.owner_node_id == self) owned_slots.insert(peer.slot);
    }
    if (owners->empty()) {
      for (int slot = 1; slot <= options_.copy_cnt; ++slot) {
        const uint32_t owner_id =
            owner_ids.empty() ? compute_node_ids[static_cast<size_t>(slot) %
                                                 compute_node_ids.size()]
                              : static_cast<uint32_t>(
                                    owner_ids[static_cast<size_t>(slot - 1)]);
        if (owner_id == self) owned_slots.insert(slot);
      }
    }
  }
  for (int slot = 1; slot <= options_.copy_cnt; ++slot) {
    if (slot_envs_.find(slot) == slot_envs_.end()) {
      slot_envs_[slot].reset(Env::NewSlotBoundEnv(spdk_env_, slot));
    }
  }
  std::lock_guard<std::mutex> lock(owned_slots_mu_);
  for (int slot : owned_slots) {
    auto env_it = slot_envs_.find(slot);
    if (env_it == slot_envs_.end()) {
      slot_envs_[slot].reset(Env::NewSlotBoundEnv(spdk_env_, slot));
    }
    auto owner = std::make_shared<ReplicaSlotOwner>(this, slot, 1);
    Status s = owner->OpenAndRecover(options_.create_if_missing);
    if (!s.ok()) return s;
    replica_slots_[slot] = std::move(owner);
  }
  return Status::OK();
}

std::shared_ptr<ReplicaSlotOwner> DBImpl::GetReplicaSlotOwner(int slot) const {
  std::lock_guard<std::mutex> lock(owned_slots_mu_);
  const auto it = replica_slots_.find(slot);
  return it == replica_slots_.end() ? nullptr : it->second;
}

std::set<ProcessIdentity> DBImpl::SurvivingCompletionHolders() {
  std::set<ProcessIdentity> holders{LocalProcessIdentity()};
  std::lock_guard lock(membership_live_mu_);
  for (const auto id : explicit_live_followers_) {
    const auto boot = follower_boot_incarnations_.find(id);
    if (boot != follower_boot_incarnations_.end() && boot->second != 0) {
      holders.insert({id, boot->second});
    }
  }
  return holders;
}

void DBImpl::RefreshSurvivingCompletionHoldersLocked() {
  versions_->SetSurvivingCompletionHolders(SurvivingCompletionHolders());
}

void DBImpl::RecordSourceTableRetirement(const SourceTableKey& key,
                                         ProcessIdentity expected,
                                         const RetireReplicaMemReply& reply) {
  MutexLock lock(&mutex_);
  if (reply.retired() && reply.holder_node_id() == expected.physical_node_id &&
      reply.holder_boot_inc() == expected.boot_inc) {
    versions_->RecordSourceTableHolderRetirement(key, expected);
  } else if (IsComputeNodeExplicitlyLive(expected.physical_node_id)) {
    retry_source_table_retirements_.insert(key);
  }
}

void DBImpl::RetireMemReplicaForSlot(int slot, int source_index,
                                     uint64_t mem_seq, uint64_t config_epoch,
                                     uint64_t source_boot_inc) {
  if (source_boot_inc == 0 || config_epoch == 0 || mem_seq == 0 ||
      slot < kAllMemReplicaSlots || slot >= mem_replica_slot_stride_ ||
      source_index < 0 ||
      source_index >= static_cast<int>(compute_node_ids_.size())) {
    return;
  }
  const uint32_t source = compute_node_ids_[source_index];
  RetireReplicaMemArg request;
  request.set_target_slot(slot);
  request.set_source_node_id(source);
  request.set_mem_seq(mem_seq);
  request.set_source_boot_inc(source_boot_inc);
  request.set_config_epoch(config_epoch);
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  if (slot == kAllMemReplicaSlots) {
    const SourceTableKey key{source, source_boot_inc, mem_seq};
    const auto surviving = SurvivingCompletionHolders();
    std::set<ProcessIdentity> required;
    {
      MutexLock lock(&mutex_);
      const auto& completions = versions_->SourceTableCompletions();
      const auto entry = completions.find(key);
      if (entry == completions.end()) return;
      for (const auto& holder : entry->second.required_holders) {
        if (surviving.contains(holder) &&
            !entry->second.retired_holders.contains(holder)) {
          required.insert(holder);
        }
      }
    }
    for (const auto& holder : required) {
      const auto id = holder.physical_node_id;
      if (!IsComputeNodeExplicitlyLive(id)) continue;
      if (id == self) {
        RetireReplicaMemReply reply;
        HandleRetireReplicaMem(request, &reply);
        RecordSourceTableRetirement(key, holder, reply);
        continue;
      }

      const auto peer = std::find_if(
          compute_nodes_.begin(), compute_nodes_.end(),
          [id](const auto& candidate) { return candidate.node_id == id; });
      if (peer == compute_nodes_.end() || peer->client == nullptr) continue;
      const auto callbacks = replica_mem_retirement_callbacks_;
      peer->client->CallAsyncCallback<RetireReplicaMemArg,
                                      RetireReplicaMemReply>(
          &XzxzServiceTest::Stub::PrepareAsyncRetireReplicaMem, request,
          [callbacks, key, holder](const grpc::Status& status,
                                   const RetireReplicaMemReply& reply) {
            std::lock_guard lock(callbacks->mutex);
            if (callbacks->db != nullptr) {
              callbacks->db->RecordSourceTableRetirement(
                  key, holder, status.ok() ? reply : RetireReplicaMemReply{});
            }
          },
          {std::chrono::system_clock::now() + std::chrono::seconds(5), true});
    }
    return;
  }
  const auto peers = SnapshotExecutorPeers();
  // An old binding can have copies at both its original and repaired holders.
  for (const auto& peer : *peers) {
    if (peer.node_id == self) {
      RetireReplicaMemReply reply;
      HandleRetireReplicaMem(request, &reply);
    } else {
      peer.client
          ->CallAsyncFireAndForget<RetireReplicaMemArg, RetireReplicaMemReply>(
              &XzxzServiceTest::Stub::PrepareAsyncRetireReplicaMem, request);
    }
  }
}

void DBImpl::VerifyJoinedComputeBindings() {
  if (spdk_env_ == nullptr) return;
  const auto self = LocalProcessIdentity();
  const auto& config = my_config::g_xz_config;
  auto binding = spdk_env_->VerifyComputeBinding(
      self.physical_node_id, self.boot_inc, config.GetMainNodeIp());
  const auto& ips = config.GetClientNodeRpcIpList();
  std::map<uint32_t, uint64_t> boots;
  {
    std::lock_guard lock(membership_live_mu_);
    boots = follower_boot_incarnations_;
  }
  for (int i = 0; binding.ok() && i < options_.client_cnt; ++i) {
    const auto id = static_cast<uint32_t>(
        my_config::LastOctetAfterPrefix(ips[i], config.GetClusterIpPrefix()) -
        1);
    const auto boot = boots.find(id);
    binding =
        boot == boots.end()
            ? Status::Corruption("missing compute boot in join roster", ips[i])
            : spdk_env_->VerifyComputeBinding(id, boot->second, ips[i]);
  }
  if (!binding.ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr("compute join: ",
                                                   binding.ToString());
    std::abort();
  }
}

void DBImpl::ConnectToClientAndCopyNodes(const Options& raw_options) {
  grpc_to_client_node.reserve(raw_options.client_cnt);

  for (int i = 0; i < raw_options.client_cnt; ++i) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "client_node:", raw_options.client_rpc_server_ip[i],
        raw_options.client_rpc_server_port[i]);

    {
      std::string ip = raw_options.client_rpc_server_ip[i];
      int port = raw_options.client_rpc_server_port[i];
      std::string server_address = ip + ":" + std::to_string(port);
      grpc_to_client_node.emplace_back(
          grpc_client_cache.GetClientHighParallel(server_address).get());
      const std::string& cluster_prefix =
          my_config::g_xz_config.GetClusterIpPrefix();
      client_follower_node_ids_.push_back(static_cast<uint32_t>(
          my_config::LastOctetAfterPrefix(ip, cluster_prefix) - 1));
      {
        std::lock_guard lock(membership_live_mu_);
        explicit_live_followers_.insert(client_follower_node_ids_.back());
      }
      WaitForStartupPeer(grpc_to_client_node.back());
    }
  }

  thread_safe_print::ThreadSafePrintLineToAllert("connect to other nodes ok");

  ConnectSlotOwners(raw_options);

  AllNodesInitOkArg aarg;
  for (int i = 0; i < raw_options.client_cnt; ++i) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "client_node:", raw_options.client_rpc_server_ip[i],
        raw_options.client_rpc_server_port[i]);
    {
      const auto call =
          XZ_GRPC_SYNC_CALL(grpc_to_client_node[i], AllNodesInitOk, aarg);
      RequireStartupRpc(*call->GetStatus(), "AllNodesInitOk");
    }
  }
}

namespace {

std::atomic<bool> other_node_init_ok{false};
}  // namespace

namespace {

#ifdef REPLICA_MEM
bool DoWritePrt(DBImpl* owner, WriteRptArg& request) {
  if (owner == nullptr) {
    return false;
  }
  const uint64_t which_node = request.which_node();
  const uint64_t which_mem = request.which_mem();
  if (owner->tmp_mem_in_copy_node_lock == nullptr) {
    return false;
  }
  const int target_slot = request.target_slot();

  std::vector<std::string> batches;
  batches.reserve(static_cast<size_t>(request.batches_size()));
  for (auto& batch : *request.mutable_batches()) {
    batches.emplace_back(std::move(batch));
  }
  if (batches.empty()) {
    return false;
  }

  size_t append_bytes = 0;
  for (const auto& batch : batches) {
    append_bytes += batch.size();
  }

  if (append_bytes > std::numeric_limits<uint32_t>::max()) return false;
  const size_t shard =
      static_cast<size_t>(which_node) *
          static_cast<size_t>(owner->mem_replica_slot_stride_) +
      static_cast<size_t>(target_slot);
  if (shard >= owner->tmp_mem_in_copy_node.size()) return false;
  pthread_spin_lock(&owner->tmp_mem_in_copy_node_lock[shard]);

  auto& groups = owner->tmp_mem_in_copy_node[shard][request.source_boot_inc()];
  bool duplicate = false;
  TmpMemData* group = groups.GroupForAppend(request.config_epoch(), which_mem,
                                            request.batch_id(), &duplicate);
  if (group == nullptr) {
    pthread_spin_unlock(&owner->tmp_mem_in_copy_node_lock[shard]);
    return duplicate;
  }
  if (group->batch_count == 0) {
    group->writer_generation = request.writer_generation();
    group->wal_file_number = request.wal_file_number();
  } else if (group->writer_generation != request.writer_generation() ||
             group->wal_file_number != request.wal_file_number()) {
    pthread_spin_unlock(&owner->tmp_mem_in_copy_node_lock[shard]);
    return false;
  }
  auto& dst = group->tmp_data;
  dst.reserve(dst.size() + 12 + append_bytes);
  PutFixed64(&dst, request.batch_id());
  PutFixed32(&dst, static_cast<uint32_t>(append_bytes));
  ++group->batch_count;
  for (auto& batch : batches) {
    dst.append(batch);
  }

  pthread_spin_unlock(&owner->tmp_mem_in_copy_node_lock[shard]);
  return true;
}
#endif  // REPLICA_MEM

}  // namespace

void DBImpl::HandleMakeAndRegisterWritableFilePb(
    const MakeAndRegisterWritableFilePbArg& request,
    MakeAndRegisterWritableFilePbReply* reply) {
  const auto writer = spdk_env::ReplicaFlushWriter(request);
  if (reply == nullptr || request.target_slot() < 0 || !writer) return;
  const auto slot_owner = GetReplicaSlotOwner(request.target_slot());
  auto env_it = slot_envs_.find(request.target_slot());
  if (env_it == slot_envs_.end() ||
      (request.config_epoch() != 0 &&
       request.config_epoch() <
           replica_config_epoch_.load(std::memory_order_acquire)) ||
      (slot_owner != nullptr &&
       request.owner_epoch() != slot_owner->owner_epoch())) {
    return;
  }

  if (slot_owner != nullptr)
    slot_owner->RegisterPendingOutput(request.num(), *writer);
  const int copy_budget_sec =
      (spdk_env::kBlobfsProxyCopyRegisterDeadlineMs + 999) / 1000;
  spdk_env::DistributedEnvClient::FileRpcBudgetGuard file_rpc_budget(
      copy_budget_sec);
  WritableFile* file = nullptr;
  Status s = env_it->second->NewWritableFileWithEasyFileName(
      request.file_name(), &file, 0, true, &*writer);
  if (!s.ok() || file == nullptr || file->GetBlobMeta() == nullptr) {
    if (slot_owner != nullptr)
      slot_owner->UnregisterPendingOutput(request.num());
    delete file;
    return;
  }
  file->SetDeferPublishToBatch(true);
  spdk_env::BlobfsDistributedFileMeta meta = *file->GetBlobMeta();
  delete file;
  if (!meta.HasCompleteBlobfsMeta()) {
    if (slot_owner != nullptr)
      slot_owner->UnregisterPendingOutput(request.num());
    return;
  }
  replica_flush_registered_files_.fetch_add(1, std::memory_order_relaxed);
  spdk_env::BlobfsDistributedFileMeta2BlobfsDistributedFileMetaPb(meta, reply);
}

void DBImpl::HandlePrepareReplicaSstBatch(
    const PrepareReplicaSstBatchArg& request,
    PrepareReplicaSstBatchReply* reply) {
  if (reply == nullptr) return;
  if (slot_envs_.find(request.target_slot()) == slot_envs_.end() ||
      request.config_epoch() <
          replica_config_epoch_.load(std::memory_order_acquire) ||
      request.owner_epoch() == 0 || request.owner_boot_inc() == 0 ||
      request.storage_generation() !=
          SlotRebindGeneration(request.target_slot()) ||
      replica_sst_pool_stopping_.load(std::memory_order_acquire)) {
    reply->set_error("replica SST batch rejected: unavailable or stale");
    return;
  }
  if (!EnqueueReplicaSstBatch(request)) {
    reply->set_error("replica SST worker is shutting down");
    return;
  }
  reply->set_accepted(true);
}

void DBImpl::HandleReportReplicaFilesReady(
    const ReportReplicaFilesReadyArg& request,
    ReportReplicaFilesReadyReply* reply) {
  if (reply == nullptr) return;
  const auto discard_deferred = [&] {
    if (spdk_env_ == nullptr || !spdk_env_->SupportsDeferredBlobPublish())
      return;
    for (const auto& file : request.results()) {
      reply->add_discard_temp_file_numbers(file.file_number());
    }
  };
  ExecutorActivity activity(
      this, {request.executor_node_id(), request.executor_boot_inc()});
  if (!activity.admitted()) {
    reply->set_error("replica file publisher is fenced");
    discard_deferred();
    return;
  }
  auto slot = GetReplicaSlotOwner(request.target_slot());
  if (slot == nullptr) {
    reply->set_error("replica slot owner unavailable");
    discard_deferred();
    return;
  }
  slot->HandleReportReplicaFilesReady(request, reply);
}

DBImpl::SlotActiveCopyGuard::SlotActiveCopyGuard(SlotCopyState& state) {
  std::lock_guard lock(state.copy_mu);
  if (!state.paused) {
    ++state.active;
    state_ = &state;
  }
}

DBImpl::SlotActiveCopyGuard::~SlotActiveCopyGuard() {
  if (state_ == nullptr) return;
  std::lock_guard lock(state_->copy_mu);
  if (--state_->active == 0) state_->copy_cv.notify_all();
}

DBImpl::SlotCompactionGuard::SlotCompactionGuard(SlotCopyState* state)
    : state_(state) {
  if (state_ != nullptr) {
    state_->active_compactions.fetch_add(1, std::memory_order_relaxed);
  }
}

DBImpl::SlotCompactionGuard::~SlotCompactionGuard() {
  if (state_ != nullptr) {
    state_->active_compactions.fetch_sub(1, std::memory_order_release);
  }
}

DBImpl::SlotCompactionGuard& DBImpl::SlotCompactionGuard::operator=(
    SlotCompactionGuard&& other) noexcept {
  SlotCompactionGuard replacement(std::move(other));
  std::swap(state_, replacement.state_);
  return *this;
}

DBImpl::SlotCompactionGuard DBImpl::AcquireSlotCompactionGuard(int slot) {
  const auto it = slot_copy_state_.find(slot);
  return SlotCompactionGuard(it == slot_copy_state_.end() ? nullptr
                                                          : &it->second);
}

std::vector<DBImpl::SlotActiveCopyGuard> DBImpl::AcquireReplicaCopySources(
    int target_slot, std::vector<int>* sources) {
  std::vector<SlotActiveCopyGuard> guards;
  guards.reserve(sources->size());
  std::erase_if(*sources, [&](int source) {
    const auto it = slot_copy_state_.find(source);
    if (source == target_slot || it == slot_copy_state_.end()) return true;
    SlotActiveCopyGuard guard(it->second);
    if (!guard.acquired()) return true;
    guards.push_back(std::move(guard));
    return false;
  });
  return guards;
}

bool DBImpl::PauseAndDrainReplicaCopiesForSlot(int slot) {
  const auto it = slot_copy_state_.find(slot);
  if (it == slot_copy_state_.end()) return false;
  return PauseAndDrainReplicaCopies(
      it->second, db_impl_detail::kAddReplicaSubcompactionQuiesceTimeoutSec);
}

bool DBImpl::PauseAndDrainReplicaCopies(SlotCopyState& state, int timeout_sec) {
  std::unique_lock lock(state.copy_mu);
  state.paused = true;
  state.copy_cv.notify_all();
  return state.copy_cv.wait_for(lock, std::chrono::seconds(timeout_sec),
                                [&] { return state.active == 0; });
}

void DBImpl::ResumeReplicaCopiesForSlot(int slot) {
  auto& state = slot_copy_state_.at(slot);
  std::lock_guard lock(state.copy_mu);
  state.paused = false;
}

Status DBImpl::ReclaimReplicaSst(
    int slot, uint64_t storage_generation,
    const spdk_env::BlobfsDistributedFileMeta& meta,
    std::vector<spdk_env::BlockReturnExtent>& extents, Env* env) {
  return ReclaimReplicaSst(slot_copy_state_.at(slot), slot, storage_generation,
                           meta, extents, env);
}

Status DBImpl::ReclaimReplicaSst(
    SlotCopyState& state, int slot, uint64_t storage_generation,
    const spdk_env::BlobfsDistributedFileMeta& meta,
    std::vector<spdk_env::BlockReturnExtent>& extents, Env* env) {
  std::lock_guard lock(state.cleanup_mu);
  if (state.rebind_generation.load(std::memory_order_acquire) !=
      storage_generation) {
    return Status::OK();
  }
  const Status removed = env->RemoveDeferredBlob(meta);
  if (!removed.ok()) return removed;
  if (!extents.empty())
    env->ReturnDataBlockExtents(std::exchange(extents, {}), slot);
  return Status::OK();
}

void DBImpl::DeallocateReplicaSstBlocks(
    SlotCopyState& state, int slot, uint64_t storage_generation,
    std::vector<spdk_env::BlockReturnExtent>& extents, Env* env) {
  std::lock_guard lock(state.cleanup_mu);
  if (state.rebind_generation.load(std::memory_order_acquire) ==
          storage_generation &&
      !extents.empty()) {
    env->ReturnDataBlockExtents(std::exchange(extents, {}), slot);
  }
}

bool DBImpl::EnqueueReplicaSstBatch(const PrepareReplicaSstBatchArg& request) {
  std::lock_guard<std::mutex> pool_lock(replica_sst_pool_mu_);
  if (replica_sst_pool_ == nullptr ||
      replica_sst_pool_stopping_.load(std::memory_order_acquire)) {
    return false;
  }
  struct WorkItem {
    DBImpl* db;
    PrepareReplicaSstBatchArg request;
  };
  auto* work = new WorkItem{this, request};
  replica_sst_pool_->PostWork(
      [](void* opaque) {
        std::unique_ptr<WorkItem> item(static_cast<WorkItem*>(opaque));
        item->db->ExecuteReplicaSstBatch(std::move(item->request));
      },
      work);
  return true;
}

DBImpl::ExecutorActivity::ExecutorActivity(DBImpl* db, ExecutorOwner owner)
    : ExecutorActivity(db->executor_outputs_mu_, db->executor_activities_,
                       db->confirmed_compute_failures_, owner) {}

DBImpl::ExecutorActivity::ExecutorActivity(
    std::mutex& mutex, ExecutorActivities& calls,
    const std::map<uint32_t, ConfirmedComputeFailure>& failures,
    ExecutorOwner owner)
    : mutex_(mutex), calls_(calls), owner_(owner) {
  std::lock_guard lock(mutex_);
  const auto fenced = failures.find(owner.first);
  if (owner.second == 0 ||
      (fenced != failures.end() && fenced->second.Fences(owner.second)))
    return;
  ++calls_.active[owner_];
  admitted_ = true;
}

DBImpl::ExecutorActivity::~ExecutorActivity() {
  if (!admitted_) return;
  std::lock_guard lock(mutex_);
  const auto it = calls_.active.find(owner_);
  if (--it->second == 0) {
    calls_.active.erase(it);
    calls_.cv.notify_all();
  }
}

DeferredDbWaiters::Completion DBImpl::ExecutorActivity::HoldUntilSettled(
    std::shared_ptr<ExecutorActivity> activity,
    DeferredDbWaiters::Completion settle) {
  return [activity = std::move(activity),
          settle = std::move(settle)](const Status& status) mutable {
    settle(status);
    activity.reset();
  };
}

void DBImpl::ExecuteReplicaSstBatch(PrepareReplicaSstBatchArg request) {
  const bool remote =
      request.owner_node_id() != LocalProcessIdentity().physical_node_id;
  const ExecutorOwner owner{request.owner_node_id(), request.owner_boot_inc()};
  std::optional<ExecutorActivity> activity;
  if (remote) {
    activity.emplace(this, owner);
    if (!activity->admitted()) return;
  }
  const int target_slot = request.target_slot();
  auto env_it = slot_envs_.find(target_slot);
  if (env_it == slot_envs_.end()) return;
  Env* dest_env = env_it->second.get();
  std::vector<int> sources;
  sources.push_back(request.primary_source_slot());
  for (int source : request.fallback_source_slots()) {
    if (std::find(sources.begin(), sources.end(), source) == sources.end()) {
      sources.push_back(source);
    }
  }
  std::vector<ReplicaSstFileResult> file_results;
  std::vector<FileMetaData> batch_files;
  batch_files.reserve(request.files().size());
  for (const auto& file_task : request.files()) {
    FileMetaData file;
    file.number = file_task.file_number();
    file.file_size = file_task.file_size();
    batch_files.push_back(file);
  }
  std::vector<std::vector<spdk_env::BlockReturnExtent>> per_file_extents;
  std::vector<spdk_env::BlobfsDistributedFileMeta> metas;
  uint64_t failed_file_number = 0;
  uint64_t total_bytes = 0;
  bool ok = !batch_files.empty();
  std::string error;
  if (ok) {
    Status copied;
    {
      SlotActiveCopyGuard guard(slot_copy_state_.at(target_slot));
      if (wait_main_.waiting) return;
      if (!guard.acquired() ||
          SlotRebindGeneration(target_slot) != request.storage_generation()) {
        copied = Status::Aborted("replica copy storage generation changed");
      } else {
        auto source_guards = AcquireReplicaCopySources(target_slot, &sources);
        copied = CopyReplicaSstBatch(spdk_env_, dest_env, options_, dbname_,
                                     target_slot, request.attempt_id(), sources,
                                     &batch_files, &per_file_extents,
                                     &failed_file_number, &metas);
      }
    }
    if (!copied.ok()) {
      ok = false;
      error = copied.ToString();
      std::fprintf(
          stderr,
          "elsm_replica_executor_error node=%u slot=%d edit_id=%llu "
          "attempt_id=%llu file=%llu err=%s\n",
          self_compute_id_.load(std::memory_order_relaxed), target_slot,
          static_cast<unsigned long long>(request.edit_id()),
          static_cast<unsigned long long>(request.attempt_id()),
          static_cast<unsigned long long>(failed_file_number), error.c_str());
    } else {
      file_results.reserve(batch_files.size());
      for (size_t i = 0; i < batch_files.size(); ++i) {
        file_results.emplace_back();
        ReplicaSstFileResult& file_result = file_results.back();
        file_result.set_file_number(batch_files[i].number);
        file_result.set_file_size(batch_files[i].file_size);
        file_result.set_ok(true);
        if (metas[i].HasCompleteBlobfsMeta()) {
          const auto encoded = metas[i].EncodeMeta();
          file_result.set_encoded_meta(encoded.data(), encoded.size());
          file_result.set_pool_ready_version(metas[i].GetPoolReadyVersion());
#ifdef ELSMTREE_BLOB_META
          file_result.set_create_rpc_ns(metas[i].GetCreateRpcNs());
#endif
        }
        total_bytes += batch_files[i].file_size;
      }
    }
  }
  if (!ok) {
    replica_sst_prepare_failures_.fetch_add(1, std::memory_order_relaxed);
    file_results.clear();
    for (const auto& file_task : request.files()) {
      ReplicaSstFileResult failed;
      failed.set_file_number(file_task.file_number());
      failed.set_ok(false);
      failed.set_error(error.empty() ? "batch aborted" : error);
      file_results.push_back(std::move(failed));
    }
  } else {
    replica_sst_prepared_files_.fetch_add(file_results.size(),
                                          std::memory_order_relaxed);
    replica_sst_prepared_bytes_.fetch_add(total_bytes,
                                          std::memory_order_relaxed);
  }

  const auto receipt_key = [&](size_t i) -> SstCopyOutputKey {
    return {target_slot,           request.storage_generation(),
            request.owner_epoch(), request.edit_id(),
            request.attempt_id(),  batch_files[i].number};
  };
  if (remote && ok) {
    std::lock_guard lock(executor_outputs_mu_);
    for (size_t i = 0; i < batch_files.size(); ++i) {
      if (!metas[i].HasCompleteBlobfsMeta() && per_file_extents[i].empty())
        continue;
      sst_copy_output_receipts_[owner].emplace(receipt_key(i),
                                               std::move(per_file_extents[i]));
    }
  }

  ReportReplicaFilesReadyArg report;
  report.set_target_slot(target_slot);
  report.set_owner_epoch(request.owner_epoch());
  report.set_edit_id(request.edit_id());
  report.set_attempt_id(request.attempt_id());
  report.set_storage_generation(request.storage_generation());
  report.set_executor_node_id(self_compute_id_.load(std::memory_order_relaxed));
  report.set_executor_boot_inc(LocalProcessIdentity().boot_inc);
  for (const auto& result : file_results) *report.add_results() = result;
  ReportReplicaFilesReadyReply report_reply;
  bool delivered = false;
  if (request.owner_node_id() ==
      self_compute_id_.load(std::memory_order_relaxed)) {
    HandleReportReplicaFilesReady(report, &report_reply);
    delivered = true;
  } else {
    const auto executors = SnapshotExecutorPeers();
    const auto owner = std::find_if(
        executors->begin(), executors->end(), [&](const ComputePeer& p) {
          return p.node_id == request.owner_node_id();
        });
    if (owner == executors->end()) {
      return;
    } else {
      XzGrpcAttemptOptions opts;
      opts.deadline =
          std::chrono::system_clock::now() + std::chrono::seconds(5);
      auto call = owner->client->CallSync<ReportReplicaFilesReadyArg,
                                          ReportReplicaFilesReadyReply>(
          &XzxzServiceTest::Stub::ReportReplicaFilesReady, report, opts);
      delivered = call->GetStatus()->ok();
      if (delivered) call->GetReplyMove(report_reply);
    }
  }
  if (delivered && ok) {
    const auto& discard = report_reply.discard_temp_file_numbers();
    for (size_t i = 0; i < batch_files.size(); ++i) {
      const bool discarded = std::find(discard.begin(), discard.end(),
                                       batch_files[i].number) != discard.end();
      if (remote) {
        if (!discarded &&
            (!report_reply.accepted() || !report_reply.error().empty())) {
          continue;
        }
        std::lock_guard lock(executor_outputs_mu_);
        const auto receipts = sst_copy_output_receipts_.find(owner);
        if (receipts != sst_copy_output_receipts_.end()) {
          const auto receipt = receipts->second.find(receipt_key(i));
          if (receipt != receipts->second.end()) {
            per_file_extents[i] = std::move(receipt->second);
            receipts->second.erase(receipt);
          }
          if (receipts->second.empty())
            sst_copy_output_receipts_.erase(receipts);
        }
      }
      if (!discarded) continue;
      if (!metas[i].HasCompleteBlobfsMeta()) continue;
      const auto reclaimed =
          ReclaimReplicaSst(target_slot, request.storage_generation(), metas[i],
                            per_file_extents[i], dest_env);
      if (remote && !reclaimed.ok()) {
        std::lock_guard lock(executor_outputs_mu_);
        sst_copy_output_receipts_[owner].emplace(
            receipt_key(i), std::move(per_file_extents[i]));
      }
    }
  }
}

void DBImpl::HandleWriteRpt(WriteRptArg& request, WriteRptReply* reply) {
#ifdef REPLICA_MEM
  if (request.target_slot() < 0 ||
      request.target_slot() >= mem_replica_slot_stride_ ||
      request.config_epoch() == 0 || request.batch_id() == 0 ||
      request.wal_file_number() == 0 ||
      request.which_node() >= compute_node_ids_.size()) {
    return;
  }
  DBImpl::ExecutorActivity activity(
      this,
      {compute_node_ids_[request.which_node()], request.source_boot_inc()});
  if (activity.admitted()) reply->set_accepted(DoWritePrt(this, request));
#else
  (void)request;
  (void)reply;
#endif
}

void DBImpl::HandleRetireReplicaMem(const RetireReplicaMemArg& request,
                                    RetireReplicaMemReply* reply) {
  RetireLocalMemReplica(
      request,
      {self_compute_id_.load(std::memory_order_relaxed), ProcessBootInc()},
      compute_node_ids_, mem_replica_slot_stride_, tmp_mem_in_copy_node,
      tmp_mem_in_copy_node_lock, reply);
}

void DBImpl::RetireLocalMemReplica(
    const RetireReplicaMemArg& request, ProcessIdentity self,
    const std::vector<uint32_t>& compute_nodes, int slot_stride,
    std::vector<std::map<uint64_t, ReplicatedMemGroups<TmpMemData>>>& shards,
    pthread_spinlock_t* locks, RetireReplicaMemReply* reply) {
  const auto source = std::find(compute_nodes.begin(), compute_nodes.end(),
                                request.source_node_id());
  const int slot = request.target_slot();
  if (source == compute_nodes.end() || request.source_boot_inc() == 0 ||
      request.mem_seq() == 0 || request.config_epoch() == 0 ||
      slot < kAllMemReplicaSlots || slot >= slot_stride) {
    reply->set_status("invalid replica memory retirement");
    return;
  }
  const size_t source_index = source - compute_nodes.begin();
  const int begin = slot == kAllMemReplicaSlots ? 0 : slot;
  const int end = slot == kAllMemReplicaSlots ? slot_stride : slot + 1;
  for (int target = begin; target < end; ++target) {
    const size_t shard = source_index * slot_stride + target;
    if (locks == nullptr || shard >= shards.size()) continue;
    pthread_spin_lock(&locks[shard]);
    shards[shard][request.source_boot_inc()].Retire(request.config_epoch(),
                                                    request.mem_seq());
    pthread_spin_unlock(&locks[shard]);
  }
  reply->set_retired(true);
  reply->set_holder_node_id(self.physical_node_id);
  reply->set_holder_boot_inc(self.boot_inc);
}

uint64_t DBImpl::EnsureGcDbIncarnation() {
  auto* zk = spdk_env_ == nullptr ? nullptr : spdk_env_->GetZookeeperClient();
  if (zk == nullptr) return 0;

  std::lock_guard lock(gc_slots_mu_);
  if (gc_db_incarnation_ != 0) return gc_db_incarnation_;
  if (gc_zk_ == nullptr)
    gc_zk_ = std::make_unique<ZookeeperVersionBlockGcZk>(zk);

  const std::string path = "/elsm_version_gc/db_incarnation";
  std::string value;
  Status s = gc_zk_->GetNode(path, &value);
  if (s.IsNotFound()) {
    s = gc_zk_->EnsureParentPaths({"/elsm_version_gc"});
    if (!s.ok()) return 0;
    s = gc_zk_->CreateNode(path, "1",
                           spdk_env::ZkRequestPriority::kCommitCritical);
    if (s.ok()) {
      gc_db_incarnation_ = 1;
      return gc_db_incarnation_;
    }
    if (s.ToString() != spdk_env::ZkStatusFromRc(ZNODEEXISTS).ToString()) {
      return 0;
    }
    s = gc_zk_->GetNode(path, &value);
  }
  if (!s.ok()) return 0;

  uint64_t incarnation = 0;
  const char* end = value.data() + value.size();
  const auto result = std::from_chars(value.data(), end, incarnation);
  if (result.ec != std::errc{} || result.ptr != end || incarnation == 0) {
    return 0;
  }
  gc_db_incarnation_ = incarnation;
  return gc_db_incarnation_;
}

std::shared_ptr<VersionBlockGcSlot> DBImpl::GetOrCreateGcSlot(
    uint64_t pool_incarnation, int32_t slot_id) {
  const uint64_t db_incarnation = EnsureGcDbIncarnation();
  if (db_incarnation == 0) return nullptr;
  std::lock_guard lock(gc_slots_mu_);
  const auto key = std::make_pair(pool_incarnation, slot_id);
  const auto existing = gc_slots_.find(key);
  if (existing != gc_slots_.end()) return existing->second;
  auto slot = std::make_shared<VersionBlockGcSlot>(gc_zk_.get(), db_incarnation,
                                                   pool_incarnation, slot_id);
  if (!slot->InitializeLayout().ok()) return nullptr;
  gc_slots_.emplace(key, slot);
  return slot;
}

Status DBImpl::InitializeGcHolder() {
  VersionGcMeta meta;
  {
    MutexLock lock(&mutex_);
    versions_->SetVersionDestroyedCallback([this] { NotifyGcFloorReporter(); });
    meta = versions_->LastInstalledGcMeta();
  }
  const auto key = std::make_pair(meta.pool_incarnation, meta.slot_id);
  if (spdk_env_ == nullptr || spdk_env_->GetZookeeperClient() == nullptr) {
    gc_floor_tracker_.ResetForPool(key.first, key.second);
    return Status::OK();
  }

  if (type == kMain) {
    const auto gc_slot = GetOrCreateGcSlot(key.first, key.second);
    if (gc_slot == nullptr)
      return Status::IOError("primary GC slot unavailable");
    const auto local = LocalProcessIdentity();
    const auto holder = VersionBlockGcSlot::ComputeHolderName(
        local.physical_node_id, local.boot_inc);
    const auto status = gc_slot->AdmitOrRegisterHolder(holder, meta.vt_seq);
    if (!status.ok()) return status;
    MutexLock lock(&mutex_);
    gc_registered_holder_by_node_[local.physical_node_id] = holder;
  }
  {
    MutexLock lock(&mutex_);
    gc_floor_tracker_.ResetForPool(key.first, key.second);
    gc_floor_tracker_.OnFloorPublished(meta.vt_seq);
    gc_registered_holder_slot_ = key;
    if (key.first != 0) gc_registered_holder_slots_.insert(key);
  }
  return Status::OK();
}

bool DBImpl::CanAdmitLocalVersionLocked(
    const Version* v, bool has_continuous_pin_or_op_hold) const {
  const auto& meta = v->GcMeta();
  return has_continuous_pin_or_op_hold ||
         (gc_floor_tracker_.TracksPool(meta.pool_incarnation, meta.slot_id) &&
          gc_floor_tracker_.CanAdmitLocalVersion(v->GcVtSeq(), false));
}

void DBImpl::NotifyGcFloorReporter() {
  gc_floor_dirty_.store(true, std::memory_order_release);
  gc_bg_cv_.notify_one();
}

void DBImpl::UpdateGcHolderFloor() {
  std::pair<uint64_t, int32_t> key;
  uint64_t target_floor = 0;
  bool register_holder;
  {
    MutexLock lock(&mutex_);
    ReclaimRetiredSuperVersionsLocked();
    if (storage_failover_frozen_.load(std::memory_order_acquire)) return;
    const int32_t slot = options_.which_copy;
    const uint64_t pool = spdk_env_->GetPoolIncarnation(slot);
    if (pool == 0) return;
    key = {pool, slot};
    const uint64_t min_live = versions_->MinLiveVersionGcSeqLocked(pool, slot);
    register_holder = gc_registered_holder_slot_ != key;
    if (register_holder) {
      gc_floor_tracker_.ResetForPool(pool, slot);
      target_floor = min_live;
      if (!gc_floor_tracker_.TryReservePendingFloor(min_live, &target_floor) &&
          min_live != 0) {
        return;
      }
    } else if (!gc_floor_tracker_.TryReservePendingFloor(min_live,
                                                         &target_floor)) {
      return;
    }
  }

  const auto local = LocalProcessIdentity();
  const auto holder = VersionBlockGcSlot::ComputeHolderName(
      local.physical_node_id, local.boot_inc);
  const auto gc_slot = GetOrCreateGcSlot(key.first, key.second);
  Status status = Status::IOError("compute GC slot unavailable");
  if (gc_slot != nullptr &&
      !storage_failover_frozen_.load(std::memory_order_acquire)) {
    status = register_holder
                 ? gc_slot->AdmitOrRegisterHolder(holder, target_floor)
                 : gc_slot->UpdateHolderFloorMonotonic(holder, target_floor);
  }
  if (!status.ok()) {
    gc_floor_tracker_.OnFloorPublishFailed(target_floor);
    return;
  }
  gc_floor_tracker_.OnFloorPublished(target_floor);
  if (register_holder) {
    MutexLock lock(&mutex_);
    gc_registered_holder_slot_ = key;
    gc_registered_holder_slots_.insert(key);
    if (type == kMain) {
      gc_registered_holder_by_node_[local.physical_node_id] = holder;
    }
  }
}

std::set<std::string> DBImpl::BuildExpectedPrimaryGcHolders() {
  std::set<uint32_t> expected_nodes;
  const auto peers = SnapshotExecutorPeers();
  for (const auto& peer : *peers) expected_nodes.insert(peer.node_id);
  expected_nodes.insert(self_compute_id_.load(std::memory_order_relaxed));
  std::set<std::string> expected_holders;
  MutexLock lock(&mutex_);
  for (uint32_t node : expected_nodes) {
    const auto holder = gc_registered_holder_by_node_.find(node);
    expected_holders.insert(holder == gc_registered_holder_by_node_.end()
                                ? "cn_" + std::to_string(node) + "_unregistered"
                                : holder->second);
  }
  return expected_holders;
}

Status DBImpl::UnregisterFailedComputeGcHolder(ProcessIdentity dead) {
  if (spdk_env_->GetZookeeperClient() == nullptr) return Status::OK();
  int32_t slot;
  {
    MutexLock lock(&mutex_);
    slot = options_.which_copy;
  }
  const auto pool = spdk_env_->GetPoolIncarnation(slot);
  const auto gc_slot = pool == 0 ? nullptr : GetOrCreateGcSlot(pool, slot);
  if (gc_slot == nullptr) return Status::IOError("primary GC slot unavailable");

  const auto holder = VersionBlockGcSlot::ComputeHolderName(
      dead.physical_node_id, dead.boot_inc);
  const auto status = gc_slot->UnregisterHolder(holder);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    const auto entry =
        gc_registered_holder_by_node_.find(dead.physical_node_id);
    if (entry != gc_registered_holder_by_node_.end() &&
        entry->second == holder) {
      gc_registered_holder_by_node_.erase(entry);
    }
  }
  NotifyGcFloorReporter();
  RunPrimaryGcReclaim(false);
  return Status::OK();
}

bool DBImpl::RunPrimaryGcReclaim(bool final_pass) {
  std::lock_guard lock(gc_reclaim_mu_);
  if (gc_reclaim_paused_.load(std::memory_order_acquire) ||
      storage_failover_frozen_.load(std::memory_order_acquire) ||
      has_bg_error_.load(std::memory_order_acquire) ||
      (!final_pass && shutting_down_.load(std::memory_order_acquire))) {
    return false;
  }
  std::pair<uint64_t, int32_t> key;
  {
    MutexLock lock(&mutex_);
    const int32_t slot = options_.which_copy;
    key = {spdk_env_->GetPoolIncarnation(slot), slot};
    if (key.first == 0 || key != gc_registered_holder_slot_) return false;
  }
  const uint64_t pool = key.first;
  const int32_t slot = key.second;
  const auto gc_slot = GetOrCreateGcSlot(pool, slot);
  if (gc_slot == nullptr) return false;
  const auto expected_holders = BuildExpectedPrimaryGcHolders();
  GcReclaimStats stats;
  const auto status = gc_slot->ReclaimOnce(
      expected_holders, spdk_env_->GetDataBlockCount(slot),
      [this, pool, slot](uint64_t seq, const std::vector<uint64_t>& blocks,
                         uint32_t batch, bool final_batch) {
        if (storage_failover_frozen_.load(std::memory_order_acquire)) {
          return Status::Aborted("primary GC paused by storage failover");
        }
        return spdk_env_->ReleaseGcVersionBlocks(slot, pool, seq, blocks, batch,
                                                 final_batch);
      },
      256, &stats);
  gc_reclaimed_vts_.fetch_add(stats.reclaimed_vts, std::memory_order_relaxed);
  gc_reclaimed_blocks_.fetch_add(stats.reclaimed_blocks,
                                 std::memory_order_relaxed);
  gc_reclaim_cas_retries_.fetch_add(stats.cas_retries,
                                    std::memory_order_relaxed);
  gc_reclaim_skipped_aborted_.fetch_add(stats.skipped_aborted,
                                        std::memory_order_relaxed);
  if (enable_compaction_trace_ && (!status.ok() || stats.reclaimed_vts > 0)) {
    std::fprintf(stderr,
                 "elsm_version_gc node=%u slot=%d vts=%" PRIu64
                 " blocks=%" PRIu64 " status=%s\n",
                 self_compute_id_.load(std::memory_order_relaxed), slot,
                 stats.reclaimed_vts, stats.reclaimed_blocks,
                 status.ToString().c_str());
  }
  return status.ok() && stats.has_more;
}

void DBImpl::GcBackgroundLoop() {
  using namespace std::chrono_literals;
  using Clock = std::chrono::steady_clock;
  auto last_floor = Clock::now();
  auto last_reclaim = last_floor;
  auto next_reclaim =
      type == kMain ? last_reclaim + 1500ms : Clock::time_point::max();
  unsigned burst_passes = 0;
  std::unique_lock lock(gc_bg_mu_);
  while (!gc_bg_exit_) {
    const auto now = Clock::now();
    const bool dirty = gc_floor_dirty_.load(std::memory_order_acquire);
    const auto next_floor = last_floor + (dirty ? 250ms : 500ms);
    if (type == kMain && dirty) {
      next_reclaim =
          std::min(next_reclaim, std::max(next_floor, last_reclaim + 250ms));
    }
    const auto next_tick = std::min(next_floor, next_reclaim);
    if (now < next_tick) {
      gc_bg_cv_.wait_until(lock, next_tick, [this, dirty] {
        return gc_bg_exit_ ||
               (!dirty && gc_floor_dirty_.load(std::memory_order_acquire));
      });
      continue;
    }
    lock.unlock();
    if (now >= next_floor) {
      gc_floor_dirty_.exchange(false, std::memory_order_acq_rel);
      last_floor = Clock::now();
      UpdateGcHolderFloor();
    }
    if (now >= next_reclaim) {
      lock.lock();
      if (gc_bg_exit_) break;
      lock.unlock();
      bool has_more = false;
      bool reclaimed = false;
      if (!gc_reclaim_paused_.load(std::memory_order_acquire) &&
          !storage_failover_frozen_.load(std::memory_order_acquire)) {
        const auto before = gc_reclaimed_vts_.load(std::memory_order_relaxed);
        has_more = RunPrimaryGcReclaim(false);
        reclaimed = gc_reclaimed_vts_.load(std::memory_order_relaxed) != before;
      }
      last_reclaim = Clock::now();
      if (has_more && ++burst_passes < 4) {
        next_reclaim = last_reclaim + 50ms;
      } else {
        burst_passes = 0;
        next_reclaim =
            last_reclaim + ((has_more || reclaimed) ? 250ms : 1500ms);
      }
    }
    lock.lock();
  }
}

uint64_t DBImpl::CompactionGcAttemptId(uint64_t job_id, uint64_t attempt) {
  if (job_id == 0 || job_id >= (uint64_t{1} << 47) || attempt > UINT16_MAX) {
    return 0;
  }
  return (job_id << 16) | attempt;
}

std::vector<int> DBImpl::ReplicaCopySourceSlots(int target_slot,
                                                int primary_slot) const {
  std::vector<int> sources;
  if (primary_slot != target_slot) sources.push_back(primary_slot);
  for (const auto& [slot, env] : slot_envs_) {
    if (slot != target_slot && slot != primary_slot) sources.push_back(slot);
  }
  return sources;
}

void DBImpl::ReleaseReplicaGcHolds(ReplicaGcHolds holds, bool record_error) {
  for (auto& [slot, names] : holds) {
    Status s = slot->ReleaseOpHoldsBatch(names);
    if (!s.ok()) {
      if (record_error) {
        MutexLock lock(&mutex_);
        RecordBackgroundError(s);
      } else {
        thread_safe_print::ThreadSafePrintLineToStdErr(s.ToString());
      }
    }
  }
}

void DBImpl::HandleRefreshMembership(const RefreshMembershipArg&,
                                     RefreshMembershipReply* reply) {
  MutexLock lock(&mutex_);
  reply->set_authority_epoch(ordered_outbox_ != nullptr
                                 ? ordered_outbox_->Epoch()
                                 : authority_epoch_.load());
  reply->set_membership_epoch(membership_.membership_epoch);
  reply->mutable_ordered_compute_node_ids()->Assign(
      membership_.ordered_compute_node_ids.begin(),
      membership_.ordered_compute_node_ids.end());
  reply->set_main_node_id(membership_.main_node_id);
  reply->set_capability_digest(membership_.capability_digest);
}

void DBImpl::HandleRecoverVersion(const RecoverVersionArg& request,
                                  RecoverVersionReply* reply) {
  if (reply == nullptr) return;
  const auto recipient = spdk_env::DecodeProcessIdentity(request.requester());
  std::optional<ExecutorActivity> activity;
  if (recipient.boot_inc != 0) {
    activity.emplace(
        this, ExecutorOwner{recipient.physical_node_id, recipient.boot_inc});
    if (!activity->admitted()) {
      reply->set_replica_mem_error("version requester is fenced");
      return;
    }
  }
  const auto remember_export = [&] {
    if (recipient.boot_inc == 0 || !reply->has_remote_version()) return;
    MutexLock lock(&mutex_);
    recovery_exported_pins_.emplace(
        RpcObjectHandleFromPb(reply->remote_version()), recipient);
  };
  if (request.for_replica_slot()) {
    const auto slot_owner = GetReplicaSlotOwner(request.target_slot());
    if (slot_owner != nullptr) slot_owner->HandleRecoverVersion(request, reply);
    remember_export();
    return;
  }
  if (request.has_replica_mem_snapshot()) {
    ReadReplicaMemRecoveryPage(request, reply);
    return;
  }
  const bool admit_holder =
      !request.harvest_replica_mem() && request.has_requester() &&
      request.requester().boot_inc() != 0 && spdk_env_ != nullptr &&
      spdk_env_->GetZookeeperClient() != nullptr;
  constexpr int kAdmissionAttempts = 4;
  for (int attempt = 0; attempt < kAdmissionAttempts; ++attempt) {
    FileSetAndMeta files;
    {
      std::lock_guard gate(install_gate_);
      MutexLock lock(&mutex_);
      if (type == kMain) {
        const Status cover = CoverManifestLocked();
        if (!cover.ok()) {
          reply->set_replica_mem_error(cover.ToString());
          return;
        }
      }
      if (admit_holder &&
          !CanAdmitLocalVersionLocked(versions_->current(), false)) {
        reply->set_replica_mem_error("local version is outside the GC floor");
        return;
      }
      if (request.harvest_replica_mem() && type == kClient &&
          main_authority_.state == MainAuthorityState::kRecovering &&
          recipient != ProcessIdentity{main_authority_.main_node_id,
                                       main_authority_.main_boot_inc}) {
        reply->set_replica_mem_error("unexpected takeover requester");
        return;
      }
      files = versions_->GetAllFilesMeta();
      if (request.harvest_replica_mem()) {
        CaptureReplicaMemForRecovery(files.remote_version, reply);
      }
      files.latest_edit_id = last_completed_client_edit_id_;
      if (ordered_outbox_ != nullptr) {
        files.authority_epoch = ordered_outbox_->Epoch();
      }
      if (ordered_stream_ != nullptr) {
        files.latest_edit_id = ordered_stream_->AppliedWatermark();
        files.authority_epoch = ordered_stream_->Epoch();
      }
      if (ordered_outbox_copy_ != nullptr) {
        const uint64_t next = ordered_outbox_copy_->NextEditId();
        files.copy_latest_edit_id = next == 0 ? 0 : next - 1;
      }
      files.membership_epoch = membership_.membership_epoch;
      files.ordered_compute_node_ids = membership_.ordered_compute_node_ids;
      files.main_node_id = membership_.main_node_id;
      files.capability_digest = membership_.capability_digest;
    }
    if (admit_holder) {
      const uint32_t node = request.requester().physical_node_id();
      const auto holder = VersionBlockGcSlot::ComputeHolderName(
          node, request.requester().boot_inc());
      const auto slot = GetOrCreateGcSlot(files.gc_meta.pool_incarnation,
                                          files.gc_meta.slot_id);
      const Status admission =
          slot == nullptr
              ? Status::IOError("version GC slot unavailable")
              : slot->AdmitOrRegisterHolder(holder, files.gc_meta.vt_seq);
      if (!admission.ok()) {
        UnrefPinnedVersion(files.remote_version);
        reply->Clear();
        if (admission.IsAborted() && attempt + 1 < kAdmissionAttempts) continue;
        reply->set_replica_mem_error(admission.ToString());
        return;
      }
      if (type == kMain) {
        MutexLock lock(&mutex_);
        gc_registered_holder_by_node_[node] = holder;
      }
    }
    FileSetAndMeta2RecoverVersionReply(files, reply);
    remember_export();
    return;
  }
}

DBImpl::DBImpl(const Options& raw_options, const std::string& dbname,
               bool takeover)
    : env_(raw_options.env),
      env_posix_(raw_options.env_posix),
      internal_comparator_(raw_options.comparator),
      internal_filter_policy_(raw_options.filter_policy),
      options_(SanitizeOptions(dbname, &internal_comparator_,
                               &internal_filter_policy_, raw_options)),
      owns_info_log_(options_.info_log != raw_options.info_log),
      owns_cache_(options_.block_cache != raw_options.block_cache),
      dbname_(dbname),
      table_cache_(
          new TableCache(dbname_, options_, TableCacheSize(options_), this)),
      db_lock_(nullptr),
      max_imm_tables_(kDefaultMaxImmTables),
      memtable_prealloc_watermark_pct_(kDefaultMemtablePreallocWatermarkPct),
      shutting_down_(false),
      background_work_finished_signal_(&mutex_),
      storage_failover_cv_(&mutex_),
      writer_attempt_cv_(&mutex_),
      writer_resources_{{writer_context_, nullptr}},
      writer_admission_view_{{writer_context_, nullptr}},
      background_compaction_scheduled_cnt_(0),
      manual_compaction_(nullptr),
      replication_batch_size_(my_config::g_xz_config.GetReplicationBatchSize()),
      post_failover_replication_batch_size_(
          my_config::g_xz_config.GetReplicationBatchSize()),
      versions_(new VersionSet(dbname_, &options_, table_cache_,
                               &internal_comparator_, this)),
      reservation_table_(std::make_unique<CompactionReservationTable>(
          internal_comparator_.user_comparator())),
      compaction_ledger_(std::make_unique<CompactionLedger>(
          env_posix_, dbname_ + "/COMPACTION-LEDGER")),
      file_number_issuer_(std::make_unique<FileNumberIssuer>(2)),
      authority_(std::make_unique<CompactionAuthority>(
          reservation_table_.get(), compaction_ledger_.get(),
          file_number_issuer_.get())),
      type(raw_options.type),
      rpc_objects_(ProcessBootInc()),
      thread_pool(raw_options.sub_compaction_worker_cpu_cores.size(),
// #define DEFINE_SUB_COMPACTION_WORKER_CORES
#ifdef DEFINE_SUB_COMPACTION_WORKER_CORES
                  &raw_options.sub_compaction_worker_cpu_cores,
#else
                  nullptr,
#endif
                  "subCom1"),
      sub_compaction_parallel_worker(
#if defined(SUB_COMPACTION_MAX_PARALLEL) && (SUB_COMPACTION_MAX_PARALLEL > 0)
          std::min(raw_options.sub_compaction_worker_cpu_cores.size(),
                   static_cast<size_t>(SUB_COMPACTION_MAX_PARALLEL)),
#else
          raw_options.sub_compaction_worker_cpu_cores.size(),
#endif
          nullptr, "subCom2"),
      max_background_compaction_cnt(static_cast<int>(
          std::max(static_cast<size_t>(1),
                   raw_options.sub_compaction_worker_cpu_cores.size()))),
      reshard_workers_(raw_options.type == kMain
                           ? std::make_unique<threadpool::ThreadPool>(
                                 std::max(1, (raw_options.client_cnt + 1) / 2),
                                 nullptr, "reshard")
                           : nullptr),
      xzdk(g_xzdk_reactor_cores, my_config::g_xz_config.GetXzOtherSockPort(),
           2),
      xzdk_lifetime_(std::addressof(xzdk)),
      spdk_env_(raw_options.spdk_env) {
  if (raw_options.type == kMain) {
    replica_mem_retirement_callbacks_ =
        std::make_shared<ReplicaMemRetirementCallbacks>();
    replica_mem_retirement_callbacks_->db = this;
  }

  for (int slot = 0; slot <= raw_options.copy_cnt; ++slot) {
    slot_envs_[slot].reset(Env::NewSlotBoundEnv(spdk_env_, slot));
    auto& state = slot_copy_state_.try_emplace(slot).first->second;
    if (spdk_env_ != nullptr && !takeover) {
      state.rebind_generation.store(spdk_env_->GetStorageSlotGeneration(slot));
    }
  }

  {
    std::stringstream ss;
    if (options_.block_cache == nullptr) {
      ss << "block_cache size:" << 0 << '\n';
    } else {
      ss << "block_cache size != 0" << '\n';
    }

    ss << "sub_compaction_worker_cpu_cores:"
       << raw_options.sub_compaction_worker_cpu_cores.size() << '\n';
    ss << "sub_compaction_parallel_workers:"
       << sub_compaction_parallel_worker.GetWorkerCnt() << '\n';
    thread_safe_print::ThreadSafePrintLine(ss.str());
  }

  doing_compaction.reserve(config::kNumLevels);
  for (int i = 0; i < config::kNumLevels; i++) {
    doing_compaction.emplace_back(std::make_unique<std::atomic<int>>(0));
  }

  compute_node_topology_cnt_ = options_.client_cnt + 1;
  {
    Status topology_st = CheckActiveComputeNodeCnt(compute_node_topology_cnt_,
                                                   compute_node_topology_cnt_);
    if (!topology_st.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert("invalid compute topology",
                                                     topology_st.ToString());
      std::abort();
    }
  }
  active_client_cnt.store(compute_node_topology_cnt_,
                          std::memory_order_seq_cst);
  subcompaction_dispatched_.reserve(
      static_cast<size_t>(compute_node_topology_cnt_));
  subcompaction_completed_.reserve(
      static_cast<size_t>(compute_node_topology_cnt_));
  for (int i = 0; i < compute_node_topology_cnt_; ++i) {
    subcompaction_dispatched_.emplace_back(
        std::make_unique<std::atomic<uint64_t>>(0));
    subcompaction_completed_.emplace_back(
        std::make_unique<std::atomic<uint64_t>>(0));
  }

  sync_signal.Notify();

#ifdef REPLICA_MEM
  mem_replica_slot_stride_ = options_.copy_cnt + 1;
  const int mem_replica_shard_count =
      (options_.client_cnt + 1) * mem_replica_slot_stride_;
  tmp_mem_in_copy_node.resize(static_cast<size_t>(mem_replica_shard_count));
  tmp_mem_in_copy_node_lock = new pthread_spinlock_t[mem_replica_shard_count];
  for (int i = 0; i < mem_replica_shard_count; ++i) {
    pthread_spin_init(&tmp_mem_in_copy_node_lock[i], 0);
  }
#endif

  if (type == kMain) {
    obsolete_files_thread_ = std::thread([this] {
      std::unique_lock<std::mutex> lk(obsolete_files_mu_);
      bool retry = false;
      while (true) {
        if (retry) {
          obsolete_files_cv_.wait_for(lk, std::chrono::milliseconds(200),
                                      [this] { return obsolete_files_exit_; });
        } else {
          obsolete_files_cv_.wait(lk, [this] {
            return obsolete_files_requested_ || obsolete_files_exit_;
          });
        }
        if (obsolete_files_exit_) return;
        obsolete_files_requested_ = false;
        lk.unlock();
        mutex_.Lock();
        retry = RemoveObsoleteFiles();
        mutex_.Unlock();
        lk.lock();
      }
    });
  }

  versions_->SetReservationTable(reservation_table_.get());
  versions_->type = raw_options.type;

  // Read once at construction. Formal rounds leave both unset (default off).
  if (const char* e = std::getenv("ELSMTREE_SHADOW_PLANNER")) {
    enable_shadow_planner_ = (e[0] == '1' && e[1] == '\0');
  }
  if (const char* e = std::getenv("ELSMTREE_COMPACTION_TRACE")) {
    enable_compaction_trace_ = (e[0] == '1' && e[1] == '\0');
  }

  // Module 7: explicit planner ownership. self_node_id_ comes from the
  // compute IP this process listens on (main: db_rpc_server_ip == main node
  // ip; client: its own client_rpc_server_ip entry) — never from
  // which_client. S1-S5 default to main-only ownership; S6 fills the
  // delegation range at the same place.
  {
    const std::string& cluster_prefix =
        my_config::g_xz_config.GetClusterIpPrefix();
    uint32_t main_node_id = static_cast<uint32_t>(
        my_config::LastOctetAfterPrefix(my_config::g_xz_config.GetMainNodeIp(),
                                        cluster_prefix) -
        1);
    if (raw_options.type == kMain) {
      versions_->self_node_id_.store(
          static_cast<uint32_t>(
              my_config::LastOctetAfterPrefix(
                  my_config::g_xz_config.GetDbRpcServerIp(), cluster_prefix) -
              1),
          std::memory_order_relaxed);
    } else if (raw_options.type == kClient) {
      versions_->self_node_id_.store(
          static_cast<uint32_t>(
              my_config::LastOctetAfterPrefix(
                  raw_options.client_rpc_server_ip[raw_options.which_client],
                  cluster_prefix) -
              1),
          std::memory_order_relaxed);
    }
    self_compute_id_.store(
        versions_->self_node_id_.load(std::memory_order_relaxed));
    if (type == kMain || type == kClient) {
      local_process_identity_ =
          options_.distributed_env_app != nullptr
              ? options_.distributed_env_app->ComputeIdentity()
              : ProcessIdentity{
                    self_compute_id_.load(std::memory_order_relaxed),
                    ProcessBootInc()};
      if (spdk_env_ != nullptr) {
        spdk_env_->SetAllocatorIdentity(LocalProcessIdentity());
      }
    }
    if (enable_compaction_trace_) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "elsm_owner self=",
          versions_->self_node_id_.load(std::memory_order_relaxed),
          " main=", main_node_id, " owner_count=", config::kPlannerOwnerCount);
    }
    published_main_node_id_ = main_node_id;
    compute_node_ids_.clear();
    if (raw_options.type == kMain || raw_options.type == kClient) {
      compute_node_ids_.push_back(main_node_id);
      for (int i = 0; i < raw_options.client_cnt; ++i) {
        compute_node_ids_.push_back(static_cast<uint32_t>(
            my_config::LastOctetAfterPrefix(raw_options.client_rpc_server_ip[i],
                                            cluster_prefix) -
            1));
      }
    }
  }

  if (takeover) {
    storage_failover_frozen_.store(true);
    gc_reclaim_paused_.store(true);
    compute_nodes_ = BuildComputePeers(raw_options);
    for (auto& peer : compute_nodes_) {
      peer.client =
          grpc_client_cache
              .GetClientHighParallel(peer.ip + ":" + std::to_string(peer.port))
              .get();
    }
  }

  DEFINE_CALL_HANDLER(CallDoSubCompactionGroup, DoSubCompactionGroupArg,
                      DoSubCompactionGroupReply, XzxzServiceTest,
                      RequestDoSubCompactionGroup, {
                        auto* owner = static_cast<DBImpl*>(this->context_);
                        owner->DoSubCompactionGroupRpc(request_, &response_);
                      });

  AUTO_DEFINE_CALL_HANDLER(SealShardEpoch, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    uint64_t highest = 0;
    auto status = owner->SealShardEpoch(request_, &highest);
    response_.set_status(status.Encode());
    response_.set_highest_assigned(highest);
  });

  AUTO_DEFINE_CALL_HANDLER(PrepareWriterGeneration, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    response_.set_status(owner->PrepareWriterGeneration(request_).Encode());
  });
  AUTO_DEFINE_CALL_HANDLER(PublishWriterGeneration, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    response_.set_status(owner->PublishWriterGeneration(request_).Encode());
  });
  AUTO_DEFINE_CALL_HANDLER(CancelWriterGeneration, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    response_.set_status(
        owner->CancelPreparedWriterGeneration(request_).Encode());
  });

  AUTO_DEFINE_CALL_HANDLER(TakeoverReplicaSlot, {
    static_cast<DBImpl*>(context_)->HandleTakeoverReplicaSlot(request_,
                                                              &response_);
  });
  AUTO_DEFINE_CALL_HANDLER(UpdateReplicaTopology, {
    const auto s =
        static_cast<DBImpl*>(context_)->UpdateReplicaTopologyLocal(request_);
    if (!s.ok()) response_.set_error(s.ToString());
  });
  AUTO_DEFINE_CALL_HANDLER(SettleSurvivingExecutorOutputs, {
    static_cast<DBImpl*>(context_)->HandleSettleSurvivingExecutorOutputs(
        request_, &response_);
  });
  AUTO_DEFINE_DEFERRED_CALL_HANDLER(FailComputeNode, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    static_cast<DBImpl*>(context_)->DeferFailComputeNode(request_, &response_,
                                                         std::move(completion));
  });

  AUTO_DEFINE_CALL_HANDLER(EmptyTest,
                           { response_.set_boot_inc(ProcessBootInc()); });

  AUTO_DEFINE_CALL_HANDLER(RecoverVersion, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleRecoverVersion(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(RefreshMembership, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleRefreshMembership(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(MakeAndRegisterWritableFilePb, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleMakeAndRegisterWritableFilePb(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(PrepareReplicaSstBatch, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandlePrepareReplicaSstBatch(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(ReportReplicaFilesReady, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleReportReplicaFilesReady(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(WriteRpt, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleWriteRpt(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(AddL0, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    if (auto slot = owner->GetReplicaSlotOwner(request_.target_slot())) {
      slot->HandleAddL0(request_, &response_);
    }
  });

  AUTO_DEFINE_CALL_HANDLER(SyncVersion, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    if (auto slot = owner->GetReplicaSlotOwner(request_.target_slot())) {
      slot->HandleSyncVersion(request_, &response_);
    }
  });

  AUTO_DEFINE_CALL_HANDLER(CollectProtectedBlocks, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleCollectProtectedBlocks(request_, &response_);
  });
  AUTO_DEFINE_CALL_HANDLER(RetireReplicaMem, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    ExecutorActivity activity(
        owner, {request_.source_node_id(), request_.source_boot_inc()});
    if (activity.admitted())
      owner->HandleRetireReplicaMem(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(UnrefRemoteVersion, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->DoUnrefRemoteVersion(request_);
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(Put, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    auto batch = std::make_unique<WriteBatch>();
    batch->Put(request_.key(), request_.value());

    auto finish =
        std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
    owner->WriteDispatchedAsync(
        std::move(batch), request_.key(), request_.shard_epoch(),
        [this, finish](const Status& status, const ShardRoutingDelta* delta) {
          SetShardRpcStatus(&response_, status, delta);
          (*finish)();
        });
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(Delete, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    auto batch = std::make_unique<WriteBatch>();
    batch->Delete(request_.key());
    auto finish =
        std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
    owner->WriteDispatchedAsync(
        std::move(batch), request_.key(), request_.shard_epoch(),
        [this, finish](const Status& status, const ShardRoutingDelta* delta) {
          SetShardRpcStatus(&response_, status, delta);
          (*finish)();
        });
  });

  AUTO_DEFINE_CALL_HANDLER(PauseCompaction, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->PauseCompactionLocal();
  });

  AUTO_DEFINE_CALL_HANDLER(EnableCompaction, {
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->EnableCompactionLocal();
  });

  AUTO_DEFINE_CALL_HANDLER(OpenSession, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    MutexLock lock(&owner->mutex_);
    if (owner->external_calls_.Frozen() || owner->shutting_down_ ||
        request_.boot_inc() != ProcessBootInc() ||
        !owner->sessions_.Open(request_.session_id(), request_.ttl_ms(),
                               SessionLeases::Clock::now())) {
      SetWriteRpcDbStatus(&response_,
                          Status::UnavailableView("session rejected"));
      return;
    }
    if (!owner->deferred_db_worker_.joinable()) {
      owner->deferred_db_worker_ =
          std::thread(&DBImpl::RunDeferredDbWaiters, owner);
    }
    owner->background_work_finished_signal_.SignalAll();
  });

  AUTO_DEFINE_CALL_HANDLER(KeepAliveSession, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    MutexLock lock(&owner->mutex_);
    if (!owner->sessions_.Renew(request_.session_id(),
                                SessionLeases::Clock::now())) {
      SetWriteRpcDbStatus(&response_,
                          Status::UnavailableView("session expired"));
    }
  });

  AUTO_DEFINE_CALL_HANDLER(CloseSession, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    std::vector<void*> cursors;
    {
      MutexLock lock(&owner->mutex_);
      if (owner->sessions_.Close(request_.session_id())) {
        owner->ReclaimSessionLocked(request_.session_id(), &cursors);
      }
    }
    for (auto* cursor : cursors) delete static_cast<ScanIterator*>(cursor);
  });

  AUTO_DEFINE_CALL_HANDLER(GetDbProperty, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    if (!owner->GetProperty(request_.name(), response_.mutable_value())) {
      SetWriteRpcDbStatus(&response_, Status::NotFound(request_.name()));
    }
  });

  AUTO_DEFINE_CALL_HANDLER(SetReplicationBatchSize, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    if (request_.batch_size() < 0) {
      SetWriteRpcDbStatus(&response_, Status::InvalidArgument(
                                          "invalid replication batch size"));
    } else if (request_.post_failover()) {
      owner->SetPostFailoverReplicationBatchSize(request_.batch_size());
    } else {
      owner->SetReplicationBatchSize(request_.batch_size());
    }
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(FlushPendingReplication, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    const auto deadline =
        std::min(ToDeferredDeadline(ctx_.deadline()),
                 SessionLeases::Clock::now() +
                     std::chrono::milliseconds(
                         std::min<uint64_t>(request_.timeout_ms(), 86400000)));
    auto finish = std::make_shared<DeferredDbRpc>(
        std::move(completion), [this, deadline](const Status& status) {
          response_.set_timed_out(status.IsAborted() &&
                                  SessionLeases::Clock::now() >= deadline);
          SetWriteRpcDbStatus(&response_, status);
        });
    MutexLock lock(&owner->mutex_);
    if (owner->shutting_down_) {
      finish->Complete(Status::Aborted("DB is shutting down"));
      return;
    }
    ++owner->timed_poll_waiters_;
    owner->ParkDeferredDbWaiterLocked(
        {.poll_locked =
             [owner]() EXCLUSIVE_LOCKS_REQUIRED(owner->mutex_) {
               return owner->PollReplicationLocked();
             },
         .complete =
             [owner, finish](const Status& status) {
               {
                 MutexLock lock(&owner->mutex_);
                 --owner->timed_poll_waiters_;
               }
               finish->Complete(status);
             },
         .deadline = deadline,
         .external = true});
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(FlushActiveMemTables, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    auto finish = std::make_shared<DeferredDbRpc>(
        std::move(completion), [this](const Status& status) {
          SetWriteRpcDbStatus(&response_, status);
        });
    std::thread([owner, finish = std::move(finish)]() {
      finish->Complete(owner->FlushClusterActiveMemTables());
    }).detach();
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(RegisterIterator, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleRegisterIterator(request_, &response_, std::move(completion),
                                  ctx_.deadline());
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(
      Get,
      {
        if (!Admit(static_cast<DBImpl*>(context_)->external_calls_,
                   &completion))
          return;
        auto* owner = static_cast<DBImpl*>(this->context_);
        owner->HandleComputeGet(request_, &response_, std::move(completion),
                                ctx_.deadline());
      },
      true);

  AUTO_DEFINE_CALL_HANDLER(UnregisterIterator, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    if (RpcObjectHandleFromPb(request_.iterator()).empty()) {
      rpc_status_ = grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                 "missing scan iterator");
      return;
    }
    SetWriteRpcDbStatus(&response_, owner->DoUnregisterIterator(request_));
  });

  AUTO_DEFINE_CALL_HANDLER(Scan, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->DoScan(request_, &response_);
  });

  AUTO_DEFINE_CALL_HANDLER(ScanReplicaSlot, {
    auto* db = static_cast<DBImpl*>(context_);
    if (!Admit(db->external_calls_)) return;
    db->DoScanReplicaSlot(request_, &response_);
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(GetSnapshot, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    owner->HandleOwnerSnapshot(request_, &response_, std::move(completion),
                               ctx_.deadline());
  });

  AUTO_DEFINE_DEFERRED_CALL_HANDLER(GetMainAuthority, {
    if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
      return;
    auto* owner = static_cast<DBImpl*>(this->context_);
    auto finish = std::make_shared<DeferredDbRpc>(
        std::move(completion), [this](const Status& status) {
          response_.set_status(status.Encode());
        });
    MutexLock lock(&owner->mutex_);
    if (owner->shutting_down_) {
      finish->Complete(Status::Aborted("DB is shutting down"));
      return;
    }
    owner->ParkDeferredDbWaiterLocked(
        {.poll_locked = [this, owner]() -> std::optional<Status> {
           owner->mutex_.AssertHeld();
           return ReadMainAuthority(
               owner->ready_authority_,
               owner->storage_failover_frozen_ || owner->wait_main_.waiting,
               request_, &response_);
         },
         .complete =
             [finish](const Status& status) { finish->Complete(status); },
         .deadline = ToDeferredDeadline(ctx_.deadline()),
         .external = true});
  });

  if (type == kMain) {
    AUTO_DEFINE_CALL_HANDLER(WaitServerToQuit, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (request_.type() == kClient && request_.boot_inc() != 0) {
        std::lock_guard lock(owner->membership_live_mu_);
        const auto boot =
            owner->follower_boot_incarnations_.find(request_.node_id());
        if (boot != owner->follower_boot_incarnations_.end() &&
            boot->second == request_.boot_inc() &&
            owner->stopped_client_boots_
                .emplace(request_.node_id(), request_.boot_inc())
                .second) {
          owner->client_liveness_cv_.notify_all();
        }
      }
    });

    AUTO_DEFINE_CALL_HANDLER_WITH_ARG(
        ReportClientConnected,
        {
          if (request_.role() == kClient && request_.boot_epoch() != 0) {
            std::lock_guard lock(arg->membership_live_mu_);
            arg->follower_boot_incarnations_[request_.node_id()] =
                request_.boot_epoch();
          }
          arg->join_roster_.Register({request_.role(), request_.node_id(),
                                      request_.boot_epoch(), request_.phase()});
        },
        DBImpl*);

    AUTO_DEFINE_CALL_HANDLER(LeaseFileNumbers, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoLeaseFileNumbers(request_, &response_);
    });

    AUTO_DEFINE_CALL_HANDLER(ReserveCompaction, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoReserveCompactionRpc(request_, &response_);
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(CommitCompaction, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoCommitCompactionRpc(request_, &response_, std::move(completion));
    });

    AUTO_DEFINE_CALL_HANDLER(AbortCompaction, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoAbortCompactionRpc(request_, &response_);
    });

    AUTO_DEFINE_CALL_HANDLER(ReportCredit, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoReportCreditRpc(request_, &response_);
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(GetRoutingTable, {
      if (!Admit(static_cast<DBImpl*>(context_)->external_calls_, &completion))
        return;
      auto* owner = static_cast<DBImpl*>(this->context_);
      auto waiter = owner->routing_cache_.RoutingTableWaiter(
          request_, &response_, std::move(completion),
          ToDeferredDeadline(ctx_.deadline()),
          {owner->ready_authority_, owner->wait_main_.waiting,
           owner->storage_failover_frozen_, owner->persisted_checkpoint_,
           [owner](uint32_t node, uint64_t boot) {
             return owner->IsRoutingInstanceLive(node, boot);
           }});
      std::optional<Status> status;
      {
        MutexLock lock(&owner->mutex_);
        status = waiter.PollLocked(
            owner->shutting_down_ ? Status::Aborted("DB is shutting down")
                                  : owner->bg_error_,
            owner->external_calls_.Frozen(), std::chrono::steady_clock::now());
        if (!status) {
          owner->ParkDeferredDbWaiterLocked(std::move(waiter));
          return;
        }
      }
      waiter.complete(*status);
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(ReportFlush, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoReportFlush(request_, &response_, std::move(completion),
                           ctx_.deadline());
    });

    AUTO_DEFINE_CALL_HANDLER(UnrefDataForCopy, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DoUnrefDataForCopy(request_);
    });

    AUTO_DEFINE_CALL_HANDLER(SetStorageFrozen, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (request_.for_replica_slot()) {
        auto slot = owner->GetReplicaSlotOwner(request_.target_slot());
        if (slot == nullptr || request_.owner_epoch() != slot->owner_epoch()) {
          response_.set_error("replica slot owner unavailable or stale");
          return;
        }
        slot->SetFrozen(request_.frozen(), request_.owner_epoch(),
                        request_.fail_io_slot());
        return;
      }
      thread_safe_print::FaTs("rpc_freeze_enter",
                              " frozen=", request_.frozen() ? 1 : 0);
      std::lock_guard<std::mutex> control(owner->replica_control_mu_);
      if (owner->add_replica_in_progress_) {
        response_.set_error("AddReplica in progress");
        return;
      }
      const int fail_slot = request_.frozen() ? owner->options_.which_copy : -1;
      int freeze_copy = -1;
      if (request_.frozen()) {
        owner->mutex_.Lock();
        freeze_copy = owner->PickFreezeCopyIndexLocked();
        owner->mutex_.Unlock();
      }
      const uint64_t effective_epoch =
          (!request_.frozen() && request_.epoch() == 0)
              ? owner->storage_failover_epoch_.load(std::memory_order_relaxed)
              : request_.epoch();
      owner->SetStorageFrozenLocal(request_.frozen(), effective_epoch, true,
                                   fail_slot, freeze_copy);
      thread_safe_print::FaTs("rpc_freeze_local_done",
                              " frozen=", request_.frozen() ? 1 : 0,
                              " freeze_copy=", freeze_copy);
      const uint64_t freeze_epoch =
          owner->storage_failover_epoch_.load(std::memory_order_relaxed);
      if (!owner->BroadcastStorageFrozen(request_.frozen(), freeze_epoch,
                                         fail_slot, true, freeze_copy)) {
        response_.set_error("broadcast freeze failed");
        thread_safe_print::FaTs("rpc_freeze_broadcast_failed",
                                " frozen=", request_.frozen() ? 1 : 0);
        return;
      }
      if (request_.frozen()) {
        owner->LaunchFailCtrlrForDeadSlot(fail_slot, freeze_epoch);
      }
      thread_safe_print::FaTs("rpc_freeze_done",
                              " frozen=", request_.frozen() ? 1 : 0);
    });

    AUTO_DEFINE_CALL_HANDLER(ApplyStorageFailover, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      std::lock_guard<std::mutex> control(owner->replica_control_mu_);
      if (owner->add_replica_in_progress_) {
        response_.set_error("AddReplica in progress");
        return;
      }
      thread_safe_print::FaTs("rpc_apply_enter");
      ApplyStorageFailoverArg filled = request_;
      if (filled.fileset().file_meta_data_list_list_size() == 0) {
        if (!owner->FillApplyStorageFailoverArg(&filled)) {
          response_.set_error("recover version failed");
          thread_safe_print::FaTs("rpc_apply_fill_failed");
          return;
        }
      }
      thread_safe_print::FaTs("rpc_apply_fill_done");
      if (!owner->ApplyStorageFailoverLocal(filled, &response_)) {
        response_.set_error("apply local failed");
        thread_safe_print::FaTs("rpc_apply_local_failed");
        return;
      }
      owner->RequestObsoleteFilesCleanup();
      thread_safe_print::FaTs("rpc_apply_local_done");
      if (!owner->WaitFailCtrlrForEpoch(filled.failover_epoch())) {
        response_.set_error("main FAIL_CTRLR failed");
        thread_safe_print::FaTs("rpc_apply_fail_ctrlr_failed");
        return;
      }
    });

    AUTO_DEFINE_CALL_HANDLER(AddReplica, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (request_.for_replica_slot()) {
        auto slot = owner->GetReplicaSlotOwner(request_.target_slot());
        if (slot == nullptr || !slot->HandleAddReplica(request_)) {
          response_.set_error("replica slot AddReplica rejected");
        }
        return;
      }
      thread_safe_print::FaTs("rpc_add_replica_enter",
                              " stage=", request_.stage());
      {
        std::lock_guard control(owner->replica_control_mu_);
        if (owner->AddReplicaAborted() || owner->add_replica_in_progress_) {
          response_.set_error("AddReplica unavailable");
          return;
        }
        owner->add_replica_in_progress_ = true;
      }
      auto finish = gsl::finally([owner] {
        std::lock_guard control(owner->replica_control_mu_);
        owner->add_replica_in_progress_ = false;
        owner->add_replica_cv_.notify_all();
      });
      if (!owner->NormalizeAddReplicaMembers(&request_)) {
        response_.set_error("invalid replacement storage members");
        return;
      }
      const auto publish_stage = [&](bool done) {
        MutexLock lock(&owner->mutex_);
        auto status =
            owner->PublishMainTopology(done ? nullptr : &request_, done);
        if (!status.ok()) response_.set_error(status.ToString());
        return status.ok();
      };
      const bool stage0 = request_.stage() == 0;
      if (stage0) {
        if (request_.slot() == owner->source_copy_) {
          response_.set_error("invalid replacement storage slot");
          return;
        }
        const auto peers = owner->SnapshotExecutorPeers();
        const auto destination = std::find_if(
            peers->begin(), peers->end(), [&](const ComputePeer& peer) {
              return peer.ip == request_.copy_rpc_ip() &&
                     peer.port == request_.copy_rpc_port();
            });
        if (destination == peers->end()) {
          response_.set_error("AddReplica owner is not a live compute peer");
          return;
        }
        if (!publish_stage(false)) return;
        if (owner->AddReplicaAborted() ||
            !owner->QuiesceForAddReplicaRebind(request_)) {
          response_.set_error("AddReplica quiesce failed");
          thread_safe_print::FaTs("rpc_add_replica_quiesce_failed");
          return;
        }
        thread_safe_print::FaTs("rpc_add_replica_quiesce_done");
        if (owner->AddReplicaAborted() ||
            !owner->PrepareFileEnvForAddReplica(request_) ||
            owner->AddReplicaAborted()) {
          response_.set_error("PrepareFileEnvForAddReplica failed");
          return;
        }
        auto broadcast = std::async(std::launch::async, [this, owner] {
          return owner->BroadcastAddReplica(request_);
        });
        const bool local_ok = !owner->AddReplicaAborted() &&
                              owner->RebindAddReplicaLocal(request_) &&
                              !owner->AddReplicaAborted();
        const bool broadcast_ok = broadcast.get();
        if (!local_ok || owner->AddReplicaAborted() || !broadcast_ok) {
          response_.set_error(local_ok ? "BroadcastAddReplica failed"
                                       : "RebindAddReplicaLocal failed");
          return;
        }
      } else {
        if (!publish_stage(false)) return;
        if (owner->AddReplicaAborted() || !owner->AddReplicaLocal(request_)) {
          response_.set_error("AddReplicaLocal failed");
          return;
        }
        if (owner->AddReplicaAborted() ||
            !owner->BroadcastAddReplica(request_)) {
          response_.set_error("BroadcastAddReplica failed");
          return;
        }
      }
      if (!stage0 && !publish_stage(true)) return;
      thread_safe_print::FaTs("rpc_add_replica_done",
                              " stage=", request_.stage());
    });

    AUTO_DEFINE_CALL_HANDLER(ReportClientSamples, {
      if (!Admit(static_cast<DBImpl*>(context_)->external_calls_)) return;
      static_cast<DBImpl*>(this->context_)->ReportClientSamples(request_);
    });

    using DB_MAIN_NODE_GRPC_SERVER_TYPE = XzxzServer<
        XzxzServiceTest::AsyncService, CallWaitServerToQuit,
        CallReportClientConnected, CallEmptyTest, CallRecoverVersion,
        CallRefreshMembership, CallUnrefRemoteVersion, CallLeaseFileNumbers,
        CallMakeAndRegisterWritableFilePb, CallPrepareReplicaSstBatch,
        CallReportReplicaFilesReady, CallWriteRpt, CallAddL0, CallSyncVersion,
        CallRetireReplicaMem, CallReserveCompaction, CallCommitCompaction,
        CallAbortCompaction, CallReportCredit, CallGetMainAuthority,
        CallGetRoutingTable, CallSetReplicationBatchSize,
        CallFlushPendingReplication, CallFlushActiveMemTables, CallReportFlush,
        CallUnrefDataForCopy, CallDoSubCompactionGroup, CallDelete,
        CallReportClientSamples, CallGet, CallPut, CallSealShardEpoch,
        CallRegisterIterator, CallUnregisterIterator, CallScan,
        CallScanReplicaSlot, CallGetSnapshot, CallOpenSession,
        CallKeepAliveSession, CallCloseSession, CallGetDbProperty,
        CallPauseCompaction, CallEnableCompaction, CallSetStorageFrozen,
        CallApplyStorageFailover, CallTakeoverReplicaSlot,
        CallUpdateReplicaTopology,
        FailComputeControlHandler<CallFailComputeNode>,
        CallSettleSurvivingExecutorOutputs, CallCollectProtectedBlocks,
        CallAddReplica, CallPrepareWriterGeneration, CallCancelWriterGeneration,
        CallPublishWriterGeneration>;

    auto ip = raw_options.db_rpc_server_ip;
    auto port = static_cast<uint16_t>(raw_options.db_rpc_server_port);
    std::string server_address = ip + ":" + std::to_string(port);
    auto* db_grpc_server_with_type = new DB_MAIN_NODE_GRPC_SERVER_TYPE(this);
    db_grpc_server_with_type->Run(
        server_address, my_config::g_xz_config.GetDbRpcServerThreadCnt(), {},
        "grpc_drs", true, takeover);
    db_rpc_server_.reset(db_grpc_server_with_type);
    if (takeover) {
      db_grpc_server_with_type
          ->RegisterHandlers<true, CallEmptyTest, CallGetMainAuthority>();
      register_business_handlers_ = [db_grpc_server_with_type] {
        db_grpc_server_with_type
            ->RegisterHandlers<false, CallEmptyTest, CallGetMainAuthority>();
      };
    }
    grpc_to_db_manager_node =
        grpc_client_cache.GetClientHighParallel(server_address).get();

    WaitForStartupPeer(grpc_to_db_manager_node);
  }  // namespace leveldb
  else if (type == kClient) {
    AUTO_DEFINE_CALL_HANDLER(SetStorageFrozen, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (request_.for_replica_slot()) {
        auto slot = owner->GetReplicaSlotOwner(request_.target_slot());
        if (slot == nullptr || request_.owner_epoch() != slot->owner_epoch()) {
          response_.set_error("replica slot owner unavailable or stale");
          return;
        }
        slot->SetFrozen(request_.frozen(), request_.owner_epoch(),
                        request_.fail_io_slot());
        return;
      }
      const int freeze_copy =
          request_.has_freeze_copy_index() ? request_.freeze_copy_index() : -1;
      owner->SetStorageFrozenLocal(request_.frozen(), request_.epoch(), true,
                                   request_.fail_io_slot(), freeze_copy);
    });

    AUTO_DEFINE_CALL_HANDLER(ApplyStorageFailover, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (!owner->ApplyStorageFailoverLocal(request_, &response_)) {
        response_.set_error("apply local failed");
        return;
      }
    });

    AUTO_DEFINE_CALL_HANDLER(AddReplica, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      if (!owner->NormalizeAddReplicaMembers(&request_)) {
        response_.set_error("invalid replacement storage members");
        return;
      }
      if (request_.for_replica_slot()) {
        auto slot = owner->GetReplicaSlotOwner(request_.target_slot());
        if (slot == nullptr || !slot->HandleAddReplica(request_)) {
          response_.set_error("replica slot AddReplica rejected");
        }
        return;
      }
      if (!owner->AddReplicaLocal(request_)) {
        response_.set_error("AddReplicaLocal failed");
        return;
      }
    });

    AUTO_DEFINE_CALL_HANDLER(FlushForClose, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      uint64_t last_sequence = 0;
      const Status status = owner->FlushForClose(&last_sequence);
      response_.set_status(status.Encode());
      response_.set_last_sequence(last_sequence);
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(WaitReArrangeSync, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->DeferReshardingFlush(&response_, std::move(completion),
                                  ctx_.deadline());
    });

    AUTO_DEFINE_CALL_HANDLER(FinishAndRetireShardEpoch, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      response_.set_status(owner->FinishAndRetireShardEpoch(request_).Encode());
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(Stop, {
      auto* owner = static_cast<DBImpl*>(context_);
      owner->FreezeAdmission();
      if (request_.phase() == StopArg::DRAIN) {
        auto finish =
            std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
        MutexLock lock(&owner->mutex_);
        ++owner->timed_poll_waiters_;
        owner->ParkDeferredDbWaiterLocked(
            {.poll_locked = [owner]() -> std::optional<Status> {
               if (owner->external_calls_.Drained()) return Status::OK();
               return std::nullopt;
             },
             .complete =
                 [this, owner, finish](const Status& status) {
                   {
                     MutexLock lock(&owner->mutex_);
                     --owner->timed_poll_waiters_;
                   }
                   if (!status.ok())
                     rpc_status_ = grpc::Status(grpc::StatusCode::ABORTED,
                                                status.ToString());
                   (*finish)();
                 },
             .deadline = ToDeferredDeadline(ctx_.deadline())});
        return;
      }
      if (request_.phase() == StopArg::STOP) owner->SetStopPipe(-1);
      completion();
    });

    AUTO_DEFINE_CALL_HANDLER(AllNodesInitOk, {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "client node get all nodes init ok");
      other_node_init_ok = true;
    });

    AUTO_DEFINE_DEFERRED_CALL_HANDLER(ReportVersionEditPb, {
      auto* owner = static_cast<DBImpl*>(this->context_);
      owner->HandleReportVersionEditPb(request_, &response_,
                                       std::move(completion));
    });

    using DB_CLIENT_NODE_GRPC_SERVER_TYPE = XzxzServer<
        XzxzServiceTest::AsyncService, CallEmptyTest, CallGetMainAuthority,
        CallGet, CallMakeAndRegisterWritableFilePb, CallPrepareReplicaSstBatch,
        CallReportReplicaFilesReady, CallWriteRpt, CallAddL0, CallSyncVersion,
        CallRecoverVersion, CallRetireReplicaMem, CallUnrefRemoteVersion,
        CallDelete, CallFlushForClose, CallWaitReArrangeSync,
        CallFinishAndRetireShardEpoch, CallStop, CallAllNodesInitOk,
        CallDoSubCompactionGroup, CallReportVersionEditPb, CallPut,
        CallSealShardEpoch, CallRegisterIterator, CallUnregisterIterator,
        CallScan, CallScanReplicaSlot, CallGetSnapshot, CallOpenSession,
        CallKeepAliveSession, CallCloseSession, CallGetDbProperty,
        CallPauseCompaction, CallEnableCompaction, CallSetStorageFrozen,
        CallApplyStorageFailover, CallAddReplica, CallTakeoverReplicaSlot,
        CallUpdateReplicaTopology,
        FailComputeControlHandler<CallFailComputeNode>,
        CallSettleSurvivingExecutorOutputs, CallCollectProtectedBlocks,
        CallPrepareWriterGeneration, CallCancelWriterGeneration,
        CallPublishWriterGeneration>;

    std::string ip = raw_options.client_rpc_server_ip[raw_options.which_client];
    auto port = static_cast<uint16_t>(
        raw_options.client_rpc_server_port[raw_options.which_client]);
    std::string server_address = ip + ":" + std::to_string(port);
    auto* db_grpc_server_with_type = new DB_CLIENT_NODE_GRPC_SERVER_TYPE(this);

    db_grpc_server_with_type->Run(
        server_address, my_config::g_xz_config.GetDbRpcServerThreadCnt(), {},
        "grpc_drs", true);
    db_rpc_server_.reset(db_grpc_server_with_type);

    ip = raw_options.db_rpc_server_ip;
    port = static_cast<uint16_t>(raw_options.db_rpc_server_port);
    server_address = ip + ":" + std::to_string(port);
    grpc_to_db_manager_node =
        grpc_client_cache.GetClientHighParallel(server_address).get();
    WaitForStartupPeer(grpc_to_db_manager_node);

    // Module 7: secondary compute nodes get the same mesh (to main for
    // Authority + dispatch, and to peer secondaries for dispatch).
    ConnectComputeMesh(raw_options);
    replica_sst_pool_ =
        std::make_unique<threadpool::ThreadPool>(4, nullptr, "replicaSst");
  }  // namespace leveldb

  if (!takeover) StartComputeWorkers();
}

void DBImpl::StartComputeWorkers() {
#ifndef DISABLE_REARRANGE
  if (type == kMain) planner_thread_ = std::thread(&DBImpl::PlanRounds, this);
#endif
  if (type == kMain || type == kClient) {
    StartWriteCompletionPool();
  }
  writer_context_->admission_mu.Lock();
  writer_context_->runner = std::thread(&DBImpl::DispatchedWriteLoop, this,
                                        std::ref(*writer_context_));
  writer_context_->admission_mu.Unlock();
}

void DBImpl::SuperVersion::UnrefLocked() const {
  for (MemTable* mem : next.mems) mem->Unref();
  for (MemTable* mem : old.mems) mem->Unref();
  version->Unref();
}

DBImpl::SuperVersionRead::~SuperVersionRead() {
  if (sv) sv->readers.fetch_sub(1, std::memory_order_release);
}

DBImpl::SuperVersionRead DBImpl::SnapshotSuperVersion() const {
  acquiring_super_version_.fetch_add(1);
  const auto* sv = super_version_.load();
  if (sv) sv->readers.fetch_add(1, std::memory_order_relaxed);
  acquiring_super_version_.fetch_sub(1);
  return SuperVersionRead(sv);
}

void DBImpl::InstallSuperVersionLocked(Version* version) {
  mutex_.AssertHeld();
  auto sv = std::make_unique<SuperVersion>();
  sv->version = version;
  sv->version->Ref();
  sv->admission = shard_admission_;
  if (shard_admission_ == ShardAdmission::kSealing) {
    const auto& next = writer_resources_[1];
    if (next && next->shard) {
      sv->sealing_target_generation = next->generation;
      sv->sealing_target_shard_epoch = next->shard->shard_epoch();
    }
  }
  sv->history_shard = history_shard_;
  sv->history_cutoff = history_cutoff_;
  sv->covered_handoff_edit_id = covered_handoff_edit_id_;
  auto capture = [](SuperVersion::Writer& writer,
                    const std::shared_ptr<WriterContext>& context) {
    if (!context) return;
    writer.context = context;
    context->ForEachMemTableNewestFirst([&](MemTable* mem) {
      mem->Ref();
      writer.mems.push_back(mem);
    });
  };
  if (history_shard_ && writer_resources_[1]) {
    capture(sv->next, writer_resources_[1]);
    capture(sv->old, writer_context_);
  } else {
    capture(sv->next, writer_context_);
  }
  if (sv->next.context) sv->shard = sv->next.context->shard;
  if (const auto* old = super_version_.exchange(sv.release())) {
    retired_super_versions_.emplace_back(old);
  }
  ReclaimRetiredSuperVersionsLocked();
}

size_t DBImpl::ReclaimRetiredSuperVersionsLocked() {
  mutex_.AssertHeld();
  if (acquiring_super_version_.load() != 0) return 0;
  return SuperVersion::ReclaimRetiredLocked(retired_super_versions_);
}

size_t DBImpl::SuperVersion::ReclaimRetiredLocked(
    std::vector<std::unique_ptr<const SuperVersion>>& retired) {
  return std::erase_if(retired, [](const auto& entry) {
    if (entry->readers.load(std::memory_order_acquire) != 0) return false;
    entry->UnrefLocked();
    return true;
  });
}

void DBImpl::DrainRetiredSuperVersionsLocked() {
  mutex_.AssertHeld();
  if (const auto* current = super_version_.exchange(nullptr)) {
    retired_super_versions_.emplace_back(current);
  }
  ReclaimRetiredSuperVersionsLocked();
  assert(retired_super_versions_.empty());
}

void DBImpl::SetStopPipe(int fd) {
  MutexLock lock(&mutex_);
  if (fd >= 0) {
    stop_pipe_ = fd;
  } else {
    stop_received_ = true;
  }
  if (stop_received_ && stop_pipe_ >= 0) {
    ssize_t n;
    do {
      n = ::write(stop_pipe_, "s", 1);
    } while (n < 0 && errno == EINTR);
  }
}

void DBImpl::FreezeAdmission() {
  external_calls_.Freeze();
  {
    std::lock_guard lock(sample_mu_);
    planner_stop_ = true;
    reshard_planner_.dag_abort_flag.store(true, std::memory_order_release);
  }
  round_ready_.notify_all();
  {
    std::unique_lock routing(change_range_mutex);
    std::lock_guard lock(windows_.mu);
    resharding_closing_ = true;
  }
  std::vector<void*> cursors;
  {
    MutexLock lock(&mutex_);
    std::vector<uint64_t> ids;
    sessions_.Sweep(SessionLeases::Time::max(), &ids);
    for (auto id : ids) ReclaimSessionLocked(id, &cursors);
    WakeSnapshotWatchersLocked();
    background_work_finished_signal_.SignalAll();
  }
  for (auto* cursor : cursors) delete static_cast<ScanIterator*>(cursor);
}

DBImpl::~DBImpl() {
  if (!closed_) CloseExplicitly();
}

Status DBImpl::CloseExplicitly() {
  if (closed_) {
    MutexLock lock(&mutex_);
    return bg_error_;
  }
  closed_ = true;
  FreezeAdmission();
  const bool distributed_close = type != kMain || main_started_clients_;
  std::vector<size_t> closing_clients;
  if (distributed_close && type == kMain) {
    std::lock_guard lock(membership_live_mu_);
    for (size_t i = 0; i < client_follower_node_ids_.size(); ++i) {
      const uint32_t node = client_follower_node_ids_[i];
      const auto boot = follower_boot_incarnations_.find(node);
      if (explicit_live_followers_.contains(node) &&
          boot != follower_boot_incarnations_.end() && boot->second != 0) {
        closing_clients.push_back(i);
        closing_client_boots_.emplace_back(node, boot->second);
      }
    }
  }

  auto stop_phase = [&](StopArg::Phase phase) {
    StopArg request;
    request.set_phase(phase);
    for (size_t i : closing_clients) {
      if (!IsComputeFollowerLive(i)) continue;
      const auto call = grpc_to_client_node[i]->CallSync<StopArg, StopReply>(
          &XzxzServiceTest::Stub::Stop, request,
          {std::chrono::system_clock::now() + std::chrono::seconds(20)});
      if (!call->GetStatus()->ok() && IsComputeFollowerLive(i)) {
        MutexLock lock(&mutex_);
        RecordBackgroundError(
            Status::IOError("Stop RPC", call->GetStatus()->error_message()));
      }
    }
  };
  stop_phase(StopArg::FREEZE);
  if (planner_thread_.joinable()) planner_thread_.join();
  reshard_workers_.reset();
  fail_compute_worker_.Close();
  {
    std::lock_guard<std::mutex> lock(fail_ctrlr_mu_);
    if (pending_fail_ctrlr_.valid()) pending_fail_ctrlr_.wait();
  }
  if (type == kMain) {
    InterruptAndWaitAddReplica();
    auto status =
        windows_.Close([this](auto& w) { return CancelWindow(w); },
                       [this](const auto& w) { return ResumeWindow(w); });
    MutexLock lock(&mutex_);
    if (!status.ok()) RecordBackgroundError(status);
    if (!flush_order_barriers_.empty() || !deferred_local_flushes_.empty()) {
      RecordBackgroundError(
          Status::Aborted("unsettled flush barrier at close"));
    }
  }
  external_calls_.Drain();
  if (distributed_close && type == kMain) {
    stop_phase(StopArg::DRAIN);
  }
  StopAndDrainSstFilePool();

  {
    std::lock_guard<std::mutex> lk(obsolete_files_mu_);
    obsolete_files_exit_ = true;
  }
  obsolete_files_cv_.notify_all();
  if (obsolete_files_thread_.joinable()) {
    obsolete_files_thread_.join();
  }

  if (distributed_close && type == kMain) {
    FlushClusterForClose(closing_clients);
    stop_phase(StopArg::STOP);
    WaitClientToQuit();
  } else if (distributed_close && type == kClient) {
    {
      MutexLock lock(&mutex_);
      shutting_down_.store(true, std::memory_order_release);
      background_work_finished_signal_.SignalAll();
      while (background_compaction_scheduled_cnt_ > 0 || pending_wal_closes_ ||
             in_flight_preallocs_ || in_flight_imm_flushes_) {
        background_work_finished_signal_.Wait();
      }
    }
    WaitServerToQuit();
  }

  ReleaseResourcesForClose();
  MutexLock lock(&mutex_);
  return bg_error_;
}

Status DBImpl::FlushClusterActiveMemTables() {
  if (type != kMain)
    return Status::InvalidArgument("FlushActiveMemTables requires main");
  {
    MutexLock lock(&mutex_);
    if (shutting_down_) return Status::Aborted("DB is shutting down");
    if (storage_failover_frozen_)
      return Status::Aborted("storage failover in progress");
    if (!bg_error_.ok()) return bg_error_;
  }

  std::vector<size_t> flushing_clients;
  for (size_t i = 0; i < grpc_to_client_node.size(); ++i) {
    if (IsComputeFollowerLive(i)) flushing_clients.push_back(i);
  }
  FlushForCloseArg request;
  std::vector<std::unique_ptr<AsyncClientCallBaseWithType<FlushForCloseReply>>>
      flushes;
  flushes.reserve(flushing_clients.size());
  for (size_t i : flushing_clients) {
    flushes.push_back(
        XZ_GRPC_ASYNC_CALL(grpc_to_client_node[i], FlushForClose, request));
  }
  uint64_t last_sequence = 0;
  Status status = FlushForClose(&last_sequence);
  for (size_t i = 0; i < flushes.size(); ++i) {
    auto& call = flushes[i];
    call->Wait();
    if (!status.ok() || !IsComputeFollowerLive(flushing_clients[i])) continue;
    if (!call->GetStatus()->ok()) {
      status = Status::IOError(call->GetStatus()->error_message());
      continue;
    }
    FlushForCloseReply reply;
    call->GetReplyMove(reply);
    status = Status::Decode(reply.status());
  }
  if (status.ok()) {
    uint64_t handoff_edit_id = 0;
    status = WaitUntilReshardingEditsAcked(&handoff_edit_id);
  }
  return status;
}

void DBImpl::FlushClusterForClose(const std::vector<size_t>& closing_clients) {
  if (!has_bg_error_.load(std::memory_order_acquire)) {
    FlushForCloseArg request;
    std::vector<
        std::unique_ptr<AsyncClientCallBaseWithType<FlushForCloseReply>>>
        flushes;
    std::vector<size_t> flushing_clients;
    for (size_t i : closing_clients) {
      if (!IsComputeFollowerLive(i)) continue;
      flushing_clients.push_back(i);
      flushes.push_back(
          XZ_GRPC_ASYNC_CALL(grpc_to_client_node[i], FlushForClose, request));
    }
    uint64_t last_sequence = 0;
    Status status = FlushForClose(&last_sequence);
    for (size_t i = 0; i < flushes.size(); ++i) {
      auto& call = flushes[i];
      call->Wait();
      if (!status.ok() || !IsComputeFollowerLive(flushing_clients[i])) continue;
      if (!call->GetStatus()->ok()) {
        status = Status::IOError(call->GetStatus()->error_message());
        continue;
      }
      FlushForCloseReply reply;
      call->GetReplyMove(reply);
      status = Status::Decode(reply.status());
      last_sequence = std::max(last_sequence, reply.last_sequence());
    }
    if (status.ok()) {
      my_signal::MySignal completion;
      {
        MutexLock lock(&mutex_);
        auto* edit = new VersionEdit;
        versions_->PrepareCloseEdit(last_sequence, edit);
        EnqueuePendingEdit(new LazyAppendLogArg{
            .edit = edit, .signal = &completion, .apply_status = &status});
        MaybeScheduleCompaction();
      }
      completion.Wait();
      if (status.ok()) {
        uint64_t handoff_edit_id = 0;
        status = WaitUntilReshardingEditsAcked(&handoff_edit_id);
      }
    }
    if (!status.ok()) {
      MutexLock lock(&mutex_);
      RecordBackgroundError(status);
    }
  }

  {
    FlushPendingReplicationAndWait();
    mutex_.Lock();
    shutting_down_.store(true);
    StopPropagationLocked();
    commit_window_cv_.notify_all();
    WakeSnapshotWatchersLocked();
    background_work_finished_signal_.SignalAll();
    CompletePendingEditControlWaitersLocked(
        Status::IOError("DB is shutting down"));
    XzGrpcRequestCancel();
    if (!has_bg_error_.load(std::memory_order_acquire)) {
      auto* edit_special = new VersionEdit{};  // NOLINT
      edit_special->empty = true;
      EnqueuePendingEdit(new LazyAppendLogArg{edit_special});  // NOLINT

      MaybeScheduleCompaction();

      while (background_compaction_scheduled_cnt_ > 0 ||
             active_edit_appliers_ || HasPendingEdit()) {
        background_work_finished_signal_.Wait();
      }

      // Drain the copy-sync pipeline without mutex_: RunCopySyncBatch
      // takes the sync token first and mutex_ second, so holding mutex_
      // across this Wait() inverts that order and deadlocks against the
      // batch produced by the resharding flush above. The token has to go
      // back the way RunCopySyncBatch's own shutdown path returns it:
      // keeping it here starves every later batch, and the join below
      // then waits on a worker that can never acquire it.
      mutex_.Unlock();
      sync_signal.Wait();
      sync_signal.Notify();

      // Compactions that were still draining above can enqueue one more
      // batch, and the Stop RPCs below take the copy nodes away. Retire
      // the worker here, while they can still ack, so no batch is left to
      // block on peers that are already gone.
      {
        std::lock_guard<std::mutex> lk(copy_sync_mu_);
        copy_sync_exit_ = true;
      }
      copy_sync_cv_.notify_all();
      if (copy_sync_thread_.joinable()) {
        copy_sync_thread_.join();
      }
      mutex_.Lock();
      RemoveObsoleteFiles();
      mutex_.Unlock();
      if (gc_background_thread_.joinable()) RunPrimaryGcReclaim(true);
      gc_reclaim_paused_.store(true, std::memory_order_release);
      mutex_.Lock();
    }
    mutex_.Unlock();
  }
}

void DBImpl::ReleaseResourcesForClose() {
  CancelWriterGenerationArg unpublished;
  {
    MutexLock lock(&mutex_);
    shutting_down_.store(true, std::memory_order_release);
    StopPropagationLocked();
    commit_window_cv_.notify_all();
    WakeSnapshotWatchersLocked();
    storage_failover_cv_.SignalAll();
    background_work_finished_signal_.SignalAll();
    CompletePendingEditControlWaitersLocked(
        Status::IOError("DB is shutting down"));
    if (writer_resources_[1] && writer_resources_[1]->shard) {
      unpublished.set_target_generation(prepared_writer_generation_);
      *unpublished.mutable_target() = *writer_resources_[1]->shard;
    }
  }
  std::array<std::shared_ptr<WriterContext>, 2> admitted;
  {
    MutexLock view(&writer_admission_view_mu_);
    admitted = writer_admission_view_;
  }
  for (const auto& context : admitted) {
    if (context) StopDispatchedWriteLane(*context);
  }
  if (unpublished.target_generation() != 0 && !admitted.back()) {
    CancelPreparedWriterGeneration(unpublished);
  }
  StopWriteCompletionPool();
#ifdef REPLICA_MEM
  StopReplicaSender();
#endif
  {
    std::vector<ImmFlushEntry> unstarted_wals;
    mutex_.Lock();
    for (const auto& context : writer_resources_) {
      if (!context) continue;
      DiscardPreparedSlotLocked(context->prepared_slot);
      for (auto& entry : context->imms) {
        if (!entry.old_logfile) continue;
        unstarted_wals.push_back(entry);
        entry.old_log = nullptr;
        entry.old_logfile = nullptr;
      }
    }
    mutex_.Unlock();
    for (const auto& entry : unstarted_wals) CloseRotatedWal(entry);

    MutexLock lock(&mutex_);
    DiscardDagPreheatSlotLocked();
    while (background_compaction_scheduled_cnt_ > 0 || pending_wal_closes_ ||
           in_flight_preallocs_ || in_flight_imm_flushes_) {
      background_work_finished_signal_.Wait();
    }
  }
  if (main_edit_apply_thread_.joinable()) {
    {
      std::lock_guard lock(main_edit_apply_mu_);
      main_edit_apply_exit_.store(true, std::memory_order_release);
    }
    main_edit_apply_cv_.notify_all();
    main_edit_apply_thread_.join();
  } else if (type == kMain) {
    MutexLock lock(&mutex_);
    if (HasPendingEdit()) ApplyAndLogPendingEdit();
  }
  StopBgCheckThread();
  if (propagation_thread_.joinable()) propagation_thread_.join();

  if (copy_sync_thread_.joinable()) {
    {
      MutexLock lock(&mutex_);
      DropQueuedCopySyncBatches();
    }
    {
      std::lock_guard<std::mutex> lk(copy_sync_mu_);
      copy_sync_exit_ = true;
    }
    sync_signal.Notify();
    copy_sync_cv_.notify_all();
    copy_sync_thread_.join();
  }

  if (ordered_apply_thread_.joinable()) {
    {
      std::lock_guard<std::mutex> lk(ordered_apply_mu_);
      ordered_apply_exit_ = true;
    }
    ordered_apply_cv_.notify_all();
    ordered_apply_thread_.join();
  }
  CloseOrderedReportWaiters();
  if (deferred_db_worker_.joinable()) deferred_db_worker_.join();
  JoinSnapshotWatchers();
  // Drain replica copy work while its destination slot Envs and compute-peer
  // channels are still alive. The enqueue handlers already reject shutdown.
  {
    std::lock_guard<std::mutex> pool_lock(replica_sst_pool_mu_);
    replica_sst_pool_stopping_.store(true, std::memory_order_release);
    replica_sst_pool_.reset();
  }
  db_rpc_server_.reset();
  if (replica_mem_retirement_callbacks_ != nullptr) {
    std::lock_guard lock(replica_mem_retirement_callbacks_->mutex);
    replica_mem_retirement_callbacks_->db = nullptr;
  }
  for (void* cursor : rpc_objects_.TakeAll(RpcObjectKind::kIterator)) {
    delete static_cast<ScanIterator*>(cursor);
  }
  ClearStagedAddL0();
  {
    MutexLock lock(&mutex_);
    for (void* pin : rpc_objects_.TakeAll(RpcObjectKind::kSnapshot)) {
      std::unique_ptr<OwnerSnapshotPin> holder(
          static_cast<OwnerSnapshotPin*>(pin));
      snapshots_.Delete(holder->hold);
    }
    for (void* pin : rpc_objects_.TakeAll(RpcObjectKind::kVersion)) {
      static_cast<Version*>(pin)->Unref();
    }
  }
  for (void* pin : rpc_objects_.TakeAll(RpcObjectKind::kReplicaVersion)) {
    delete static_cast<ReplicaSlotOwner::VersionPin*>(pin);
  }
  for (auto& [slot, owner] : replica_slots_) {
    if (owner != nullptr) owner->Close();
  }
  {
    std::lock_guard lock(gc_bg_mu_);
    gc_bg_exit_ = true;
  }
  gc_bg_cv_.notify_one();
  if (gc_background_thread_.joinable()) gc_background_thread_.join();
  if (enable_compaction_trace_) {
    MutexLock lock(&mutex_);
    std::fprintf(stderr,
                 "elsm_pick_lock_hold_summary node=%u count=%" PRIu64
                 " micros=%" PRIu64 "\n",
                 self_compute_id_.load(std::memory_order_relaxed),
                 elsm_pick_lock_hold_count_, elsm_pick_lock_hold_micros_);
  }
  const uint64_t seal_count = gc_seal_count_.load(std::memory_order_relaxed);
  const uint64_t seal_total = gc_seal_total_us_.load(std::memory_order_relaxed);
  std::fprintf(stderr,
               "elsm_version_gc_summary node=%u seal_n=%" PRIu64
               " seal_avg_us=%" PRIu64 " seal_max_us=%" PRIu64
               " reclaimed_vts=%" PRIu64 " reclaimed_blocks=%" PRIu64
               " cas_retries=%" PRIu64 " skipped_aborted=%" PRIu64 "\n",
               self_compute_id_.load(std::memory_order_relaxed), seal_count,
               seal_count == 0 ? 0 : seal_total / seal_count,
               gc_seal_max_us_.load(std::memory_order_relaxed),
               gc_reclaimed_vts_.load(std::memory_order_relaxed),
               gc_reclaimed_blocks_.load(std::memory_order_relaxed),
               gc_reclaim_cas_retries_.load(std::memory_order_relaxed),
               gc_reclaim_skipped_aborted_.load(std::memory_order_relaxed));
  std::fprintf(
      stderr,
      "elsm_replica_executor node=%u flush_reg=%llu sst_files=%llu "
      "sst_bytes=%llu sst_fail=%llu\n",
      self_compute_id_.load(std::memory_order_relaxed),
      static_cast<unsigned long long>(
          replica_flush_registered_files_.load(std::memory_order_relaxed)),
      static_cast<unsigned long long>(
          replica_sst_prepared_files_.load(std::memory_order_relaxed)),
      static_cast<unsigned long long>(
          replica_sst_prepared_bytes_.load(std::memory_order_relaxed)),
      static_cast<unsigned long long>(
          replica_sst_prepare_failures_.load(std::memory_order_relaxed)));
  std::fflush(stderr);
#ifdef REPLICA_MEM
  for (size_t i = 0; i < tmp_mem_in_copy_node.size(); ++i) {
    pthread_spin_destroy(&tmp_mem_in_copy_node_lock[i]);
  }
  delete[] tmp_mem_in_copy_node_lock;
  tmp_mem_in_copy_node_lock = nullptr;
#endif

  {
    MutexLock lock(&mutex_);
    versions_->SetVersionDestroyedCallback({});
    versions_->current()->remote_version = {};
    for (auto& pending : wait_main_.commits) {
      auto* c = pending.compact->compaction;
      CleanupCompaction(pending.compact, false, true);
      delete c;
    }
    wait_main_.commits.clear();
    DrainRetiredSuperVersionsLocked();
    delete versions_;
  }
  if (!gc_registered_holder_slots_.empty()) {
    const auto local = LocalProcessIdentity();
    const auto holder = VersionBlockGcSlot::ComputeHolderName(
        local.physical_node_id, local.boot_inc);
    for (const auto& [pool, slot] : gc_registered_holder_slots_) {
      const auto gc_slot = GetOrCreateGcSlot(pool, slot);
      if (gc_slot == nullptr) continue;
      const auto status = gc_slot->UnregisterHolder(holder);
      if (!status.ok()) {
        std::fprintf(stderr, "compute GC holder unregister failed: %s\n",
                     status.ToString().c_str());
      }
    }
  }
  if (db_lock_ != nullptr) {
    env_posix_->UnlockFile(db_lock_);
  }
  if (pin_release_thread_.joinable()) {
    {
      std::lock_guard<std::mutex> lk(pin_release_mu_);
      pin_release_exit_ = true;
    }
    pin_release_cv_.notify_all();
    pin_release_thread_.join();
  }
  std::array<std::shared_ptr<WriterContext>, 2> remaining;
  {
    MutexLock lock(&mutex_);
    remaining = writer_resources_;
  }
  for (const auto& context : remaining) {
    if (!context) continue;
    if (context->mem) context->mem->Unref();
    for (const auto& entry : context->imms) entry.mem->Unref();
    delete context->log;
    if (context->logfile) context->logfile->Close();
    delete context->logfile;
  }
  delete table_cache_;

  if (owns_info_log_) {
    delete options_.info_log;
  }
  if (owns_cache_) {
    delete options_.block_cache;
  }
  if (spdk_env_ != nullptr) spdk_env_->StopReturningBlocks();
}

void DBImpl::MaybeIgnoreError(Status* s) const {
  if (s->ok() || options_.paranoid_checks) {
    // No change needed
  } else {
    Log(options_.info_log, "Ignoring error %s", s->ToString().c_str());
    *s = Status::OK();
  }
}

void DBImpl::NoteObsoleteWalLocked(uint64_t number, int64_t owner) {
  if (type != kMain || number == 0) return;
  auto filename = LogFileNameEasy(dbname_, number);
  log_owner_cache_.insert_or_assign(filename, owner);
  if (obsolete_file_candidates_.insert(std::move(filename)).second) {
    RequestObsoleteFilesCleanup();
  }
}

void DBImpl::NoteAbandonedSstLocked(uint64_t number) {
  if (type != kMain || number == 0) return;
  if (obsolete_file_candidates_.insert(TableFileNameEasy(dbname_, number))
          .second) {
    RequestObsoleteFilesCleanup();
  }
}

void DBImpl::CollectObsoleteEdits(std::deque<PendingObsoleteEdit>& edits,
                                  uint64_t min_watermark,
                                  std::set<std::string>& candidates,
                                  std::set<uint64_t>& live) {
  while (!edits.empty() && edits.front().edit_id <= min_watermark) {
    for (uint64_t number : edits.front().deleted_file_numbers) {
      candidates.insert(TableFileNameEasy("", number));
    }
    edits.pop_front();
  }
  for (const auto& edit : edits) {
    live.insert(edit.deleted_file_numbers.begin(),
                edit.deleted_file_numbers.end());
  }
}

bool DBImpl::ObsoleteFileIsPinned(
    FileType type, uint64_t number, int64_t wal_owner,
    const std::set<uint64_t>& live, uint64_t manifest, uint64_t main_wal_floor,
    int client_count, const std::map<uint64_t, uint64_t>& client_wal_floors) {
  switch (type) {
    case kLogFile: {
      const auto client_floor = [&](uint64_t client) {
        const auto it = client_wal_floors.find(client);
        return it == client_wal_floors.end() ? uint64_t{0} : it->second;
      };
      if (wal_owner == -1) return number >= main_wal_floor;
      if (wal_owner >= 0 && wal_owner < client_count) {
        return number >= client_floor(wal_owner);
      }
      if (number >= main_wal_floor) return true;
      for (int client = 0; client < client_count; ++client) {
        if (number >= client_floor(client)) return true;
      }
      return false;
    }
    case kDescriptorFile:
      return number >= manifest;
    case kTableFile:
    case kTempFile:
      return live.contains(number);
    case kCurrentFile:
    case kDBLockFile:
    case kInfoLogFile:
      return true;
  }
  return true;
}

void DBImpl::TakeoverFilePins::Update(
    const std::vector<CollectProtectedBlocksReply>& replies, bool initial) {
  std::set<uint64_t> retained;
  for (const auto& reply : replies) {
    for (uint64_t number : reply.retained_primary_files()) {
      if (initial || files.contains(number)) retained.insert(number);
    }
  }
  files.swap(retained);
}

void DBImpl::DeleteObsoleteBatch(Env* env, const std::string& dbname,
                                 std::span<std::string> names,
                                 std::vector<std::string>& removed) {
  std::vector<std::string> paths;
  paths.reserve(names.size());
  for (const auto& name : names) paths.push_back(dbname + "/" + name);
  std::vector<Status> statuses;
  env->RemoveFiles(paths, &statuses);
  for (size_t i = 0; i < names.size() && i < statuses.size(); ++i) {
    if (statuses[i].ok() || statuses[i].IsNotFound()) {
      removed.push_back(std::move(names[i]));
    }
  }
}

NO_THREAD_SAFETY_ANALYSIS bool DBImpl::RemoveObsoleteFiles() {
  mutex_.AssertHeld();
  if (type != kMain || !obsolete_files_initialized_ || !bg_error_.ok())
    return false;
  if (obsolete_files_running_ || obsolete_manifest_needs_sync_ ||
      storage_failover_frozen_.load(std::memory_order_relaxed))
    return true;

  const int slot = spdk_env_->GetWhichCopy();
  const uint64_t epoch =
      storage_failover_epoch_.load(std::memory_order_relaxed);
  Env* const slot_env = slot_envs_.at(slot).get();
  obsolete_files_running_ = true;
  struct ClearRunning {
    bool& running;
    ~ClearRunning() { running = false; }
  } clear{obsolete_files_running_};

  const auto same_storage = [&] {
    return storage_failover_epoch_.load(std::memory_order_acquire) == epoch &&
           !storage_failover_frozen_.load(std::memory_order_acquire);
  };
  std::vector<std::string> filenames;
  if (obsolete_directory_sweep_.Needed(slot)) {
    // Consume this request before unlocking so a concurrent failure recovery
    // can request another listing without this one clearing it on return.
    obsolete_directory_sweep_.MarkComplete(slot);
    mutex_.Unlock();
    const Status status = slot_env->GetChildren(dbname_, &filenames);
    mutex_.Lock();
    if (!status.ok() || !same_storage() || spdk_env_->GetWhichCopy() != slot ||
        !bg_error_.ok() || obsolete_manifest_needs_sync_) {
      obsolete_directory_sweep_ = {};
      return bg_error_.ok();
    }
    log_owner_cache_.clear();
  }

  const uint64_t manifest = versions_->ManifestFileNumber();
  if (last_swept_manifest_number_ != 0 &&
      last_swept_manifest_number_ < manifest) {
    obsolete_file_candidates_.insert(
        DescriptorFileNameEasy(dbname_, last_swept_manifest_number_));
  }
  last_swept_manifest_number_ = manifest;

  std::set<uint64_t> current_files;
  if (!filenames.empty()) {
    for (int level = 0; level < config::kNumLevels; ++level) {
      for (const auto* file : versions_->current()->files_[level]) {
        current_files.insert(file->number);
      }
    }
    for (auto& filename : filenames) {
      uint64_t number;
      FileType file_type;
      if (!ParseFileName(filename, &number, &file_type) || number == 0)
        continue;
      if (file_type == kLogFile || file_type == kTempFile ||
          (file_type == kTableFile && !current_files.contains(number) &&
           !pending_outputs_.contains(number)) ||
          (file_type == kDescriptorFile && number < manifest)) {
        obsolete_file_candidates_.insert(std::move(filename));
      }
    }
  }

  uint64_t highest_floor = versions_->LogNumber();
  for (const auto& [client, floor] : versions_->log_number_of_each_client_) {
    highest_floor = std::max(highest_floor, floor);
  }
  std::vector<std::string> wal_to_probe;
  for (const auto& filename : obsolete_file_candidates_) {
    uint64_t number;
    FileType file_type;
    if (ParseFileName(filename, &number, &file_type) && file_type == kLogFile &&
        number < highest_floor && !log_owner_cache_.contains(filename)) {
      wal_to_probe.push_back(filename);
    }
  }

  if (!wal_to_probe.empty()) {
    std::vector<std::pair<std::string, int64_t>> probed_owners;
    mutex_.Unlock();
    for (auto& filename : wal_to_probe) {
      if (!same_storage()) break;
      RandomAccessFile* wal = nullptr;
      if (slot_env->NewRandomAccessFile(filename, &wal, slot).ok()) {
        const int64_t owner = wal->GetWhichClient();
        delete wal;
        if (owner != UNKNOWN_WHICH_CLIENT) {
          probed_owners.emplace_back(std::move(filename), owner);
        }
      }
    }
    mutex_.Lock();
    if (!same_storage() || spdk_env_->GetWhichCopy() != slot ||
        !bg_error_.ok() || obsolete_manifest_needs_sync_) {
      return bg_error_.ok();
    }
    log_owner_cache_.insert(std::make_move_iterator(probed_owners.begin()),
                            std::make_move_iterator(probed_owners.end()));
  }

  std::set<uint64_t> live;
  const auto collect_edits = [&]() EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    const uint64_t min_wm =
        std::min(GetMinAckedWatermarkLocked(), last_completed_client_edit_id_);
    CollectObsoleteEdits(pending_obsolete_edits_, min_wm,
                         obsolete_file_candidates_, live);
    CollectObsoleteEdits(pending_obsolete_edits_copy_,
                         GetMinCopyAckedWatermarkLocked(),
                         obsolete_file_candidates_, live);
  };
  collect_edits();
  const bool needs_live_versions = std::any_of(
      obsolete_file_candidates_.begin(), obsolete_file_candidates_.end(),
      [](const std::string& filename) {
        uint64_t number;
        FileType type;
        return ParseFileName(filename, &number, &type) &&
               (type == kTableFile || type == kTempFile);
      });
  if (needs_live_versions) {
    if (!takeover_file_pins_.files.empty()) {
      const auto request = takeover_file_pins_.request;
      std::vector<CollectProtectedBlocksReply> replies;
      mutex_.Unlock();
      const auto status = QuerySurvivingCompute(request, &replies);
      mutex_.Lock();
      if (!same_storage() || spdk_env_->GetWhichCopy() != slot ||
          !bg_error_.ok() || obsolete_manifest_needs_sync_)
        return bg_error_.ok();
      if (status.ok()) takeover_file_pins_.Update(replies, false);
    }
    std::vector<Version*> live_versions;
    versions_->SnapshotVersionsLocked(&live_versions);
    mutex_.Unlock();
    live.clear();
    VersionSet::AddLiveFilesFromVersions(live_versions, &live);
    const std::unordered_set<const Version*> seen_versions(
        live_versions.begin(), live_versions.end());
    mutex_.Lock();
    const bool valid = same_storage() && spdk_env_->GetWhichCopy() == slot &&
                       bg_error_.ok() && !obsolete_manifest_needs_sync_;
    if (valid) {
      versions_->AddLiveFilesExcludingLocked(seen_versions, &live);
      live.insert(pending_outputs_.begin(), pending_outputs_.end());
      takeover_file_pins_.AddLiveFiles(live);
    }
    for (Version* v : live_versions) {
      v->Unref();
    }
    if (!valid) return bg_error_.ok();
    collect_edits();
  }
  const uint64_t current_manifest = versions_->ManifestFileNumber();
  const uint64_t main_floor = versions_->LogNumber();
  const auto& client_floors = versions_->log_number_of_each_client_;
  if (pending_obsolete_edits_.size() > kPendingObsoleteMax &&
      pending_obsolete_edits_.size() >
          pending_obsolete_last_alarm_size_ + 1000) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "pending_obsolete queue overflow:", pending_obsolete_edits_.size());
    pending_obsolete_last_alarm_size_ = pending_obsolete_edits_.size();
  } else if (pending_obsolete_edits_.size() <
             pending_obsolete_last_alarm_size_) {
    pending_obsolete_last_alarm_size_ = 0;
  }
  const bool has_pinned_edits =
      !pending_obsolete_edits_.empty() || !pending_obsolete_edits_copy_.empty();

  std::vector<std::string> files_to_delete;
  std::vector<uint64_t> ssts_to_evict;
  for (const auto& filename : obsolete_file_candidates_) {
    uint64_t number;
    FileType file_type;
    if (!ParseFileName(filename, &number, &file_type)) continue;
    int64_t owner = UNKNOWN_WHICH_CLIENT;
    if (file_type == kLogFile) {
      const auto cached = log_owner_cache_.find(filename);
      if (cached == log_owner_cache_.end()) continue;
      owner = cached->second;
    }
    if (ObsoleteFileIsPinned(file_type, number, owner, live, current_manifest,
                             main_floor, options_.client_cnt, client_floors)) {
      continue;
    }
    if (file_type == kTableFile) ssts_to_evict.push_back(number);
    files_to_delete.push_back(filename);
  }

  if (files_to_delete.empty())
    return has_pinned_edits || !obsolete_file_candidates_.empty();

  std::vector<std::string> removed;
  mutex_.Unlock();
  for (uint64_t number : ssts_to_evict) table_cache_->Evict(number);
  constexpr size_t kDeleteChunkSize = 192;
  for (size_t offset = 0; offset < files_to_delete.size();
       offset += kDeleteChunkSize) {
    if (!same_storage()) break;
    const size_t n =
        std::min(kDeleteChunkSize, files_to_delete.size() - offset);
    DeleteObsoleteBatch(slot_env, dbname_,
                        std::span(files_to_delete).subspan(offset, n), removed);
  }
  mutex_.Lock();
  if (!same_storage()) return true;
  for (const auto& filename : removed) {
    log_owner_cache_.erase(filename);
    obsolete_file_candidates_.erase(filename);
  }
  return has_pinned_edits || !obsolete_file_candidates_.empty();
}

Status CheckUnknownWalOwner(Env* env, const std::string& filename,
                            int64_t client) {
  uint64_t size = 0;
  if (client == UNKNOWN_WHICH_CLIENT &&
      env->GetFileSize(filename, &size).ok() && size == 0)
    return Status::OK();
  return Status::Corruption("missing WAL owner", filename);
}

Status DBImpl::Recover(VersionEdit* edit, bool* save_manifest) {
  mutex_.AssertHeld();
  if (type == kMain) {
    // Ignore error from CreateDir since the creation of the DB is
    // committed only when the descriptor is created, and this directory
    // may already exist from a previous failed creation attempt.
    env_posix_->CreateDir(dbname_);
    assert(db_lock_ == nullptr);
    Status s = env_posix_->LockFile(LockFileName(dbname_), &db_lock_);
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr("dbname:", dbname_,
                                                     "lock file failed");
      return s;
    }

    Env* storage = spdk_env_ ? spdk_env_ : env_posix_;
    const uint64_t generation =
        spdk_env_ ? SlotRebindGeneration(options_.which_copy) : 0;
    std::string manifest;
    const Status current =
        spdk_env_ ? ReadCurrentFile(storage, dbname_, generation, &manifest)
                  : storage->FileExists(CurrentFileName(dbname_));
    if (!current.ok() && !current.IsNotFound()) return current;
    const bool exists = current.ok();
    if (exists && options_.error_if_exists)
      return Status::InvalidArgument(dbname_, "exists");
    if (!exists && !options_.create_if_missing)
      return Status::InvalidArgument(dbname_, "missing");
    uint64_t next_epoch;
    if (spdk_env_) {
      s = OpenMainAuthority();
      if (!s.ok()) return s;
      next_epoch = main_authority_.authority_epoch;
      auto checkpoint = std::make_shared<RoutingCheckpointTracker>();
      s = spdk_env_->GetZookeeperClient()->ReadRoutingCheckpoint(
          checkpoint.get(), &checkpoint_version_);
      if (!s.ok() && (!s.IsNotFound() || exists)) return s;
      if (s.ok()) {
        if (exists && checkpoint->entries.empty())
          return Status::Corruption("missing durable routing entries");
        owner_sequences_.inherited_sequence_floor =
            checkpoint->inherited_sequence_floor;
        windows_.Restore(*checkpoint);
        persisted_checkpoint_ = std::move(checkpoint);
      }
      // Initial ranges and fresh peer boot IDs become available at peer
      // binding.
      s = Status::OK();
    } else {
      EnsureOrderedOutboxLocked(ordered_outbox_);
      EnsureOrderedOutboxLocked(ordered_outbox_copy_);
      // POSIX-only tests have no shared issuer.
      const std::string path = dbname_ + "/ORDERED_EPOCH";
      std::string bytes;
      uint64_t previous = 0;
      const Status epoch_status = env_posix_->FileExists(path);
      if (!epoch_status.ok() && !epoch_status.IsNotFound()) return epoch_status;
      if (epoch_status.ok()) {
        s = ReadFileToString(env_posix_, path, &bytes);
        if (!s.ok()) return s;
        Slice input(bytes);
        if (!GetVarint64(&input, &previous) || !input.empty() ||
            previous == UINT64_MAX)
          return Status::Corruption("invalid ordered epoch");
      }
      next_epoch = std::max({previous, ordered_outbox_->Epoch(),
                             ordered_outbox_copy_->Epoch()}) +
                   1;
      bytes.clear();
      PutVarint64(&bytes, next_epoch);
      s = WriteStringToFileSync(env_posix_, bytes, path + ".tmp");
      if (s.ok()) s = env_posix_->RenameFile(path + ".tmp", path);
      if (!s.ok()) return s;
      authority_->SetEpoch({published_main_node_id_, next_epoch});
    }

    std::vector<std::pair<uint64_t, ReservationState>> last_reservations;
    std::vector<std::string> recovered_cursors;
    uint64_t recovered_file_number_hi = 0;
    std::vector<RecoveredReservation> recovered_jobs;
    mutex_.Unlock();
    s = authority_->RecoverLedger(&last_reservations, &recovered_cursors,
                                  &recovered_file_number_hi, &recovered_jobs);
    mutex_.Lock();
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "compaction ledger recover failed", s.ToString());
      return s;
    }
    uint64_t max_reservation_job_id = 0;
    for (const auto& [job_id, state] : last_reservations) {
      (void)state;
      max_reservation_job_id = std::max(max_reservation_job_id, job_id);
    }
    if (max_reservation_job_id >= kJobIdLimit)
      return Status::Corruption("invalid job id");
    authority_->SetNextJobId(max_reservation_job_id + 1);
    for (const RecoveredReservation& job : recovered_jobs) {
      if (job.state == ReservationState::kCommitted ||
          job.state == ReservationState::kAborted || job.req.job_id == 0) {
        continue;
      }
      Status refill = reservation_table_->TryReserve(job.req);
      if (!refill.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "reservation refill failed", refill.ToString());
        return refill;
      }
    }
    versions_->LoadShardCursors(recovered_cursors);
    // Every distributed lease is covered by shared_file_hi_ before grant.
    // Local replay may raise the floor but is unnecessary on a different host.
    std::vector<std::string> filenames;
    uint64_t discovered = 0;
    for (const auto& [slot, env] : slot_envs_) {
      std::vector<std::string> files;
      s = env->GetChildren(dbname_, &files);
      if (!s.ok()) return s;
      for (const auto& name : files) {
        uint64_t id;
        FileType kind;
        if (ParseFileName(name, &id, &kind))
          discovered = std::max(discovered, id);
      }
      if (slot == options_.which_copy || !spdk_env_)
        filenames = std::move(files);
    }
    uint64_t floor = ComputeSafeFileNumberFloor(1, shared_file_hi_, discovered,
                                                recovered_file_number_hi);
    if (current.IsNotFound()) {
      if (floor == UINT64_MAX) return Status::IOError("file numbers exhausted");
      if (spdk_env_) {
        s = PersistIssuerHighWater(floor + 1, shared_job_hi_);
        if (!s.ok()) return s;
      }
      s = versions_->NewDB(floor, generation);
      if (!s.ok()) return s;
    }
    s = versions_->Recover(save_manifest, false, generation);
    if (!s.ok()) return s;
    floor = ComputeSafeFileNumberFloor(versions_->NextFileNumberForAuthority(),
                                       shared_file_hi_, discovered,
                                       recovered_file_number_hi);
    if (floor == UINT64_MAX) return Status::IOError("file numbers exhausted");
    versions_->MarkFileNumberUsed(floor - 1);
    file_number_issuer_->RaiseToAtLeast(floor);
    mutex_.Unlock();
    s = authority_->OpenLedgerForAppend();
    mutex_.Lock();
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "compaction ledger open failed", s.ToString());
      return s;
    }
    for (const auto& job : recovered_jobs) {
      const auto& req = job.req;
      const CompactionAttempt id{req.job_id, req.attempt};
      const bool installed =
          versions_->InstalledCompactionAttempts().contains(id);
      if (ReservationHoldsTokens(job.state)) {
        s = PersistCompactionReleaseLocked(req.job_id, req.attempt, installed,
                                           kInvalidPlannerShard, Slice());
        if (!s.ok()) return s;
      } else if (installed && job.state == ReservationState::kCommitted) {
        versions_->settled_attempts_.insert(id);
      }
    }
    if (spdk_env_ && versions_->descriptor_log_ == nullptr) {
      // Recover's tentative MANIFEST number can lie inside a historic lease.
      const auto manifest = AllocateFileNumber(false);
      if (!manifest) return Status::IOError("cannot reserve MANIFEST number");
      versions_->manifest_file_number_ = manifest;
    }
    SequenceNumber max_sequence(0);
    std::set<uint64_t> expected;
    versions_->AddLiveFiles(&expected);
    uint64_t number = 0;
    FileType type{};
    std::vector<uint64_t> logs;
    for (const auto& filename : filenames) {
      if (ParseFileName(filename, &number, &type)) {
        if (type == kTableFile) expected.erase(number);
        if (type != kLogFile) continue;
        RandomAccessFile* raw = nullptr;
        const auto path = spdk_env_ ? filename : dbname_ + "/" + filename;
        s = storage->NewRandomAccessFile(path, &raw, options_.which_copy);
        if (!s.ok()) return s;
        std::unique_ptr<RandomAccessFile> wal(raw);
        const auto client = wal->GetWhichClient();
        if (client < -1) {
          s = CheckUnknownWalOwner(storage, path, client);
          if (!s.ok()) return s;
          continue;
        }
        uint64_t floor = versions_->LogNumber();
        if (client >= 0) {
          const auto& floors = versions_->log_number_of_each_client_;
          const auto it = floors.find(client);
          floor = it == floors.end() ? 0 : it->second;
        }
        if (number >= floor) logs.push_back(number);
      }
    }
    if (!expected.empty()) {
      char buf[50];                                              // NOLINT
      std::snprintf(buf, sizeof(buf), "%d missing files; e.g.",  // NOLINT
                    static_cast<int>(expected.size()));
      return Status::Corruption(buf,  // NOLINT
                                TableFileName(dbname_, *(expected.begin())));
    }

    // Recover in the order in which the logs were generated
    std::ranges::sort(logs);
    for (size_t i = 0; i < logs.size(); i++) {
      s = RecoverLogFile(logs[i], (i == logs.size() - 1), save_manifest, edit,
                         &max_sequence);
      if (!s.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr("recover log failed",
                                                       s.ToString());
        return s;
      }

      // The previous incarnation may not have written any MANIFEST
      // records after allocating this log number.  So we manually
      // update the file number allocation counter in VersionSet.
      versions_->MarkFileNumberUsed(logs[i]);
    }

    if (versions_->LastSequence() < max_sequence) {
      versions_->SetLastSequence(max_sequence);
    }

    {
      EnsureOrderedOutboxLocked(ordered_outbox_);
      EnsureOrderedOutboxLocked(ordered_outbox_copy_);
      last_completed_client_edit_id_ = versions_->DurableEditId();
      owner_sequences_.max_installed_sequence =
          versions_->OwnerMaxInstalledSequences();
      ordered_outbox_->StartNewEpoch(next_epoch,
                                     last_completed_client_edit_id_);
      ordered_outbox_copy_->StartNewEpoch(next_epoch, 0);
      InitFollowerPropagationWatermarks(last_completed_client_edit_id_);
      copy_acked_watermark_.clear();
      for (int slot = 0; slot <= options_.copy_cnt; ++slot) {
        if (slot != options_.which_copy) copy_acked_watermark_[slot] = 0;
      }

      if (!spdk_env_) return Status::OK();
      const Status rs = RegisterSelfAsMember();
      if (!rs.ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "register member failed:", rs.ToString());
        return rs;
      }
    }
  }
  if (type == kClient) {
    env_posix_->CreateDir(dbname_ + std::string("client") +
                          std::to_string(options_.which_client));
    const Status s = versions_->Recover(save_manifest);
    *save_manifest = false;
    if (!s.ok()) return s;
    EnsureOrderedStreamLocked();
    if (versions_->latest_recovered_edit_id_ != 0 ||
        versions_->recovered_authority_epoch_ != 0) {
      std::vector<OrderedVersionEdit> epoch_dropped;
      ordered_stream_->SetEpochAndWatermark(
          versions_->recovered_authority_epoch_,
          versions_->latest_recovered_edit_id_, &epoch_dropped);
      for (auto& d : epoch_dropped) {
        EnqueueRemotePinRelease(d.payload.remote_version);
      }
    }
    if (versions_->recovered_authority_epoch_ != 0) {
      authority_epoch_.store(versions_->recovered_authority_epoch_,
                             std::memory_order_release);
    }
    auto& membership = versions_->recovered_membership_;
    while (!ConfirmMembership(membership)) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config::kJoinBarrierPollMs));
      const RefreshMembershipArg refresh_arg;
      const auto call = XZ_GRPC_SYNC_CALL(grpc_to_db_manager_node,
                                          RefreshMembership, refresh_arg);
      if (!call->GetStatus()->ok()) {
        return Status::IOError(call->GetStatus()->error_message());
      }
      const auto& refreshed = call->GetReplyConstRef();
      membership.membership_epoch = refreshed.membership_epoch();
      membership.main_node_id = refreshed.main_node_id();
      membership.ordered_compute_node_ids.assign(
          refreshed.ordered_compute_node_ids().begin(),
          refreshed.ordered_compute_node_ids().end());
      membership.capability_digest = refreshed.capability_digest();
      if (refreshed.authority_epoch() != 0) {
        versions_->recovered_authority_epoch_ = refreshed.authority_epoch();
        authority_epoch_.store(refreshed.authority_epoch(),
                               std::memory_order_release);
      }
    }
    const Status rs = RegisterSelfAsMember();
    if (!rs.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr("register member failed:",
                                                     rs.ToString());
      return rs;
    }
  }
  return Status::OK();
}

Status DBImpl::RecoverLogFile(uint64_t log_number, bool last_log,
                              bool* save_manifest, VersionEdit* edit,
                              SequenceNumber* max_sequence) {
  struct LogReporter : public log::Reader::Reporter {
    Env* env{};
    Logger* info_log{};
    const char* fname{};
    Status* status{};  // null if options_.paranoid_checks==false
    void Corruption(size_t bytes, const Status& s) override {
      Log(info_log, "%s%s: dropping %d bytes; %s",
          (this->status == nullptr ? "(ignoring error) " : ""), fname,
          static_cast<int>(bytes), s.ToString().c_str());
      if (this->status != nullptr && this->status->ok()) *this->status = s;
    }
  };

  mutex_.AssertHeld();

  // Open the log file
  std::string fname = LogFileName(dbname_, log_number);
  SequentialFile* file = nullptr;
  Status status =
      (spdk_env_ ? spdk_env_ : env_posix_)->NewSequentialFile(fname, &file);
  if (!status.ok()) {
    MaybeIgnoreError(&status);
    return status;
  }

  // Create the log reader.
  LogReporter reporter;
  reporter.env = env_;
  reporter.info_log = options_.info_log;
  reporter.fname = fname.c_str();
  reporter.status = (options_.paranoid_checks ? &status : nullptr);
  // We intentionally make log::Reader do checksumming even if
  // paranoid_checks==false so that corruptions cause entire commits
  // to be skipped instead of propagating bad information (like overly
  // large sequence numbers).
  log::Reader reader(file, &reporter, true /*checksum*/, 0 /*initial_offset*/);
  Log(options_.info_log, "Recovering log #%llu",
      static_cast<unsigned long long>(log_number));

  // Read all the records and add to a memtable
  std::string scratch;
  Slice record;
  WriteBatch batch;
  int compactions = 0;
  MemTable* mem = nullptr;
  while (reader.ReadRecord(&record, &scratch) && status.ok()) {
    if (record.size() < 12) {  // NOLINT
      reporter.Corruption(record.size(),
                          Status::Corruption("log record too small"));
      continue;
    }
    WriteBatchInternal::SetContents(&batch, record);

    if (mem == nullptr) {
      mem = new MemTable(internal_comparator_);
      mem->Ref();
    }
    status = WriteBatchInternal::InsertInto(&batch, mem);
    MaybeIgnoreError(&status);
    if (!status.ok()) {
      break;
    }
    const SequenceNumber last_seq = WriteBatchInternal::Sequence(&batch) +
                                    WriteBatchInternal::Count(&batch) - 1;
    *max_sequence = std::max(last_seq, *max_sequence);

    if (mem->ApproximateMemoryUsage() > options_.write_buffer_size) {
      compactions++;
      *save_manifest = true;
      status = WriteLevel0Table(mem, edit);
      mem->Unref();
      mem = nullptr;
      if (!status.ok()) {
        // Reflect errors immediately so that conditions like full
        // file-systems cause the DB::Open() to fail.
        break;
      }
    }
  }

  delete file;

  // See if we should keep reusing the last log file.
  if (status.ok() && options_.reuse_logs && last_log && compactions == 0) {
    assert(writer_context_->logfile == nullptr);
    assert(writer_context_->log == nullptr);
    assert(writer_context_->mem == nullptr);
    uint64_t lfile_size = 0;
    if (env_->GetFileSize(fname, &lfile_size).ok() &&
        env_->NewAppendableFile(fname, &writer_context_->logfile).ok()) {
      Log(options_.info_log, "Reusing old log %s \n", fname.c_str());
      writer_context_->log =
          new log::Writer(writer_context_->logfile, lfile_size);
      writer_context_->logfile_number = log_number;
      if (mem != nullptr) {
        mem->FillBloomFromRecoveredLog();
        writer_context_->mem = mem;
        mem = nullptr;
      } else {
        // mem can be nullptr if lognum exists but was empty.
        writer_context_->mem = new MemTable(internal_comparator_);
        writer_context_->mem->Ref();
      }
      InstallSuperVersionLocked(versions_->current());
    }
  }

  if (mem != nullptr) {
    // mem did not get reused; compact it.
    if (status.ok()) {
      *save_manifest = true;
      status = WriteLevel0Table(mem, edit);
    }
    mem->Unref();
  }

  return status;
}

void DBImpl::RecordBackgroundError(const Status& s) {
  mutex_.AssertHeld();
  if (bg_error_.ok()) {
    bg_error_ = s;
    has_bg_error_.store(true, std::memory_order_release);
    DrainDeferredLocalFlushesLocked();
    CompletePendingEditControlWaitersLocked(s);
    commit_window_cv_.notify_all();
    WakeSnapshotWatchersLocked();
    background_work_finished_signal_.SignalAll();
    if (type == kMain && HasPendingEdit()) ScheduleMainEditApply();
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "background error recorded:", s.ToString(),
        " type=", static_cast<int>(type),
        " which_client=", options_.which_client);
  }
}

void DBImpl::CompletePendingEditControlWaitersLocked(const Status& status) {
  mutex_.AssertHeld();
  for (const auto& completion : pending_edit_control_completions_) {
    completion->Complete(status);
  }
  pending_edit_control_completions_.clear();
}

void DBImpl::CancelPendingEditControlWaitersLocked(const Status& status) {
  mutex_.AssertHeld();
  for (const auto& completion : pending_edit_control_completions_) {
    completion->Cancel(status);
  }
  pending_edit_control_completions_.clear();
}

bool DBImpl::GetProperty(const Slice& property, std::string* value) {
  value->clear();
  if (property == "leveldb.options-digest") {
    *value = OptionsDigest();
    return true;
  }
  if (property == "leveldb.reshard-stats") {
    return windows_.ReadStats(
        change_range_mutex, routing_cache_, reshard_completed_, value,
        planning_active_.load(std::memory_order_acquire) ||
            dag_active_.load(std::memory_order_acquire) ||
            reshard_planner_.settling_takeover.load(std::memory_order_acquire));
  }
  if (property == "leveldb.replica-slot-l0-stats") {
    const auto scale = ha_failover_scale_.Read();
    char formatted_score[64];
    std::snprintf(formatted_score, sizeof(formatted_score), "%.3f",
                  ha_l1plus_compaction_score_.load(std::memory_order_relaxed));
    const bool copy_pending =
        copy_sync_staged_.load(std::memory_order_relaxed) ||
        copy_sync_batches_.load(std::memory_order_relaxed) != 0 ||
        copy_sync_awaiting_ack_.load(std::memory_order_relaxed);
    *value =
        "primary_l0=" +
        std::to_string(ha_primary_l0_count_.load(std::memory_order_relaxed)) +
        " pending_sync_files=" + std::to_string(scale.pending_sync_files) +
        " flush_files=" + std::to_string(scale.flush_files) +
        " failover_scale=" + std::to_string(scale.total()) +
        " copy_pending=" + std::to_string(copy_pending) + " batch_size=" +
        std::to_string(
            replication_batch_size_.load(std::memory_order_relaxed)) +
        " l1plus_score=" + formatted_score;
    return true;
  }

  MutexLock l(&mutex_);
  Slice in = property;
  Slice prefix("leveldb.");
  if (!in.starts_with(prefix)) return false;
  in.remove_prefix(prefix.size());

  if (in.starts_with("num-files-at-level")) {
    in.remove_prefix(strlen("num-files-at-level"));
    uint64_t level = 0;
    bool ok = ConsumeDecimalNumber(&in, &level) && in.empty();
    if (!ok || level >= config::kNumLevels) {
      return false;
    }
    char buf[100];
    std::snprintf(buf, sizeof(buf), "%d",
                  versions_->NumLevelFiles(static_cast<int>(level)));
    *value = buf;
    return true;
  }
  if (in == "compaction-idle") {
    int running = 0;
    for (int level = 0; level < config::kNumLevels; level++) {
      if (doing_compaction[level]->load(std::memory_order_acquire) > 0) {
        running++;
      }
    }
    bool has_imm = false;
    bool flushing = false;
    for (const auto& resource : writer_resources_) {
      if (resource == nullptr) {
        continue;
      }
      has_imm = has_imm || resource->HasImm();
      flushing = flushing || resource->flushing.load(std::memory_order_relaxed);
    }
    const double idle_score = versions_->GlobalCompactionScore();
    const bool applying = type == kMain && active_edit_appliers_ > 0;
    const bool edit_scheduled = applying || (type == kMain && HasPendingEdit());
    char buf[512];
    std::snprintf(
        buf, sizeof(buf),
        "scheduled=%d running=%d imm=%d flushing=%d score=%.6f needs=%d "
        "bg_error=%d flush_q=%d flush_r=%d compact_q=%d compact_r=%d "
        "edit_q=%d edit_r=%d pending_edit=%d ordered_edit_inflight=%llu",
        background_compaction_scheduled_cnt_.load(std::memory_order_relaxed) +
            edit_scheduled,
        running, has_imm ? 1 : 0, flushing ? 1 : 0, idle_score,
        idle_score >= 1.0 ? 1 : 0, bg_error_.ok() ? 0 : 1,
        bg_admission_.flush_queued, bg_admission_.flush_running,
        bg_admission_.compaction_queued, bg_admission_.compaction_running,
        bg_admission_.edit_queued, bg_admission_.edit_running + applying,
        pending_edit_count_.load(std::memory_order_relaxed),
        static_cast<unsigned long long>(
            ordered_edit_inflight_.load(std::memory_order_relaxed)));
    value->assign(buf);
    Version* cur = versions_->current();
    for (int level = 0; level < config::kNumLevels - 1; ++level) {
      char debt_buf[96];
      std::snprintf(debt_buf, sizeof(debt_buf), " debtL%d=%llu/%d", level,
                    static_cast<unsigned long long>(cur->DebtBytes(level)),
                    cur->DebtFiles(level));
      value->append(debt_buf);
    }
    for (size_t n = 0; n < subcompaction_dispatched_.size(); ++n) {
      char node_buf[80];
      std::snprintf(
          node_buf, sizeof(node_buf), " node%zu=%llu/%llu", n,
          static_cast<unsigned long long>(
              subcompaction_dispatched_[n]->load(std::memory_order_relaxed)),
          static_cast<unsigned long long>(
              subcompaction_completed_[n]->load(std::memory_order_relaxed)));
      value->append(node_buf);
    }
    return true;
  }
  if (in == "stats") {
    char buf[200];
    std::snprintf(buf, sizeof(buf),
                  "                               Compactions\n"
                  "Level  Files Size(MB) Time(sec) Read(MB) Write(MB)\n"
                  "--------------------------------------------------\n");
    value->append(buf);
    for (int level = 0; level < config::kNumLevels; level++) {
      int files = versions_->NumLevelFiles(level);
      if (stats_[level].micros > 0 || files > 0) {
        std::snprintf(buf, sizeof(buf), "%3d %8d %8.0f %9.0f %8.0f %9.0f\n",
                      level, files, versions_->NumLevelBytes(level) / 1048576.0,
                      stats_[level].micros / 1e6,
                      stats_[level].bytes_read / 1048576.0,
                      stats_[level].bytes_written / 1048576.0);
        value->append(buf);
      }
    }
    return true;
  }
  if (in == "sstables") {
    *value = versions_->current()->DebugString();
    return true;
  }
  if (in == "approximate-memory-usage") {
    size_t total_usage = options_.block_cache->TotalCharge();
    for (const auto& resource : writer_resources_) {
      if (resource == nullptr) {
        continue;
      }
      resource->ForEachMemTableNewestFirst(
          [&](MemTable* mem) { total_usage += mem->ApproximateMemoryUsage(); });
      if (resource->prepared_slot.ready) {
        total_usage += resource->prepared_slot.mem->ApproximateMemoryUsage();
      }
    }
    char buf[50];
    std::snprintf(buf, sizeof(buf), "%llu",
                  static_cast<unsigned long long>(total_usage));
    value->append(buf);
    return true;
  }

  return false;
}

void DBImpl::GetApproximateSizes(const Range* range, int n, uint64_t* sizes) {
  // TODO(opt): better implementation
  MutexLock l(&mutex_);
  Version* v = versions_->current();
  v->Ref();

  for (int i = 0; i < n; i++) {
    // Convert user_key into a corresponding internal key.
    InternalKey k1(range[i].start, kMaxSequenceNumber, kValueTypeForSeek);
    InternalKey k2(range[i].limit, kMaxSequenceNumber, kValueTypeForSeek);
    uint64_t start = versions_->ApproximateOffsetOf(v, k1);
    uint64_t limit = versions_->ApproximateOffsetOf(v, k2);
    sizes[i] = (limit >= start ? limit - start : 0);
  }

  v->Unref();
}

// Default implementations of convenience methods that subclasses of DB
// can call if they wish
Status DB::Put(const WriteOptions& opt, const Slice& key, const Slice& value) {
  WriteBatch batch;
  batch.Put(key, value);
  return Write(opt, &batch);
}

Status DB::Delete(const WriteOptions& opt, const Slice& key) {
  WriteBatch batch;
  batch.Delete(key);
  return Write(opt, &batch);
}

DB::~DB() = default;

namespace {

template <typename Arg>
void FillJoinArg(Arg* arg, const JoinId& id) {
  arg->set_role(id.role);
  arg->set_node_id(id.node_id);
  arg->set_boot_epoch(id.boot_epoch);
  arg->set_phase(id.phase);
}

}  // namespace

std::string DBImpl::OptionsDigest() const {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << "ELSM_OPTIONS_DIGEST write_buffer_size=" << options_.write_buffer_size
      << " max_file_size=" << options_.max_file_size
      << " max_open_files=" << options_.max_open_files << " block_cache_size="
      << (options_.block_cache ? config::kBlockCacheSize : 0)
      << " compression=" << static_cast<int>(options_.compression)
      << " block_restart_interval=" << options_.block_restart_interval
#ifdef REUSE_DATA_BLOCK
      << " reuse_data_block=1"
#else
      << " reuse_data_block=0"
#endif
#ifdef SUB_COMPACTION
      << " sub_compaction=1"
#else
      << " sub_compaction=0"
#endif
#ifdef REPLICA_MEM
      << " replica_mem=" << replica_sender_started_
#else
      << " replica_mem=0"
#endif
      << " client_cnt=" << options_.client_cnt
      << " copy_cnt=" << options_.copy_cnt;
  return out.str();
}

Status DBImpl::OpenForMainTakeover(const Options& options,
                                   const std::string& dbname, DB** dbptr) {
  *dbptr = nullptr;
  if (options.type != kMain || !options.spdk_env)
    return Status::InvalidArgument("main takeover requires shared authority");
  auto* zk = options.spdk_env->GetZookeeperClient();
  if (!zk) return Status::InvalidArgument("missing takeover authority");
  MainAuthorityRecord authority;
  int32_t version;
  auto status = zk->ReadMainAuthority(&authority, &version);
  if (!status.ok()) return status;
  if (authority.state != MainAuthorityState::kReady ||
      authority.current_primary_slot > static_cast<uint32_t>(options.copy_cnt))
    return Status::Aborted("invalid takeover authority");
  Options primary = options;
  primary.which_copy = authority.current_primary_slot;
  primary.which_client = -1;
  primary.spdk_env->SetWhichCopy(primary.which_copy);
  uint64_t generation;
  try {
    generation = primary.spdk_env->GetStorageSlotGeneration(primary.which_copy);
  } catch (const std::exception& error) {
    return Status::IOError("takeover primary generation", error.what());
  }
  std::string manifest;
  status = ReadCurrentFile(primary.spdk_env, dbname, generation, &manifest);
  if (!status.ok()) return status;
  auto db = std::make_unique<DBImpl>(primary, dbname, true);
  db->slot_copy_state_.at(primary.which_copy)
      .rebind_generation.store(generation);
  db->main_authority_ = std::move(authority);
  db->main_authority_version_ = version;
  db->source_copy_ = primary.which_copy;
  status = db->RunMainTakeover();
  if (status.ok()) *dbptr = db.release();
  return status;
}

Status DB::Open(const Options& input, const std::string& dbname, DB** dbptr) {
  *dbptr = nullptr;
  Options options = input;
  MainAuthorityRecord authority;
  int32_t version = -1;
  if (!options.create_if_missing && options.spdk_env) {
    if (auto* zk = options.spdk_env->GetZookeeperClient()) {
      auto status = zk->ReadMainAuthority(&authority, &version);
      if (!status.ok()) return status;
      status = ResolveReopenSlots(authority, options.copy_cnt, 0,
                                  &options.which_copy, nullptr);
      if (!status.ok()) return status;
      options.spdk_env->SetWhichCopy(options.which_copy);
    }
  }
  auto construct = [&] {
    auto* db = new DBImpl(options, dbname);
    if (version >= 0) {
      db->source_copy_ = options.which_copy;
      db->main_authority_ = authority;
      db->main_authority_version_ = version;
      db->replica_config_epoch_.store(authority.replica_config_epoch);
    }
    return db;
  };
  if (options.type == kMain) {
    *dbptr = nullptr;

    auto* main_node_impl = construct();
    main_node_impl->mutex_.Lock();
    VersionEdit edit;
    // Recover handles create_if_missing, error_if_exists
    bool save_manifest = false;
    Status s = main_node_impl->Recover(&edit, &save_manifest);
    if (s.ok() && main_node_impl->writer_context_->mem == nullptr) {
      s = main_node_impl->InitializeEmptyWriterResources(
          *main_node_impl->writer_context_);
      if (s.ok()) {
        edit.SetLogNumber(main_node_impl->writer_context_->logfile_number);
      } else {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "NewWritableFileWithEasyFileName error!");
      }
    }
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "main_node_impl->Recover error!");
    }

    if (s.ok() && save_manifest) {
      edit.SetLogNumber(main_node_impl->writer_context_->logfile_number);
      edit.remote_version = RpcObjectHandle{};
      s = main_node_impl->versions_->LogAndApply(&edit,
                                                 &main_node_impl->mutex_);
    }
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "main_node_impl->versions_->LogAndApply error!");
    }

    if (s.ok()) {
      main_node_impl->InitializeWriteSequenceWatermarkLocked();
    }

    main_node_impl->mutex_.Unlock();

    if (s.ok()) s = main_node_impl->InitializeGcHolder();
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr("error in open db",
                                                     s.ToString());
      ReleaseOpenObjectIfError(s, main_node_impl);
      return s;
    }

    main_node_impl->StartSstFilePrecreate();
    thread_safe_print::ThreadSafePrintLineToStdErr("wait for client to init");

    for (int i = 0; i < options.client_cnt; ++i) {
      const auto& ip = my_config::g_xz_config.GetClientNodeRpcIpList()[i];
      xz_wait_simple_rpc::Client client(ip, options.client_rpc_server_port[i]);
      client.SendMessage("run");
    }

    while (!main_node_impl->join_roster_.HasAll(
        kClient, kJoinRecovered,
        static_cast<size_t>(main_node_impl->options_.client_cnt))) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config::kJoinBarrierPollMs));
    }
    thread_safe_print::ThreadSafePrintLine("all client node connected");
    s = main_node_impl->OpenOwnedReplicaSlots();
    if (!s.ok()) {
      ReleaseOpenObjectIfError(s, main_node_impl);
      return s;
    }
    main_node_impl->VerifyJoinedComputeBindings();
    main_node_impl->mutex_.Lock();

    main_node_impl->ConnectToClientAndCopyNodes(options);
    // Module 7: after all compute-node channels are up, wire the compute mesh.
    // Called with mutex_ held, like the lines around it.
    main_node_impl->ConnectComputeMesh(options);
    main_node_impl->RefreshSurvivingCompletionHoldersLocked();
    for (const auto& [key, completion] :
         main_node_impl->versions_->SourceTableCompletions()) {
      main_node_impl->retry_source_table_retirements_.insert(key);
    }
    main_node_impl->RetrySourceTableRetirementsLocked();
    main_node_impl->replica_sst_pool_ =
        std::make_unique<threadpool::ThreadPool>(4, nullptr, "replicaSst");
#ifdef REPLICA_MEM
    main_node_impl->StartReplicaSender();
#endif
    main_node_impl->obsolete_files_initialized_ = true;
    if (main_node_impl->RemoveObsoleteFiles()) {
      main_node_impl->RequestObsoleteFilesCleanup();
    }
    main_node_impl->ScheduleMainEditApply();
    main_node_impl->MaybeScheduleCompaction();
    main_node_impl->mutex_.Unlock();
    assert(main_node_impl->writer_context_->mem != nullptr);
    *dbptr = main_node_impl;

    main_node_impl->PrepareConnectToOtherNodes();
    main_node_impl->main_started_clients_ = true;

    thread_safe_print::ThreadSafePrintLineToAllert(
        "wait for client nodes to connect to other nodes");
    while (!main_node_impl->join_roster_.HasAll(
        kClient, kJoinPeersBound,
        static_cast<size_t>(main_node_impl->options_.client_cnt))) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config::kJoinBarrierPollMs));
    }
    main_node_impl->VerifyJoinedComputeBindings();
    thread_safe_print::ThreadSafePrintLineToAllert(
        "every client node connected to other nodes");

    main_node_impl->compaction_open_ready_.store(true,
                                                 std::memory_order_release);
    AllNodesInitOkArg aarg;
    for (int i = 0; i < main_node_impl->options_.client_cnt; ++i) {
      const auto call = XZ_GRPC_SYNC_CALL(
          main_node_impl->grpc_to_client_node[i], AllNodesInitOk, aarg);
      RequireStartupRpc(*call->GetStatus(), "AllNodesInitOk");
    }

    thread_safe_print::ThreadSafePrintLineToAllert("db_open_ok");
    main_node_impl->StartBgCheckThread();
    if (main_node_impl->spdk_env_ != nullptr &&
        main_node_impl->spdk_env_->GetZookeeperClient() != nullptr) {
      main_node_impl->gc_background_thread_ =
          std::thread(&DBImpl::GcBackgroundLoop, main_node_impl);
    }

    thread_safe_print::ThreadSafePrintLine(main_node_impl->OptionsDigest());
    return s;
  }  // if (options.type == kMain)

  if (options.type == kClient) {
    *dbptr = nullptr;
    auto* client_node_impl = construct();
    client_node_impl->mutex_.Lock();

    VersionEdit edit;
    bool save_manifest = false;
    Status s = client_node_impl->Recover(&edit, &save_manifest);
    if (s.ok() && client_node_impl->writer_context_->mem == nullptr) {
      s = client_node_impl->InitializeEmptyWriterResources(
          *client_node_impl->writer_context_);
      if (s.ok()) {
        edit.SetLogNumber(client_node_impl->writer_context_->logfile_number);
      }
    }

    if (s.ok()) {
      client_node_impl->InitializeWriteSequenceWatermarkLocked();
    }

    client_node_impl->mutex_.Unlock();

    if (s.ok()) s = client_node_impl->InitializeGcHolder();
    if (!s.ok()) {
      ReleaseOpenObjectIfError(s, client_node_impl);
      return s;
    }

    client_node_impl->StartSstFilePrecreate();
    s = client_node_impl->OpenOwnedReplicaSlots();
    if (!s.ok()) {
      ReleaseOpenObjectIfError(s, client_node_impl);
      return s;
    }

    assert(client_node_impl->writer_context_->mem != nullptr);

    ReportClientConnectedArg arg;
    FillJoinArg(
        &arg,
        JoinId{kClient,
               static_cast<int>(
                   client_node_impl->LocalProcessIdentity().physical_node_id),
               client_node_impl->LocalProcessIdentity().boot_inc,
               kJoinRecovered});
    {
      const auto call =
          XZ_GRPC_SYNC_CALL(client_node_impl->grpc_to_db_manager_node,
                            ReportClientConnected, arg);
      RequireStartupRpc(*call->GetStatus(), "ReportClientConnected");
    }

    while (!other_node_init_ok) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config::kJoinBarrierPollMs));
    }

    other_node_init_ok = false;

    client_node_impl->PrepareConnectToOtherNodes();

    arg.set_phase(kJoinPeersBound);
    {
      const auto call =
          XZ_GRPC_SYNC_CALL(client_node_impl->grpc_to_db_manager_node,
                            ReportClientConnected, arg);
      RequireStartupRpc(*call->GetStatus(), "ReportClientConnected");
    }

    thread_safe_print::ThreadSafePrintLineToAllert(
        "wait for all nodes to connect to other nodes");

    while (!other_node_init_ok) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(config::kJoinBarrierPollMs));
    }

    thread_safe_print::ThreadSafePrintLineToAllert("db_open_ok");
    client_node_impl->ConnectSlotOwners(options);
#ifdef REPLICA_MEM
    client_node_impl->StartReplicaSender();
#endif
    client_node_impl->StartBgCheckThread();
    if (client_node_impl->spdk_env_ != nullptr &&
        client_node_impl->spdk_env_->GetZookeeperClient() != nullptr) {
      client_node_impl->gc_background_thread_ =
          std::thread(&DBImpl::GcBackgroundLoop, client_node_impl);
    }
    *dbptr = client_node_impl;
    thread_safe_print::ThreadSafePrintLine(client_node_impl->OptionsDigest());
    return s;
  }  // if (options.type == kClient)

  return Status::NotSupported("Unknown database type");
}

Snapshot::~Snapshot() = default;

Status DestroyDB(const std::string& dbname, const Options& options) {
  thread_safe_print::ThreadSafePrintLineToStdErr("destroy db not supported");
  Env* env = options.env;
  std::vector<std::string> filenames;
  Status result = env->GetChildren(dbname, &filenames);
  if (!result.ok()) {
    return result.IsNotFound() ? Status::OK() : result;
  }

  FileLock* lock = nullptr;
  const std::string lockname = LockFileName(dbname);
  result = env->LockFile(lockname, &lock);
  if (result.ok()) {
    uint64_t number{};
    FileType type{};
    for (const auto& filename : filenames) {
      if (ParseFileName(filename, &number, &type) &&
          type != kDBLockFile) {  // Lock file will be deleted at end
        Status del = env->RemoveFile(dbname + "/" + filename);
        if (result.ok() && !del.ok()) {
          result = del;
        }
      }
    }
    env->UnlockFile(lock);  // Ignore error since state is already gone
    env->RemoveFile(lockname);
    env->RemoveDir(dbname);  // Ignore error in case dir contains other files
  }
  return result;
}

void DBImpl::WaitServerToQuit() {
  if (type != kClient) return;
  WaitServerToQuitArg arg;
  arg.set_type(type);
  arg.set_node_id(local_process_identity_.physical_node_id);
  arg.set_boot_inc(local_process_identity_.boot_inc);
  const auto call =
      grpc_to_db_manager_node
          ->CallSync<WaitServerToQuitArg, WaitServerToQuitReply>(
              &XzxzServiceTest::Stub::WaitServerToQuit, arg,
              {std::chrono::system_clock::now() + std::chrono::seconds(5)});
  if (!call->GetStatus()->ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "WaitServerToQuit RPC failed:", call->GetStatus()->error_message());
  }
}

void DBImpl::WaitClientToQuit() {
  if (type != kMain) return;
  std::unique_lock lock(membership_live_mu_);
  if (!client_liveness_cv_.wait_for(lock, std::chrono::seconds(20), [&] {
        return std::all_of(
            closing_client_boots_.begin(), closing_client_boots_.end(),
            [&](const auto& boot) {
              return !explicit_live_followers_.contains(boot.first) ||
                     stopped_client_boots_.contains(boot);
            });
      })) {
    lock.unlock();
    MutexLock db_lock(&mutex_);
    RecordBackgroundError(
        Status::IOError("secondary stop acknowledgement timed out"));
  }
}

}  // namespace leveldb
